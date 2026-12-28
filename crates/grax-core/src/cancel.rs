//! Runtime-neutral cooperative cancellation and monotonic deadlines (Phase 5 Slice 03, ADR-037/049).
//!
//! These are the low-level primitives the storage `WriteGate` waits on; they are deliberately free of
//! Tokio, any async runtime, background polling thread, or transport type. A [`CancellationToken`] is
//! cheap to clone (`Arc`-backed), `Send + Sync + 'static`, and delivers cancellation *event-driven* —
//! never by periodic polling. A [`Deadline`] wraps a monotonic [`std::time::Instant`] (never
//! `SystemTime`), so a wall-clock adjustment can never make a deadline fire early or late.
//!
//! **Engine waiters vs. user callbacks — two tiers.** The critical wake path must never run behind
//! arbitrary user code. Engine waiters (the write gate) subscribe a [`CancelWaker`]: a constrained,
//! closure-free latch whose wake is a bounded three-instruction operation (lock a flag, set it, signal
//! a condvar) that can neither block, hang, nor panic. [`CancellationToken::cancel`] fires **every
//! engine waker first**, so a gate waiter is released before any user callback runs. General user
//! callbacks ([`CancellationToken::register`]) fire strictly afterward and are panic-isolated; a
//! blocking or panicking user callback therefore cannot stall or swallow an engine wake.
//!
//! **Cancellation notification contract** (relied on by the gate):
//! 1. no lost wake — a [`CancelWaker`]'s flag "remembers" a wake delivered before the waiter parks, so
//!    subscribing then re-checking [`CancellationToken::is_cancelled`] before waiting loses no wake;
//! 2. cancellation wakes the waiter promptly (on `cancel`), with no polling;
//! 3. subscription/registration is RAII ([`CancelSubscription`]) and is removed on acquire, cancel,
//!    timeout, error, and unwind;
//! 4. `cancel` never invokes a waker/callback while holding the token's internal lock (it drains them
//!    out from under the lock, then fires), so a wake that reaches for another lock cannot deadlock;
//! 5. repeated cancellation is harmless and idempotent, and does not grow retained state without bound;
//! 6. **engine wakes are constrained + delivered first**: an engine [`CancelWaker`] runs no user code
//!    and is fired before any user callback, so no defective (panicking, blocking, or never-returning)
//!    user callback can prevent, delay, or swallow the gate's wake.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

type Callback = Arc<dyn Fn() + Send + Sync>;

/// Run `f`, isolating any panic in its own `catch_unwind` boundary so it can neither propagate out of
/// nor stall the cancellation fanout (Slice 03 review).
///
/// A caught payload is an arbitrary `Box<dyn Any + Send>` (via `panic_any`) whose own destructor
/// cannot be trusted not to panic again. We dispose of it in a **second, nested** isolation boundary:
/// a normal payload is freed there, and only a payload whose destructor *also* panics is finally
/// leaked (`mem::forget`) — a panicking `Drop` must never unwind out of this boundary. This keeps the
/// safety of always forgetting (round 5) while bounding the leak to genuinely double-panicking
/// payloads instead of every caught panic (round 6 residual).
fn run_isolated<F: FnOnce()>(f: F) {
    if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        if let Err(doomed) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(payload)))
        {
            std::mem::forget(doomed);
        }
    }
}

/// Invoke a user callback and then drop it, each isolated in its own [`run_isolated`] boundary
/// (Slice 03 review): a panicking invocation, or a panicking captured destructor once the `Arc` is
/// finally dropped, must never propagate to the caller — not even the second, drop-time panic that a
/// naive single `catch_unwind` around only the invocation would miss.
fn invoke_and_drop_isolated(cb: Callback) {
    run_isolated(|| cb());
    run_isolated(move || drop(cb));
}

/// A constrained, closure-free wake latch for an engine waiter blocked on a [`CancellationToken`] (the
/// write gate). Waking is a bounded operation — lock a flag, set it, signal a condvar — that runs **no
/// user code**, so an engine wake can never be blocked, delayed, panicked, or swallowed by a
/// misbehaving listener. The flag remembers a wake delivered before the waiter parks (no lost-wake
/// window). Cloning shares one latch (the gate holds a clone to wake on permit release; the token holds
/// a clone to wake on cancel; the waiter holds one to park on).
#[derive(Clone)]
pub struct CancelWaker {
    latch: Arc<Latch>,
}

struct Latch {
    fired: Mutex<bool>,
    cv: Condvar,
    /// Test-only: counts each time [`CancelWaker::wait`] is about to (re-)park on the condvar. Lets a
    /// test deterministically confirm the waiter has entered the wait/park branch — and, for a
    /// pathological `Duration::MAX` timeout, that it computed the saturating deadline *without*
    /// panicking — before the test notifies it, instead of guessing with a sleep. Absent from
    /// production/dependency builds (Slice 03 review).
    #[cfg(test)]
    park_count: AtomicU64,
}

impl Default for CancelWaker {
    fn default() -> Self {
        Self::new()
    }
}

impl CancelWaker {
    /// A fresh, un-fired waker.
    pub fn new() -> Self {
        CancelWaker {
            latch: Arc::new(Latch {
                fired: Mutex::new(false),
                cv: Condvar::new(),
                #[cfg(test)]
                park_count: AtomicU64::new(0),
            }),
        }
    }

    /// Wake the parked waiter: idempotent, bounded, closure-free. Safe to call before the waiter parks
    /// (the flag is remembered) and after it has already been woken (a no-op set).
    ///
    /// **Poison-tolerant** (Slice 03 review): this is a public, engine-critical primitive, so it must
    /// never itself become permanently unusable. Locking recovers from a poisoned mutex rather than
    /// propagating `PoisonError` via `.unwrap()` — the latch guards nothing but a single `bool`, so a
    /// prior panic while holding it (from some other bug) leaves nothing meaningfully inconsistent to
    /// distrust.
    pub fn wake(&self) {
        let mut fired = lock_latch(&self.latch);
        *fired = true;
        self.latch.cv.notify_all();
    }

    /// Park until woken, or until `timeout` elapses (`None` blocks indefinitely). A wake delivered
    /// before this call is not lost — the flag is checked first. Returns whether an actual wake was
    /// observed ([`WaitOutcome::Woken`]) or the timeout elapsed with none ([`WaitOutcome::TimedOut`]),
    /// so a caller (or test) can distinguish the two rather than confusing a timeout for a wake.
    /// Consumes the pending wake before returning, so the next `wait` blocks afresh.
    ///
    /// **Spurious-wakeup safe**: both branches loop on the `fired` predicate rather than trusting a
    /// single `Condvar::wait`/`wait_timeout` return — the OS may wake a condvar wait with no `notify_*`
    /// call at all. The timed branch delegates deadline arithmetic to [`Deadline::after`] (checked,
    /// overflow-safe — a pathological `timeout` like `Duration::MAX` saturates to "never expires"
    /// instead of panicking on `Instant + Duration` overflow) and re-derives the remaining duration on
    /// each spurious iteration via [`Deadline::remaining`], so a train of spurious wakeups shortens the
    /// effective wait rather than repeatedly resetting a fresh `timeout` or reporting `TimedOut` early.
    ///
    /// **Poison-tolerant**: every lock/condvar-wait recovers from poison rather than propagating it —
    /// see [`CancelWaker::wake`]'s doc. Without this, an overflow panic elsewhere while this latch's
    /// mutex happened to be held could poison it, after which every future `wake()`/`wait()` on this
    /// waker would itself panic on `.unwrap()`, permanently stranding whatever is parked on it.
    pub fn wait(&self, timeout: Option<Duration>) -> WaitOutcome {
        let mut fired = lock_latch(&self.latch);
        if *fired {
            *fired = false;
            return WaitOutcome::Woken;
        }
        let deadline = timeout.map(Deadline::after);
        loop {
            if deadline.is_some_and(|d| d.is_expired()) {
                return WaitOutcome::TimedOut;
            }
            // Test-only: record that we computed any (saturating) deadline and are about to park, so a
            // test can deterministically confirm the wait entered this branch before notifying it,
            // rather than guessing with a sleep. Absent from production/dependency builds.
            #[cfg(test)]
            self.latch.park_count.fetch_add(1, Ordering::AcqRel);
            fired = match deadline.and_then(|d| d.remaining()) {
                // No timeout, or a saturated ("never expires") deadline: block indefinitely.
                None => self.latch.cv.wait(fired).unwrap_or_else(|e| e.into_inner()),
                Some(remaining) => {
                    let (guard, res) = self
                        .latch
                        .cv
                        .wait_timeout(fired, remaining)
                        .unwrap_or_else(|e| e.into_inner());
                    if !*guard && res.timed_out() {
                        return WaitOutcome::TimedOut;
                    }
                    guard
                }
            };
            if *fired {
                *fired = false;
                return WaitOutcome::Woken;
            }
            // Spurious wakeup: loop, re-checking the deadline (if any) against the ORIGINAL instant.
        }
    }
}

/// Poison-tolerant lock of a [`Latch`]'s `fired` mutex (Slice 03 review) — see [`CancelWaker::wake`].
fn lock_latch(latch: &Latch) -> std::sync::MutexGuard<'_, bool> {
    latch.fired.lock().unwrap_or_else(|e| e.into_inner())
}

/// Whether [`CancelWaker::wait`] returned because it was woken or because its timeout elapsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitOutcome {
    /// A real wake (cancel, permit release, or queue change) was delivered.
    Woken,
    /// The timeout elapsed with no wake.
    TimedOut,
}

#[derive(Default)]
struct Registry {
    /// Engine wakers (the write gate) — constrained, closure-free, fired FIRST on cancel.
    wakers: Vec<(u64, CancelWaker)>,
    /// General user callbacks — arbitrary code, fired strictly AFTER all engine wakers, panic-isolated.
    callbacks: Vec<(u64, Callback)>,
}

struct CancelInner {
    cancelled: AtomicBool,
    /// Both tiers under one lock. Drained on the first `cancel`; a later subscription/registration on
    /// an already-cancelled token fires immediately and is not retained, so this never grows unbounded.
    reg: Mutex<Registry>,
    next_id: AtomicU64,
    /// The token this one is a child of.
    parent: Option<CancellationToken>,
}

/// A runtime-neutral cooperative cancellation signal. Cloning shares one underlying state (an
/// `Arc`), so a canceller and any number of waiters observe the same cancellation. `Send + Sync +
/// 'static`.
#[derive(Clone)]
pub struct CancellationToken {
    inner: Arc<CancelInner>,
}

impl Default for CancellationToken {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for CancellationToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CancellationToken")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

impl CancellationToken {
    /// A fresh, un-cancelled token.
    pub fn new() -> Self {
        CancellationToken {
            inner: Arc::new(CancelInner {
                cancelled: AtomicBool::new(false),
                reg: Mutex::new(Registry::default()),
                next_id: AtomicU64::new(0),
                parent: None,
            }),
        }
    }

    /// A token that reads as cancelled once it or `self` is. For polling only, and one level deep:
    /// a child's callbacks and wakers do not fire when `self` is cancelled, so nothing may wait on
    /// one.
    pub fn child(&self) -> Self {
        debug_assert!(self.inner.parent.is_none(), "a child of a child token");
        let mut child = Self::new();
        // Not shared with anything yet.
        if let Some(inner) = Arc::get_mut(&mut child.inner) {
            inner.parent = Some(self.clone());
        }
        child
    }

    /// Whether cancellation has been requested (monotonic: once true, always true).
    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
            || self.inner.parent.as_ref().is_some_and(Self::is_cancelled)
    }

    /// Request cancellation. Idempotent: the first call flips the flag, wakes every subscribed engine
    /// waker, then fires every user callback; later calls are no-ops. Both tiers are drained out from
    /// under the token lock and invoked with it released (contract point 4).
    ///
    /// **Engine wakes are delivered first and are constrained** (contract point 6): every
    /// [`CancelWaker`] is woken — a bounded, closure-free, non-panicking operation — before any user
    /// callback runs. A blocking or panicking user callback therefore cannot prevent, delay, or swallow
    /// a gate waiter's wake; user callbacks fire afterward and each is panic-isolated.
    pub fn cancel(&self) {
        // Publish the flag first so a concurrent registrant that checks it under the lock observes the
        // cancellation and fires its own waker/callback rather than enqueuing one this method misses.
        if self.inner.cancelled.swap(true, Ordering::AcqRel) {
            return; // already cancelled: idempotent, nothing retained to fire
        }
        let (wakers, callbacks) = {
            let mut reg = self.inner.reg.lock().unwrap();
            (
                std::mem::take(&mut reg.wakers),
                std::mem::take(&mut reg.callbacks),
            )
        };
        // Engine wakers FIRST: each is a bounded, closure-free latch wake — it cannot block, hang, or
        // panic, so the critical gate wake is delivered independently of everything below.
        for (_, waker) in wakers {
            waker.wake();
        }
        // User callbacks AFTER, each panic-isolated. Even a callback that blocks forever here can no
        // longer strand a gate waiter — its wake already fired above. See `invoke_and_drop_isolated`.
        for (_, cb) in callbacks {
            invoke_and_drop_isolated(cb);
        }
    }

    /// Subscribe a constrained, closure-free engine [`CancelWaker`] (the write gate uses this). It is
    /// woken on cancel **ahead of any user callback**. Returns an RAII [`CancelSubscription`] that
    /// deregisters on drop. If the token is already cancelled the waker fires immediately and is not
    /// retained. Combined with the waker's remembered flag and the caller re-checking
    /// [`is_cancelled`](Self::is_cancelled) before parking, this loses no wake.
    pub fn subscribe(&self, waker: CancelWaker) -> CancelSubscription {
        debug_assert!(self.inner.parent.is_none(), "a wait on a child token");
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        if self.inner.cancelled.load(Ordering::Acquire) {
            waker.wake();
            return CancelSubscription::inert(self.inner.clone(), id);
        }
        let mut reg = self.inner.reg.lock().unwrap();
        if self.inner.cancelled.load(Ordering::Acquire) {
            drop(reg);
            waker.wake();
            return CancelSubscription::inert(self.inner.clone(), id);
        }
        reg.wakers.push((id, waker));
        drop(reg);
        CancelSubscription {
            inner: self.inner.clone(),
            id,
            tier: Tier::Waker,
            registered: true,
        }
    }

    /// Register a general user callback, fired on cancel **strictly after every engine waker** and
    /// panic-isolated. This is NOT on the critical engine wake path — a callback that blocks or panics
    /// cannot affect engine waiters. RAII deregistration; already-cancelled fires immediately.
    pub fn register<F: Fn() + Send + Sync + 'static>(&self, f: F) -> CancelSubscription {
        debug_assert!(self.inner.parent.is_none(), "a callback on a child token");
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let cb: Callback = Arc::new(f);
        if self.inner.cancelled.load(Ordering::Acquire) {
            invoke_and_drop_isolated(cb);
            return CancelSubscription::inert(self.inner.clone(), id);
        }
        let mut reg = self.inner.reg.lock().unwrap();
        if self.inner.cancelled.load(Ordering::Acquire) {
            drop(reg);
            invoke_and_drop_isolated(cb);
            return CancelSubscription::inert(self.inner.clone(), id);
        }
        reg.callbacks.push((id, cb));
        drop(reg);
        CancelSubscription {
            inner: self.inner.clone(),
            id,
            tier: Tier::Callback,
            registered: true,
        }
    }
}

enum Tier {
    Waker,
    Callback,
}

/// RAII handle for a subscribed engine waker or registered user callback. Dropping it deregisters the
/// entry (if still registered), so it never outlives the waiter/registrant that installed it. Holding a
/// subscription keeps the token's shared state alive but not the reverse.
pub struct CancelSubscription {
    inner: Arc<CancelInner>,
    id: u64,
    tier: Tier,
    registered: bool,
}

impl CancelSubscription {
    /// A handle for an entry that fired immediately (already-cancelled token) and was never stored.
    fn inert(inner: Arc<CancelInner>, id: u64) -> Self {
        CancelSubscription {
            inner,
            id,
            tier: Tier::Waker,
            registered: false,
        }
    }
}

/// A registry entry removed by [`CancelSubscription::drop`], held only so it drops **after** the
/// registry lock is released. Dropping a `Callback` may run arbitrary captured destructors (blocking
/// or panicking); those must never run while the registry mutex is held, or they could stall or poison
/// a concurrent [`CancellationToken::cancel`] before it wakes the engine waiters (Slice 03 review).
///
/// The wrapped values are never read — the type exists purely to own them across the lock release so
/// their `Drop` runs unlocked.
#[allow(dead_code)]
enum RemovedEntry {
    Waker(CancelWaker),
    Callback(Callback),
}

impl Drop for CancelSubscription {
    fn drop(&mut self) {
        if !self.registered {
            return; // fired-immediately entries were never stored
        }
        // Remove the entry while holding the lock, but bind it so its `Drop` runs only after the lock
        // is released below.
        let _removed = {
            let mut reg = self.inner.reg.lock().unwrap();
            match self.tier {
                Tier::Waker => remove_by_id(&mut reg.wakers, self.id).map(RemovedEntry::Waker),
                Tier::Callback => {
                    remove_by_id(&mut reg.callbacks, self.id).map(RemovedEntry::Callback)
                }
            }
            // `reg` (the mutex guard) drops here — the lock is released.
        };
        // `_removed` drops here, outside the lock: any blocking/panicking captured destructor runs
        // without holding the registry mutex.
    }
}

/// Remove the `(id, T)` entry with the given id, returning the `T` (never dropped under a caller's
/// lock by this function — it hands ownership back).
fn remove_by_id<T>(v: &mut Vec<(u64, T)>, id: u64) -> Option<T> {
    v.iter()
        .position(|(i, _)| *i == id)
        .map(|pos| v.swap_remove(pos).1)
}

/// A monotonic deadline: an instant, on the [`Instant`] monotonic clock, past which an operation
/// should stop waiting. `Copy`; wraps `Instant` (never `SystemTime`), so it is immune to wall-clock
/// adjustment. Duration-relative construction is overflow-safe (see [`Deadline::after`]).
#[derive(Clone, Copy, Debug)]
pub struct Deadline {
    /// The expiry instant. `None` only when a duration-relative construction overflowed the monotonic
    /// clock — treated as "never expires" (saturating), never a panic.
    at: Option<Instant>,
}

impl Deadline {
    /// A deadline at an explicit monotonic instant.
    pub fn at_instant(at: Instant) -> Self {
        Deadline { at: Some(at) }
    }

    /// A deadline `within` from now. Overflow-safe: a duration so large it would overflow the
    /// monotonic clock saturates to "never expires" rather than panicking.
    pub fn after(within: Duration) -> Self {
        Deadline {
            at: Instant::now().checked_add(within),
        }
    }

    /// Whether the deadline has passed. A saturated (overflowed) deadline never expires.
    pub fn is_expired(&self) -> bool {
        matches!(self.at, Some(at) if Instant::now() >= at)
    }

    /// Time left until expiry: `Some(Duration::ZERO)` once expired, `None` for a saturated deadline
    /// (never expires). A waiter uses `None` to mean "wait without a timeout".
    pub fn remaining(&self) -> Option<Duration> {
        self.at
            .map(|at| at.saturating_duration_since(Instant::now()))
    }

    /// The underlying monotonic instant, if not saturated.
    pub fn instant(&self) -> Option<Instant> {
        self.at
    }
}

#[cfg(test)]
mod phase5_tests {
    use super::*;
    use std::sync::atomic::AtomicU64;

    #[test]
    fn clone_shares_cancellation() {
        let a = CancellationToken::new();
        let b = a.clone();
        assert!(!a.is_cancelled() && !b.is_cancelled());
        a.cancel();
        assert!(a.is_cancelled() && b.is_cancelled(), "clones share state");
    }

    #[test]
    fn panicking_listener_does_not_swallow_others_wake() {
        // Register a panicking listener AHEAD of a wake listener, then cancel once. The panicking one
        // must not prevent the wake listener from firing (panic-isolated fanout). This is the exact
        // failure scenario a defective public callback could otherwise cause.
        let t = CancellationToken::new();
        let woke = Arc::new(AtomicBool::new(false));
        let _bad = t.register(|| panic!("defective listener"));
        let w = woke.clone();
        let _good = t.register(move || w.store(true, Ordering::Release));
        t.cancel(); // must not unwind, and must deliver to the good listener
        assert!(
            woke.load(Ordering::Acquire),
            "a panicking listener must not swallow another listener's wake"
        );
        // Repeated cancellation stays harmless.
        t.cancel();
        assert!(t.is_cancelled());
    }

    #[test]
    fn cancel_isolates_callback_destructor_panic_from_fanout() {
        // A callback whose INVOCATION does not panic, but whose captured value panics on Drop once
        // `cancel()`'s loop drops the Arc after invoking it. Registered ahead of a second, ordinary
        // callback. Without a separate catch_unwind around the drop, the first callback's post-
        // invocation destructor panic would unwind straight out of `cancel()`'s for loop, so the
        // second callback would never fire (and, if `cancel()` were itself called during another
        // unwind, risk a double-panic abort).
        struct PanicOnDrop;
        impl Drop for PanicOnDrop {
            fn drop(&mut self) {
                panic!("callback destructor panics");
            }
        }
        let t = CancellationToken::new();
        let guard = PanicOnDrop;
        let _first = t.register(move || {
            let _keep = &guard; // invocation only borrows; the panic comes from dropping the Arc later
        });
        let fired = Arc::new(AtomicBool::new(false));
        let f = fired.clone();
        let _second = t.register(move || f.store(true, Ordering::Release));

        t.cancel(); // must not unwind despite the first callback's post-invocation drop panic

        assert!(
            fired.load(Ordering::Acquire),
            "a later callback must still fire even though an earlier callback's post-invocation \
             Drop panics — invocation and destruction are isolated in separate catch_unwind boundaries"
        );
        assert!(t.is_cancelled());
    }

    #[test]
    fn cancel_forgets_a_panic_payload_with_its_own_panicking_destructor() {
        // Slice 03 review: `catch_unwind`'s `Err(payload)` is a `Box<dyn Any + Send>` — for
        // `panic_any(x)`, that's a box around `x` itself. If `x`'s own Drop panics, then dropping the
        // caught payload as `let _ = catch_unwind(...)` (discarding the Err) would unwind straight out
        // of `cancel()`'s loop, exactly the bug this fix removes. A first callback panics with such a
        // payload; a second, ordinary callback must still fire.
        struct MaliciousPayload;
        impl Drop for MaliciousPayload {
            fn drop(&mut self) {
                panic!("payload's own destructor panics");
            }
        }
        let t = CancellationToken::new();
        let _first = t.register(|| std::panic::panic_any(MaliciousPayload));
        let fired = Arc::new(AtomicBool::new(false));
        let f = fired.clone();
        let _second = t.register(move || f.store(true, Ordering::Release));

        t.cancel(); // must not unwind despite the payload's own panicking Drop

        assert!(
            fired.load(Ordering::Acquire),
            "a malicious panic payload's own panicking destructor must not skip later callbacks — \
             caught payloads are forgotten, never dropped"
        );
    }

    #[test]
    fn register_already_cancelled_isolates_a_panicking_callback() {
        // Slice 03 review (finding 3): register()'s two already-cancelled branches called `cb()`
        // directly with no isolation at all, contradicting the documented "panic-isolated" contract.
        // A panicking callback registered AFTER cancellation (fires immediately, inline) must not
        // unwind out of `register()` itself.
        let t = CancellationToken::new();
        t.cancel();
        let sub = t.register(|| panic!("callback panics on the already-cancelled fast path"));
        drop(sub); // reaching here at all proves register() did not propagate the panic
    }

    #[test]
    fn register_already_cancelled_isolates_a_panicking_destructor() {
        // Same as above, but the panic comes from the callback's captured destructor after invocation
        // (not the invocation itself) — the exact drop-isolation half of the fix.
        struct PanicOnDrop;
        impl Drop for PanicOnDrop {
            fn drop(&mut self) {
                panic!("captured destructor panics on the already-cancelled fast path");
            }
        }
        let t = CancellationToken::new();
        t.cancel();
        let guard = PanicOnDrop;
        let sub = t.register(move || {
            let _keep = &guard;
        });
        drop(sub); // reaching here at all proves register() did not propagate the drop-time panic
    }

    #[test]
    fn cancel_is_idempotent_and_bounded() {
        let t = CancellationToken::new();
        let fires = Arc::new(AtomicU64::new(0));
        let f = fires.clone();
        let _sub = t.register(move || {
            f.fetch_add(1, Ordering::AcqRel);
        });
        t.cancel();
        t.cancel();
        t.cancel();
        assert_eq!(
            fires.load(Ordering::Acquire),
            1,
            "a retained listener fires exactly once across repeated cancellation"
        );
        // A registration after cancellation fires immediately and is not retained.
        let f2 = fires.clone();
        let _sub2 = t.register(move || {
            f2.fetch_add(1, Ordering::AcqRel);
        });
        assert_eq!(fires.load(Ordering::Acquire), 2);
        assert!(
            t.inner.reg.lock().unwrap().callbacks.is_empty(),
            "no listener is retained after cancellation, so state cannot grow without bound"
        );
    }

    #[test]
    fn subscription_deregisters_on_drop() {
        let t = CancellationToken::new();
        let fires = Arc::new(AtomicU64::new(0));
        let f = fires.clone();
        let sub = t.register(move || {
            f.fetch_add(1, Ordering::AcqRel);
        });
        assert_eq!(t.inner.reg.lock().unwrap().callbacks.len(), 1);
        drop(sub);
        assert_eq!(
            t.inner.reg.lock().unwrap().callbacks.len(),
            0,
            "dropping the subscription removes the listener"
        );
        t.cancel();
        assert_eq!(
            fires.load(Ordering::Acquire),
            0,
            "a deregistered listener never fires"
        );

        // An engine waker subscription deregisters the same way.
        let t2 = CancellationToken::new();
        let sub = t2.subscribe(CancelWaker::new());
        assert_eq!(t2.inner.reg.lock().unwrap().wakers.len(), 1);
        drop(sub);
        assert_eq!(
            t2.inner.reg.lock().unwrap().wakers.len(),
            0,
            "dropping a waker subscription removes it"
        );
    }

    #[test]
    fn subscribe_check_wait_race_loses_no_wake() {
        // Model the gate exactly with the real engine-waker path: subscribe a CancelWaker, re-check
        // is_cancelled, then park on the waker. A racing canceller must always release it — no matter
        // how subscribe/check/wait interleaves with cancel(), the waiter returns rather than sleeping
        // forever (the waker's flag remembers a wake delivered before it parks). A lost wake would trip
        // the outer 5s watchdog on the join.
        for _ in 0..2000 {
            let t = CancellationToken::new();
            let waiter = {
                let t = t.clone();
                std::thread::spawn(move || {
                    let waker = CancelWaker::new();
                    let _sub = t.subscribe(waker.clone());
                    // Re-check after subscribing (contract point 1), then park.
                    if !t.is_cancelled() {
                        waker.wait(None);
                    }
                })
            };
            let canceller = {
                let t = t.clone();
                std::thread::spawn(move || t.cancel())
            };
            waiter.join().unwrap(); // returns only if the wake was delivered
            canceller.join().unwrap();
        }
    }

    #[test]
    fn engine_waker_fires_before_blocking_user_callback() {
        use std::sync::Condvar;
        // The critical wake path must not run behind arbitrary user code. Register a user callback that
        // BLOCKS indefinitely, plus subscribe an engine waker. On cancel, the engine waker must fire
        // (its waiter returns) even though the user callback never returns — proving engine wakes are
        // delivered first, independently of blocking/hanging user callbacks.
        let t = CancellationToken::new();
        let release = Arc::new((Mutex::new(false), Condvar::new()));

        // A user callback that blocks until explicitly released.
        let r = release.clone();
        let _blocking = t.register(move || {
            let (m, cv) = &*r;
            let mut released = m.lock().unwrap();
            while !*released {
                released = cv.wait(released).unwrap();
            }
        });

        // An engine waiter parks on its waker.
        let waker = CancelWaker::new();
        let _sub = t.subscribe(waker.clone());
        let waiter = std::thread::spawn(move || {
            if waker_is_ready(&waker) {
                WaitOutcome::Woken
            } else {
                // A bounded wait that reports Woken vs TimedOut, so passing-by-timeout is impossible.
                waker.wait(Some(Duration::from_secs(5)))
            }
        });

        // Cancel from another thread (it will block inside the user callback after firing the waker).
        let t2 = t.clone();
        let canceller = std::thread::spawn(move || t2.cancel());

        // The engine waiter must be WOKEN (not time out) while the blocking user callback is still held.
        let outcome = waiter
            .join()
            .expect("the engine waiter thread must not panic");
        assert_eq!(
            outcome,
            WaitOutcome::Woken,
            "the engine waker must be woken by cancel, ahead of the blocking user callback — not time out"
        );
        assert!(t.is_cancelled());

        // Now release the blocking callback so the canceller thread can finish.
        {
            let (m, cv) = &*release;
            *m.lock().unwrap() = true;
            cv.notify_all();
        }
        canceller.join().unwrap();
    }

    // Peek whether a waker already holds a pending wake (used to avoid a benign lost-wake in the test
    // above between subscribe and wait — the real gate re-checks is_cancelled under its own lock).
    fn waker_is_ready(w: &CancelWaker) -> bool {
        *w.latch.fired.lock().unwrap()
    }

    // Yielding busy-wait with a generous deadlock failsafe: a passing test satisfies `cond` in
    // microseconds (the *condition* is the proof of progress, never elapsed time), while the deadline
    // only stops a genuinely stuck test from hanging CI. Used to observe the test-only `park_count`
    // deterministically instead of sleeping.
    fn wait_until(mut cond: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if cond() {
                return true;
            }
            std::thread::yield_now();
        }
        cond()
    }

    #[test]
    fn waker_wait_none_survives_concurrent_spurious_notifies_without_premature_wake() {
        // No-timeout branch, subjected to a spurious-notify storm that genuinely overlaps the parked
        // wait — proven via the test-only `park_count`, not a sleep. (A prior version slept 50 ms and
        // hoped the waiter had parked; the OS might never have scheduled it in that window, so the
        // rejected one-shot `wait` could have passed trivially.)
        let w = CancelWaker::new();
        let waiter = {
            let w = w.clone();
            std::thread::spawn(move || w.wait(None))
        };

        // Deterministically confirm the waiter actually parked before starting the storm.
        assert!(
            wait_until(|| w.latch.park_count.load(Ordering::Acquire) >= 1),
            "the waiter must actually park before the spurious-wake storm"
        );

        let stop_spam = Arc::new(AtomicBool::new(false));
        let spammer = {
            let w = w.clone();
            let stop_spam = stop_spam.clone();
            std::thread::spawn(move || {
                while !stop_spam.load(Ordering::Acquire) {
                    let _g = w.latch.fired.lock().unwrap();
                    w.latch.cv.notify_all(); // spurious: notify WITHOUT setting `fired`
                    drop(_g);
                    std::thread::yield_now();
                }
            })
        };

        // Drive many genuinely-overlapping spurious wakes: each notify wakes the parked wait; a correct
        // impl re-checks `fired` (still false) and RE-parks, bumping `park_count`. A one-shot impl would
        // have returned Woken after the FIRST spurious notify, so `park_count` would never climb and
        // this wait_until would TIME OUT — deterministically failing the test rather than passing by
        // luck.
        let base = w.latch.park_count.load(Ordering::Acquire);
        wait_until(|| {
            w.latch.park_count.load(Ordering::Acquire) >= base + 50 || waiter.is_finished()
        });
        // A one-shot impl would have returned Woken on the first spurious notify (finished early); a
        // correct impl re-parks through all of them, so it is still running and `park_count` has climbed.
        assert!(
            !waiter.is_finished(),
            "no real wake was delivered, so the waiter must not have returned"
        );
        assert!(
            w.latch.park_count.load(Ordering::Acquire) >= base + 50,
            "the waiter must re-park through many spurious wakes without returning"
        );

        stop_spam.store(true, Ordering::Release);
        spammer.join().unwrap();

        w.wake(); // the one real wake
        assert_eq!(waiter.join().unwrap(), WaitOutcome::Woken);
    }

    #[test]
    fn waker_wait_timeout_preserves_overall_deadline_across_spurious_wakes() {
        // A timed wait subjected to repeated spurious notifies (flag never set) must still time out
        // close to the ORIGINAL requested duration — not repeatedly reset to a fresh window, and not
        // report TimedOut before that duration has actually elapsed.
        let w = CancelWaker::new();
        let stop = Arc::new(AtomicBool::new(false));
        let spammer = {
            let w = w.clone();
            let stop = stop.clone();
            std::thread::spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    let _g = w.latch.fired.lock().unwrap();
                    w.latch.cv.notify_all();
                    drop(_g);
                    std::thread::yield_now();
                }
            })
        };
        let requested = Duration::from_millis(150);
        let start = Instant::now();
        let outcome = w.wait(Some(requested));
        let elapsed = start.elapsed();
        stop.store(true, Ordering::Release);
        spammer.join().unwrap();

        assert_eq!(
            outcome,
            WaitOutcome::TimedOut,
            "no real wake was ever delivered"
        );
        assert!(
            elapsed >= requested,
            "must not report TimedOut before the requested duration elapses, got {elapsed:?} < {requested:?}"
        );
        // Generous ceiling: the spurious-wake storm must not inflate the wait far past what was asked.
        assert!(
            elapsed < requested * 5,
            "spurious wakes must not repeatedly reset a fresh timeout window, got {elapsed:?}"
        );
    }

    #[test]
    fn wait_with_duration_max_does_not_panic_or_poison_the_latch() {
        // Slice 03 review: `Instant::now() + Duration::MAX` (unchecked `Add`) panics on overflow. If
        // that happened while the latch's mutex were held, it would poison it, and every subsequent
        // `wake()`/`wait()` on this SAME waker would then itself panic on a poisoned lock. `wait` must
        // handle a pathological timeout via checked/saturating arithmetic (delegated to `Deadline`)
        // instead, so this never panics, and — belt-and-suspenders — recover from poison even if it did.
        //
        // Call on a FRESH (never-fired) waker from a background thread, so `wait` genuinely enters the
        // `Some(d)` branch and computes `Deadline::after(Duration::MAX)` — a pre-fired waker would take
        // the immediate fast path and never exercise the overflow-prone arithmetic at all.
        let w = CancelWaker::new();
        let waiter = {
            let w = w.clone();
            std::thread::spawn(move || w.wait(Some(Duration::MAX)))
        };
        // Deterministically confirm the waiter computed the saturating `Deadline::after(Duration::MAX)`
        // and reached the park point BEFORE the real wake — via the test-only `park_count`, not a
        // sleep. A buggy impl that panicked on `Instant::now() + Duration::MAX` would die *before*
        // parking, so `park_count` would never reach 1; we bail out of the spin as soon as either the
        // counter advances OR the thread has finished (panicked), then assert the counter advanced.
        assert!(
            wait_until(|| {
                w.latch.park_count.load(Ordering::Acquire) >= 1 || waiter.is_finished()
            }),
            "the waiter must reach the park point (or the test must observe its death) in time"
        );
        assert!(
            w.latch.park_count.load(Ordering::Acquire) >= 1,
            "wait(Some(Duration::MAX)) must compute a saturating deadline and park, not panic on \
             `Instant + Duration` overflow"
        );

        w.wake();
        assert_eq!(
            waiter.join().unwrap(),
            WaitOutcome::Woken,
            "Duration::MAX must not panic computing the deadline"
        );

        // The latch is provably still usable afterward (not poisoned): a fresh wake/wait cycle works.
        // Confirm waiter2 parked (deterministically) before waking it — same latch, so `park_count`
        // simply climbs further.
        let base2 = w.latch.park_count.load(Ordering::Acquire);
        let w2 = w.clone();
        let waiter2 = std::thread::spawn(move || w2.wait(Some(Duration::from_secs(5))));
        assert!(
            wait_until(|| {
                w.latch.park_count.load(Ordering::Acquire) > base2 || waiter2.is_finished()
            }),
            "the second waiter must park before being woken"
        );
        w.wake();
        assert_eq!(waiter2.join().unwrap(), WaitOutcome::Woken);
    }

    #[test]
    fn deadline_is_monotonic_and_overflow_safe() {
        let past = Deadline::at_instant(Instant::now() - Duration::from_millis(5));
        assert!(past.is_expired());
        assert_eq!(past.remaining(), Some(Duration::ZERO));

        let future = Deadline::after(Duration::from_secs(3600));
        assert!(!future.is_expired());
        assert!(future.remaining().unwrap() > Duration::from_secs(3000));
        assert!(future.instant().is_some());

        // A pathological duration saturates to "never expires" rather than panicking.
        let saturated = Deadline::after(Duration::MAX);
        assert!(!saturated.is_expired());
        assert_eq!(saturated.remaining(), None);
        assert_eq!(saturated.instant(), None);
    }

    #[test]
    fn token_is_send_sync_static() {
        fn assert_bounds<T: Send + Sync + 'static>() {}
        assert_bounds::<CancellationToken>();
        assert_bounds::<Deadline>();
    }
}
