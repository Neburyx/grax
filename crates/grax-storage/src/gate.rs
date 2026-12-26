//! The shared `WriteGate` (ADR-025, durability.md §5): the one bounded, FIFO/no-barging,
//! deadline/cancellation-aware single-writer lane, with one reserved internal maintenance slot. Every
//! embedded, maintenance, and (later) server write acquires a [`WritePermit`] here — there is no
//! second gate and no bypass.
//!
//! **Crate-private (Slice 03).** The gate, permit, their construction, and all acquisition are
//! `pub(crate)`: the only controlled entrance is `Database::begin_write`/`begin_write_controlled` and
//! the crate-private maintenance variants. No dependency crate can construct a gate, forge a permit,
//! acquire directly, or read a ticket id.
//!
//! **FIFO + capacity.** FIFO is defined at the single lock-protected enqueue point: once any ticket is
//! queued, a later arrival cannot barge ahead merely because the active permit frees. A writer that
//! can acquire immediately (lane idle, queue empty) consumes no waiting slot and no governor charge.
//! Otherwise at most `max_write_waiters` foreground tickets and at most one maintenance ticket may be
//! queued; a further request of either class gets typed `Busy`. The maintenance slot bypasses only
//! the foreground admission cap, never FIFO position — a maintenance continuation that releases and
//! reacquires re-enters at the tail, behind already-waiting foreground writers.
//!
//! **Accounting.** Each queued waiter reserves a fixed [`WAITER_BYTES`] charge under
//! `MemoryOwner::WriteWaiter` on the database's shared governor, held only while queued and released
//! exactly once on every exit path — acquire, cancel, deadline, admission failure, governor refusal,
//! or unwind. On the normal terminal paths the charge is dropped in the **same locked transition**
//! that removes or grants the ticket, so no observer ever sees the queue slot free while the charge is
//! still held (nor the charge freed while the ticket still counts). The queued *ticket* itself is not
//! a local (it lives in shared state), and the charge is deliberately kept in the outer `acquire`
//! frame rather than moved into the wait loop's `catch_unwind`, so on a panic while queued the loop's
//! `Err` handler removes the stranded ticket AND drops the charge **together** under one held lock,
//! then resumes the original unwind — without which a panic while queued would leave the ticket in the
//! queue forever (wedging the lane for every later waiter) and/or free the charge in a separate,
//! earlier step than the ticket removal (letting another writer momentarily see an uncharged queued
//! ticket, reserve the freed bytes, or hit a transient false `Busy`).
//!
//! **Cancellation/deadline linearization.** A single lock-protected decision order — `Cancelled >
//! DeadlineExceeded > (grant if free) > Busy` — governs both the initial attempt and every wake in
//! the wait loop. An already-cancelled token or already-expired deadline fails even on a free lane. If
//! a grant linearizes first the permit is valid; if cancel/expiry is observed first the ticket is
//! removed and can never acquire or mutate. Cancellation is event-driven (a listener on the token
//! wakes the gate condvar); there is no polling.

use grax_core::{
    CancelWaker, CancellationToken, Deadline, MemoryGovernor, MemoryOwner, Reservation,
    ResourceLimit,
};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

/// Fixed per-queued-waiter governor charge (`MemoryOwner::WriteWaiter`): bounds the aggregate
/// bookkeeping of queued write waiters (a ticket + a closure-free wake latch). Small and fixed — the
/// waiter *count* is separately capped by `max_write_waiters`.
pub(crate) const WAITER_BYTES: usize = 256;

/// Why a write-lane acquisition failed. Mapped to typed `StorageError` variants at the database
/// boundary (never to `StorageError::Io`).
#[derive(Debug, thiserror::Error)]
pub(crate) enum GateError {
    /// Capacity: more than `max_write_waiters` foreground writers (or a second maintenance writer)
    /// are already queued.
    #[error("write lane busy: {max} waiter(s) already queued")]
    Busy { max: usize },
    /// The controlled write's deadline expired before it could acquire.
    #[error("write-lane acquisition deadline exceeded")]
    DeadlineExceeded,
    /// The controlled write's cancellation token was cancelled before it could acquire.
    #[error("write-lane acquisition cancelled")]
    Cancelled,
    /// The governor refused the waiter charge (the ceiling would be exceeded).
    #[error(transparent)]
    Resource(#[from] ResourceLimit),
    /// The calling thread is barred: see [`WriteGate::bar_current_thread`].
    #[error("a write from inside a call of the effects sink")]
    Reentrant,
}

/// Which admission class a writer belongs to. Foreground writers are bounded by `max_write_waiters`;
/// maintenance uses the single reserved slot (bypasses that cap, never FIFO order). The reserved
/// slot is for internal maintenance transactions (index build and drop segments); a manual
/// maintenance run (`Database::maintain` and `maintain_with`) takes the lane as `Foreground`, so it
/// queues behind writers and counts against the waiter cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriterClass {
    Foreground,
    Maintenance,
}

/// A passive, read-only snapshot of the one write gate's grant activity (Slice 20.1, ADR-025): the
/// total and per-class grant counts plus each class's most-recent global grant sequence. Diagnostic
/// only — it neither exposes nor can construct/acquire the crate-private `WriteGate`/`WritePermit`.
/// The named counter fields encode the classes, so no separate class enum is exposed. A concurrently
/// running maintenance segment only moves `maintenance`, never `foreground`, so a foreground-delta
/// assertion is robust to scheduler concurrency; because the gate serializes grants, when exactly one
/// foreground writer holds the gate `last_foreground_seq` is that writer's grant sequence and a later
/// maintenance grant has a strictly greater sequence. Consumed by deterministic fairness tests through
/// [`crate::Database::write_gate_turns`] and the `grax` facade.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteGateTurns {
    pub total: u64,
    pub foreground: u64,
    pub maintenance: u64,
    pub last_foreground_seq: Option<u64>,
    pub last_maintenance_seq: Option<u64>,
}

/// A passive, read-only snapshot of the one write gate's CURRENT queue composition (Slice 20.1): how
/// many foreground writers are queued and whether the single reserved maintenance slot is queued.
/// Unlike [`WriteGateTurns`] (which reports grants that already happened), this reports waiters that
/// have not yet been granted, letting a deterministic test sequence enqueue order before any grant
/// occurs. Read-only introspection; it cannot forge a ticket, acquire, or expose the gate/permit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteGateWaiters {
    pub foreground: usize,
    pub maintenance: bool,
}

/// A queued waiter: its FIFO ticket and its closure-free wake latch. The gate holds a clone of the
/// waker so it can wake the waiter on permit release / queue change; the waiter thread parks on its own
/// clone; a cancellable waiter's token also holds a clone (via `subscribe`) to wake it on cancel.
struct QueuedWaiter {
    ticket: u64,
    waker: CancelWaker,
}

struct Inner {
    /// Whether a permit is currently held.
    active: bool,
    /// When the current permit was granted.
    active_since: Option<Instant>,
    /// The thread that may not ask for the lane, set around each call the lane's holder makes into
    /// the effects sink (`consume`, `quiesce`, `resume`). Only the holder bars itself, so there
    /// is at most one.
    barred: Option<ThreadId>,
    /// Next ticket id (checked progression; a wrap would panic rather than mint a colliding id).
    next_ticket: u64,
    /// FIFO queue of waiters (front = next to be granted). A waiter's admission class is tracked in
    /// the `foreground_waiters`/`maintenance_waiting` counters, not here.
    queue: VecDeque<QueuedWaiter>,
    /// Count of queued foreground waiters.
    foreground_waiters: usize,
    /// Whether the single maintenance slot is currently queued.
    maintenance_waiting: bool,
    /// Foreground waiter cap.
    max_waiters: usize,
    /// Passive grant introspection (Slice 20.1): the next global grant sequence and per-class grant
    /// counts/marks. Updated under this lock at each of the three grant sites; O(1) scalar writes, never
    /// allocates, and requires no governor reservation.
    grant_seq: u64,
    total_grants: u64,
    foreground_grants: u64,
    maintenance_grants: u64,
    last_foreground_seq: Option<u64>,
    last_maintenance_seq: Option<u64>,
}

impl Inner {
    /// Wake every queued waiter so the current front re-checks and (if the lane is free) acquires.
    /// Each wake is a bounded, closure-free latch signal — never user code (Slice 03 review).
    fn wake_all(&self) {
        for w in &self.queue {
            w.waker.wake();
        }
    }
}

struct Shared {
    m: Mutex<Inner>,
    /// Test-only fault hook (Slice 03 review): when set, the next iteration of a queued waiter's wait
    /// loop panics, deterministically exercising the ticket-leak-on-unwind cleanup path. Absent from
    /// production/dependency builds.
    #[cfg(test)]
    panic_while_queued: std::sync::atomic::AtomicBool,
    /// Test-only seam (Slice 03 review): when set, every queued *deadline-bearing* waiter observes its
    /// deadline as expired on its next wake. Lets a test establish enqueue-*before*-expiry ordering
    /// deterministically — queue the writer, confirm it is queued, THEN expire it — instead of racing a
    /// wall-clock timer against thread scheduling. Absent from production/dependency builds.
    #[cfg(test)]
    force_deadline_expired: std::sync::atomic::AtomicBool,
}

/// Poison-tolerant lock of a [`Shared`]'s `Inner` mutex (Slice 03 review): recovers the guard rather
/// than propagating `PoisonError` via `.unwrap()`. `acquire`'s wait loop now deliberately unwinds
/// through this mutex on an internal panic (to clean up a stranded ticket — see `acquire`'s doc), which
/// poisons it; every caller of this lock must survive that, or one queued-waiter panic would render the
/// entire gate permanently unusable for every other writer, embedded or maintenance, forever after.
fn lock_inner(shared: &Shared) -> std::sync::MutexGuard<'_, Inner> {
    shared.m.lock().unwrap_or_else(|e| e.into_inner())
}

/// The one bounded single-writer lane per `Database`. Cloning shares the same lane.
#[derive(Clone)]
pub(crate) struct WriteGate {
    shared: Arc<Shared>,
    /// The database's shared governor (ADR-058), for charging queued waiters. Not a second governor.
    governor: MemoryGovernor,
}

impl WriteGate {
    /// Build the lane bounded by `max_write_waiters`, charging queued waiters to `governor`.
    pub(crate) fn new(max_write_waiters: usize, governor: MemoryGovernor) -> Self {
        WriteGate {
            shared: Arc::new(Shared {
                m: Mutex::new(Inner {
                    active: false,
                    active_since: None,
                    barred: None,
                    next_ticket: 0,
                    queue: VecDeque::new(),
                    foreground_waiters: 0,
                    maintenance_waiting: false,
                    max_waiters: max_write_waiters,
                    grant_seq: 0,
                    total_grants: 0,
                    foreground_grants: 0,
                    maintenance_grants: 0,
                    last_foreground_seq: None,
                    last_maintenance_seq: None,
                }),
                #[cfg(test)]
                panic_while_queued: std::sync::atomic::AtomicBool::new(false),
                #[cfg(test)]
                force_deadline_expired: std::sync::atomic::AtomicBool::new(false),
            }),
            governor,
        }
    }

    /// Arm the test-only fault hook: the next iteration of a queued waiter's wait loop panics.
    #[cfg(test)]
    pub(crate) fn arm_panic_while_queued_for_test(&self) {
        self.shared
            .panic_while_queued
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Test-only seam: force every currently-queued deadline-bearing waiter to observe its deadline as
    /// expired on its next wake, and wake them now. Set + wake happen under the `Inner` lock (as the
    /// waiter re-checks under that same lock, no wake is lost), letting a test establish
    /// enqueue-before-expiry ordering with no wall-clock race. Absent from production/dependency builds.
    #[cfg(test)]
    pub(crate) fn force_deadline_expired_for_test(&self) {
        let inner = lock_inner(&self.shared);
        self.shared
            .force_deadline_expired
            .store(true, std::sync::atomic::Ordering::Release);
        inner.wake_all();
    }

    /// Number of writers currently queued (foreground + maintenance). Introspection for deterministic
    /// tests and later metrics; it cannot forge a ticket or acquire.
    pub(crate) fn waiter_count(&self) -> usize {
        lock_inner(&self.shared).queue.len()
    }

    /// Whether a permit is held now. Introspection, like [`WriteGate::waiter_count`].
    #[cfg(any(test, feature = "fault-injection"))]
    pub(crate) fn permit_held(&self) -> bool {
        lock_inner(&self.shared).active
    }

    /// Passive, read-only snapshot of grant counters and per-class most-recent grant sequence (Slice
    /// 20.1). Diagnostic only; it cannot forge a ticket, acquire, or expose the gate/permit.
    pub(crate) fn turns(&self) -> WriteGateTurns {
        let inner = lock_inner(&self.shared);
        WriteGateTurns {
            total: inner.total_grants,
            foreground: inner.foreground_grants,
            maintenance: inner.maintenance_grants,
            last_foreground_seq: inner.last_foreground_seq,
            last_maintenance_seq: inner.last_maintenance_seq,
        }
    }

    /// Passive, read-only snapshot of the current queue composition (Slice 20.1): queued foreground
    /// count and whether the single maintenance slot is queued. Diagnostic only; it cannot forge a
    /// ticket, acquire, or expose the gate/permit.
    pub(crate) fn waiters(&self) -> WriteGateWaiters {
        let inner = lock_inner(&self.shared);
        WriteGateWaiters {
            foreground: inner.foreground_waiters,
            maintenance: inner.maintenance_waiting,
        }
    }

    /// Refuses the calling thread's acquisitions until the guard drops. For the holder of the lane
    /// while it calls into code it does not control: an acquisition from that call could never be
    /// granted. Other threads queue as usual.
    pub(crate) fn bar_current_thread(&self) -> Barred<'_> {
        lock_inner(&self.shared).barred = Some(std::thread::current().id());
        Barred(self)
    }

    /// The refusal a barred thread gets from an acquisition, for a caller that would wait for
    /// something else before it asks for the lane.
    pub(crate) fn refuse_barred(&self) -> Result<(), GateError> {
        if lock_inner(&self.shared).barred == Some(std::thread::current().id()) {
            return Err(GateError::Reentrant);
        }
        Ok(())
    }

    /// Acquire the lane. `token`/`deadline` are `None` for the uncontrolled embedded/maintenance
    /// paths (an inert control context) and `Some` for a controlled write. FIFO once queued.
    pub(crate) fn acquire(
        &self,
        class: WriterClass,
        token: Option<&CancellationToken>,
        deadline: Option<Deadline>,
    ) -> Result<WritePermit, GateError> {
        self.acquire_observed(class, token, deadline, &mut LaneSeen::default())
    }

    /// [`Self::acquire`], recording in `seen`, under the gate lock, how long the lane's holder had
    /// held it whenever the refusal is a deadline or a full queue.
    pub(crate) fn acquire_observed(
        &self,
        class: WriterClass,
        token: Option<&CancellationToken>,
        deadline: Option<Deadline>,
        seen: &mut LaneSeen,
    ) -> Result<WritePermit, GateError> {
        let shared = &self.shared;
        let mut inner = lock_inner(shared);

        // Single lock-protected precedence point for the initial attempt. A barred thread comes
        // first: it would wait for a lane that only its own return can free.
        if inner.barred == Some(std::thread::current().id()) {
            return Err(GateError::Reentrant);
        }
        if token.is_some_and(|t| t.is_cancelled()) {
            return Err(GateError::Cancelled);
        }
        if deadline.is_some_and(|d| d.is_expired()) {
            seen.holder_age = Self::holder_age(&inner);
            return Err(GateError::DeadlineExceeded);
        }
        // Free lane: immediate grant. No ticket, no reservation, no listener.
        if !inner.active && inner.queue.is_empty() {
            inner.active = true;
            Self::record_grant(&mut inner, class);
            return Ok(WritePermit {
                shared: shared.clone(),
            });
        }
        // Must wait: capacity (Busy) check.
        match class {
            WriterClass::Foreground => {
                if inner.foreground_waiters >= inner.max_waiters {
                    seen.holder_age = Self::holder_age(&inner);
                    return Err(GateError::Busy {
                        max: inner.max_waiters,
                    });
                }
            }
            WriterClass::Maintenance => {
                if inner.maintenance_waiting {
                    // The single reserved maintenance slot is taken; a second one does not create
                    // another reserved waiter.
                    seen.holder_age = Self::holder_age(&inner);
                    return Err(GateError::Busy { max: 1 });
                }
            }
        }

        // Reserve the waiter charge BEFORE publishing the ticket (never temporarily exceed the
        // governor or the waiter bound). Released **as part of the same locked transition** that
        // removes or grants this ticket, on EVERY exit path — the normal terminal branches below and
        // the panic-cleanup handler alike (see the wait loop's doc). It is kept in an `Option` OWNED by
        // this outer frame (not moved into the `catch_unwind` closure) so that a panic while queued
        // does NOT release it separately, and earlier during the closure's unwind than the ticket is
        // removed; the outer handler drops it together with the ticket under one held lock.
        let mut charge: Option<Reservation> = Some(
            self.governor
                .try_reserve(MemoryOwner::WriteWaiter, WAITER_BYTES)?,
        );

        // Publish the ticket (checked progression: exhaustion panics rather than wrapping to a
        // colliding id — u64 exhaustion is unreachable in practice) with its own closure-free wake
        // latch. The gate keeps a clone (to wake on release/queue change); the waiter parks on `waker`.
        let ticket = inner.next_ticket;
        inner.next_ticket = inner
            .next_ticket
            .checked_add(1)
            .expect("write-gate ticket counter exhausted");
        let waker = CancelWaker::new();
        inner.queue.push_back(QueuedWaiter {
            ticket,
            waker: waker.clone(),
        });
        match class {
            WriterClass::Foreground => inner.foreground_waiters += 1,
            WriterClass::Maintenance => inner.maintenance_waiting = true,
        }

        // Subscribe the closure-free waker with the token so cancellation wakes THIS waiter directly
        // (Slice 03 review): the wake is a constrained latch signal delivered ahead of any user
        // callback, so no blocking/panicking listener can stall or swallow it. If the token is already
        // cancelled, `subscribe` fires the waker immediately; combined with re-checking `is_cancelled`
        // under the lock below, no wake is lost. RAII: unsubscribes on every return.
        let _sub = token.map(|t| t.subscribe(waker.clone()));

        // The wait loop is isolated in its own `catch_unwind` boundary (Slice 03 review). `inner` (the
        // guard) and `waker` are MOVED into the closure, so on any panic here they release themselves
        // via `Drop` as part of the closure's OWN unwind — in particular the guard drops, releasing the
        // gate mutex, before `catch_unwind` returns control below. The waiter CHARGE is deliberately
        // NOT moved in: the closure borrows it (`charge_slot: &mut Option<Reservation>`), so it is not
        // released during the closure's unwind, and — critically — is not freed in a separate, earlier
        // step than the ticket is removed. The TWO things not owned by the closure's locals are the
        // queued TICKET (a plain id in shared `Inner.queue`) and that charge; both are cleaned up
        // TOGETHER, under one held lock, by the `Err` handler below. Without this, a panic while queued
        // would strand the ticket — and since a stranded FRONT ticket is never popped, every LATER
        // waiter's "am I front?" check would never succeed again, wedging the whole write lane — and/or
        // leave the queue slot readable as free while its `WAITER_BYTES` were still charged, or (with
        // the charge freed first) let another writer reserve the freed bytes or see a transient false
        // `Busy` against a still-counted ticket. On `Err` we re-acquire the lock (safe, not a self-
        // deadlocking re-lock: the closure's own guard already released it as part of its unwind),
        // poison-tolerantly (that very unwind is what poisons the mutex), remove the stranded ticket
        // AND drop the charge in the same locked transition, wake the rest, then resume the ORIGINAL
        // unwind so the panic propagates exactly as if this boundary were not here.
        let charge_slot = &mut charge;
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            move || -> Result<WritePermit, GateError> {
                loop {
                    // Test-only: deterministically exercise the ticket-leak-on-unwind cleanup path.
                    // Absent from production/dependency builds.
                    #[cfg(test)]
                    if shared
                        .panic_while_queued
                        .swap(false, std::sync::atomic::Ordering::AcqRel)
                    {
                        panic!("grax test: injected panic while queued for the write gate");
                    }
                    // Precedence at every wake: cancel > deadline > grant. In each terminal branch the
                    // ticket removal/grant AND the governor-charge release (`drop(charge_slot.take())`)
                    // happen while the gate mutex is still held, so no other writer can observe the
                    // queue slot as free while this waiter's `WAITER_BYTES` are still charged.
                    if token.is_some_and(|t| t.is_cancelled()) {
                        Self::remove_waiter(&mut inner, ticket, class);
                        drop(charge_slot.take());
                        inner.wake_all(); // let a now-front waiter re-check (lane may be free)
                        return Err(GateError::Cancelled);
                    }
                    // A real expired deadline, or the test-only forced-expiry seam (only for a waiter
                    // that actually carries a deadline).
                    let deadline_expired = deadline.is_some_and(|d| d.is_expired());
                    #[cfg(test)]
                    let deadline_expired = deadline_expired
                        || (deadline.is_some()
                            && shared
                                .force_deadline_expired
                                .load(std::sync::atomic::Ordering::Acquire));
                    if deadline_expired {
                        Self::remove_waiter(&mut inner, ticket, class);
                        drop(charge_slot.take());
                        inner.wake_all();
                        seen.holder_age = Self::holder_age(&inner);
                        return Err(GateError::DeadlineExceeded);
                    }
                    let is_front = inner.queue.front().map(|w| w.ticket) == Some(ticket);
                    if is_front && !inner.active {
                        inner.active = true;
                        inner.queue.pop_front();
                        match class {
                            WriterClass::Foreground => inner.foreground_waiters -= 1,
                            WriterClass::Maintenance => inner.maintenance_waiting = false,
                        }
                        // Record the grant AFTER pop/decrement so the per-class waiter state reflects
                        // the writers remaining behind this grantee (Slice 20.1).
                        Self::record_grant(&mut inner, class);
                        drop(charge_slot.take()); // release in the same locked transition as the grant
                        return Ok(WritePermit {
                            shared: shared.clone(),
                        });
                    }
                    // Park on our latch until a permit release, a queue change, a cancellation wake,
                    // or the deadline. The latch's flag remembers a wake delivered in the
                    // drop-lock/park window, so nothing is lost; on return we re-check under the lock.
                    let timeout = deadline.and_then(|d| d.remaining());
                    drop(inner);
                    waker.wait(timeout);
                    inner = lock_inner(shared);
                }
            },
        ));

        match outcome {
            Ok(result) => result,
            Err(payload) => {
                let mut inner = lock_inner(shared);
                // Remove the stranded ticket AND release its charge together, under this one held lock,
                // so no other writer can ever observe the ticket without its charge (or vice versa).
                Self::remove_waiter(&mut inner, ticket, class);
                drop(charge.take());
                inner.wake_all();
                drop(inner);
                std::panic::resume_unwind(payload);
            }
        }
    }

    fn holder_age(inner: &Inner) -> Option<Duration> {
        inner.active_since.map(|since| since.elapsed())
    }

    /// Remove a still-queued waiter (cancellation/deadline paths only) and fix its class counter.
    fn remove_waiter(inner: &mut Inner, ticket: u64, class: WriterClass) {
        if let Some(pos) = inner.queue.iter().position(|w| w.ticket == ticket) {
            inner.queue.remove(pos);
            match class {
                WriterClass::Foreground => {
                    inner.foreground_waiters = inner.foreground_waiters.saturating_sub(1)
                }
                WriterClass::Maintenance => inner.maintenance_waiting = false,
            }
        }
    }

    /// Record a grant for passive read-only fairness introspection (Slice 20.1). Called under the held
    /// `Inner` lock at each of the three grant sites; O(1) scalar updates, no allocation. Checked
    /// increments (matching `next_ticket`) so overflow panics rather than silently wrapping.
    fn record_grant(inner: &mut Inner, class: WriterClass) {
        let seq = inner.grant_seq;
        inner.grant_seq = inner
            .grant_seq
            .checked_add(1)
            .expect("write-gate grant sequence exhausted");
        inner.total_grants = inner
            .total_grants
            .checked_add(1)
            .expect("write-gate total-grant counter exhausted");
        match class {
            WriterClass::Foreground => {
                inner.foreground_grants = inner
                    .foreground_grants
                    .checked_add(1)
                    .expect("write-gate foreground-grant counter exhausted");
                inner.last_foreground_seq = Some(seq);
            }
            WriterClass::Maintenance => {
                inner.maintenance_grants = inner
                    .maintenance_grants
                    .checked_add(1)
                    .expect("write-gate maintenance-grant counter exhausted");
                inner.last_maintenance_seq = Some(seq);
            }
        }
        inner.active_since = Some(Instant::now());
    }
}

/// What a refused acquisition saw of the lane, read under the gate lock.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct LaneSeen {
    /// How long the current holder has held the lane; `None` when the lane was idle.
    pub(crate) holder_age: Option<Duration>,
}

impl WriteGate {
    /// Takes the lane only when it is free and nobody is queued; never waits and never overtakes
    /// a queued ticket. A refusal is `DeadlineExceeded` (a zero bound is over at once) and
    /// records what was seen, read under the same lock.
    pub(crate) fn try_acquire(
        &self,
        class: WriterClass,
        seen: &mut LaneSeen,
    ) -> Result<WritePermit, GateError> {
        let mut inner = lock_inner(&self.shared);
        if inner.active || !inner.queue.is_empty() {
            seen.holder_age = Self::holder_age(&inner);
            return Err(GateError::DeadlineExceeded);
        }
        inner.active = true;
        Self::record_grant(&mut inner, class);
        Ok(WritePermit {
            shared: self.shared.clone(),
        })
    }
}

/// Lifts a [`WriteGate::bar_current_thread`] on drop, also while unwinding.
pub(crate) struct Barred<'a>(&'a WriteGate);

impl Drop for Barred<'_> {
    fn drop(&mut self) {
        lock_inner(&self.0.shared).barred = None;
    }
}

/// A non-cloneable RAII write permit; releases the lane on drop and wakes the next FIFO waiter.
/// `Send + 'static`.
pub(crate) struct WritePermit {
    shared: Arc<Shared>,
}

impl std::fmt::Debug for WritePermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WritePermit")
    }
}

impl Drop for WritePermit {
    fn drop(&mut self) {
        let mut inner = lock_inner(&self.shared);
        inner.active = false;
        inner.active_since = None;
        // Wake all queued waiters (bounded, closure-free latch signals): the front ticket acquires,
        // the rest re-park (no barging). Done under the lock so no wake is lost.
        inner.wake_all();
    }
}

#[cfg(test)]
mod phase5_tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    fn gov() -> MemoryGovernor {
        MemoryGovernor::new(1 << 20)
    }

    #[test]
    fn permit_release_on_drop_lets_next_in() {
        let gate = WriteGate::new(8, gov());
        let p = gate.acquire(WriterClass::Foreground, None, None).unwrap();
        drop(p);
        let _p2 = gate.acquire(WriterClass::Foreground, None, None).unwrap();
    }

    #[test]
    fn write_gate_grant_recorded_at_both_sites() {
        // Slice 20.1: `record_grant` fires at BOTH grant sites (immediate + queued) with the correct
        // class and a strictly increasing global sequence.
        let gate = WriteGate::new(8, gov());
        let t0 = gate.turns();
        assert_eq!((t0.total, t0.foreground, t0.maintenance), (0, 0, 0));
        assert_eq!(
            (t0.last_foreground_seq, t0.last_maintenance_seq),
            (None, None)
        );

        // (1) Immediate grant (free lane, empty queue) — foreground.
        let p = gate.acquire(WriterClass::Foreground, None, None).unwrap();
        let t1 = gate.turns();
        assert_eq!((t1.total, t1.foreground, t1.maintenance), (1, 1, 0));
        assert_eq!(t1.last_foreground_seq, Some(0));
        assert_eq!(t1.last_maintenance_seq, None);

        // (2) Queued grant: a maintenance writer queues behind the held permit, then is granted on
        // release — exercising the wait-loop grant site.
        let g2 = gate.clone();
        let m = std::thread::spawn(move || {
            let _permit = g2.acquire(WriterClass::Maintenance, None, None).unwrap();
        });
        assert!(wait_until(|| gate.waiter_count() == 1));
        drop(p); // release lets the queued maintenance writer acquire
        m.join().unwrap();

        let t2 = gate.turns();
        assert_eq!((t2.total, t2.foreground, t2.maintenance), (2, 1, 1));
        assert_eq!(t2.last_foreground_seq, Some(0));
        // The maintenance grant has a strictly greater sequence than the earlier foreground grant.
        assert!(t2.last_maintenance_seq > t2.last_foreground_seq);
        assert_eq!(t2.last_maintenance_seq, Some(1));
    }

    #[test]
    fn bounded_foreground_waiters_reject() {
        let gate = WriteGate::new(0, gov()); // no foreground waiter may queue while active
        let _held = gate.acquire(WriterClass::Foreground, None, None).unwrap();
        let err = gate
            .acquire(WriterClass::Foreground, None, None)
            .unwrap_err();
        assert!(matches!(err, GateError::Busy { max: 0 }));
        // Maintenance still has its reserved slot even when foreground capacity is zero.
        let g2 = gate.clone();
        let m = std::thread::spawn(move || g2.acquire(WriterClass::Maintenance, None, None));
        // First maintenance queues; a second is refused. Give the first time to enqueue.
        assert!(wait_until(|| gate.waiter_count() == 1));
        let err2 = gate
            .acquire(WriterClass::Maintenance, None, None)
            .unwrap_err();
        assert!(matches!(err2, GateError::Busy { max: 1 }));
        drop(_held);
        m.join().unwrap().unwrap();
    }

    pub(super) fn wait_until(mut cond: impl FnMut() -> bool) -> bool {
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
    fn immediate_acquire_charges_no_waiter() {
        let g = gov();
        let gate = WriteGate::new(8, g.clone());
        let p = gate.acquire(WriterClass::Foreground, None, None).unwrap();
        assert_eq!(
            g.in_use_by(MemoryOwner::WriteWaiter),
            0,
            "an immediate acquisition holds no waiter reservation"
        );
        drop(p);
    }

    #[test]
    fn queued_waiter_charge_released_on_acquire() {
        let g = gov();
        let gate = WriteGate::new(8, g.clone());
        let held = gate.acquire(WriterClass::Foreground, None, None).unwrap();
        let gate2 = gate.clone();
        let done = Arc::new(AtomicU64::new(0));
        let d2 = done.clone();
        let t = std::thread::spawn(move || {
            let p = gate2.acquire(WriterClass::Foreground, None, None).unwrap();
            d2.fetch_add(1, Ordering::AcqRel);
            drop(p);
        });
        assert!(wait_until(|| gate.waiter_count() == 1));
        assert_eq!(
            g.in_use_by(MemoryOwner::WriteWaiter),
            WAITER_BYTES,
            "exactly one queued waiter's charge, no more and no less"
        );
        drop(held);
        t.join().unwrap();
        assert!(wait_until(|| done.load(Ordering::Acquire) == 1));
        assert_eq!(
            g.in_use_by(MemoryOwner::WriteWaiter),
            0,
            "the waiter charge is released once acquired"
        );
    }

    #[test]
    fn queued_waiter_charge_released_on_cancel() {
        // A cancelled waiter releases its charge as part of the same locked transition that removes
        // its ticket: once its `acquire` returns, both the ticket and the charge are gone (no window
        // where the slot reads free while the charge is still held).
        let g = gov();
        let gate = WriteGate::new(8, g.clone());
        let held = gate.acquire(WriterClass::Foreground, None, None).unwrap();
        let token = CancellationToken::new();
        let gate2 = gate.clone();
        let token2 = token.clone();
        let t = std::thread::spawn(move || {
            gate2
                .acquire(WriterClass::Foreground, Some(&token2), None)
                .map(|_| ())
        });
        assert!(wait_until(|| gate.waiter_count() == 1));
        assert_eq!(g.in_use_by(MemoryOwner::WriteWaiter), WAITER_BYTES);
        token.cancel();
        let res = t.join().unwrap();
        assert!(matches!(res, Err(GateError::Cancelled)));
        // The cancelled ticket is gone AND its charge is released (checked while the original permit is
        // still held, i.e. the waiter really left the queue rather than acquiring).
        assert_eq!(gate.waiter_count(), 0);
        assert_eq!(g.in_use_by(MemoryOwner::WriteWaiter), 0);
        drop(held);
    }

    #[test]
    fn queued_waiter_charge_released_exactly_on_deadline_exceeded() {
        // Mirrors `queued_waiter_charge_released_on_cancel` for the deadline-expiry exit path, with
        // EXACT (not `>=`) accounting throughout — the Slice 03 handoff requires exact waiter
        // accounting returning to baseline after every listed exit path, cancel and deadline included.
        //
        // Enqueue-before-expiry is established through a CONTROLLED TEST SEAM (Slice 03 review), not a
        // wall-clock race: the waiter carries a FAR-FUTURE deadline (so it cannot expire before it
        // enqueues, regardless of thread scheduling), we deterministically confirm it is queued and
        // charged, and only THEN force it to observe deadline expiry via the seam.
        let g = gov();
        let gate = WriteGate::new(8, g.clone());
        let held = gate.acquire(WriterClass::Foreground, None, None).unwrap();
        let token = CancellationToken::new();
        let far_future = Deadline::after(Duration::from_secs(3600));
        let gate2 = gate.clone();
        let token2 = token.clone();
        let t = std::thread::spawn(move || {
            gate2
                .acquire(WriterClass::Foreground, Some(&token2), Some(far_future))
                .map(|_| ())
        });
        assert!(wait_until(|| gate.waiter_count() == 1));
        assert_eq!(g.in_use_by(MemoryOwner::WriteWaiter), WAITER_BYTES);
        // Force the queued waiter to observe deadline expiry deterministically (no timer race). The
        // held lane is never released, so ONLY the (forced) deadline can end this acquisition.
        gate.force_deadline_expired_for_test();
        let res = t.join().unwrap();
        assert!(matches!(res, Err(GateError::DeadlineExceeded)));
        assert_eq!(gate.waiter_count(), 0);
        assert_eq!(g.in_use_by(MemoryOwner::WriteWaiter), 0);
        drop(held);
    }

    #[test]
    fn queued_waiter_charge_released_exactly_on_busy() {
        // A writer refused with typed `Busy` (capacity already exhausted) never queues at all: zero
        // waiters, zero charge, both before and after the refusal (exact, not merely non-negative).
        let g = gov();
        let gate = WriteGate::new(0, g.clone()); // no foreground waiter may queue while active
        let _held = gate.acquire(WriterClass::Foreground, None, None).unwrap();
        assert_eq!(gate.waiter_count(), 0);
        assert_eq!(g.in_use_by(MemoryOwner::WriteWaiter), 0);
        let err = gate
            .acquire(WriterClass::Foreground, None, None)
            .unwrap_err();
        assert!(matches!(err, GateError::Busy { max: 0 }));
        assert_eq!(gate.waiter_count(), 0, "a Busy refusal creates no ticket");
        assert_eq!(
            g.in_use_by(MemoryOwner::WriteWaiter),
            0,
            "a Busy refusal charges nothing"
        );
    }

    #[test]
    fn queued_waiter_charge_released_exactly_on_governor_refusal() {
        // The governor itself refuses the waiter's charge (ceiling already exhausted by something
        // else) — a DIFFERENT typed failure from gate-capacity `Busy`. No ticket must be created and no
        // partial charge must land; the queue/accounting must be exactly as if the call never happened.
        let g = MemoryGovernor::new(WAITER_BYTES); // just enough for ONE waiter's charge, no more
        let gate = WriteGate::new(8, g.clone());
        let held = gate.acquire(WriterClass::Foreground, None, None).unwrap();

        // Exhaust the ceiling with an unrelated reservation so even a single waiter's charge is refused.
        let _consume_ceiling = g.try_reserve(MemoryOwner::Query, WAITER_BYTES).unwrap();
        assert_eq!(
            g.in_use(),
            WAITER_BYTES,
            "the ceiling is now fully spoken for"
        );

        let err = gate
            .acquire(WriterClass::Foreground, None, None)
            .unwrap_err();
        assert!(
            matches!(err, GateError::Resource(_)),
            "a governor refusal must surface as the typed Resource variant, got {err:?}"
        );
        assert_eq!(
            gate.waiter_count(),
            0,
            "a governor-refused acquisition creates no queued ticket"
        );
        assert_eq!(
            g.in_use_by(MemoryOwner::WriteWaiter),
            0,
            "a governor-refused acquisition charges nothing"
        );
        drop(held);
    }

    #[test]
    fn panic_while_queued_releases_ticket_charge_and_leaves_the_gate_usable() {
        // Slice 03 review: a panic while a ticket is queued (deterministically injected here) must not
        // permanently strand the ticket — a stranded FRONT ticket would wedge the queue for every later
        // waiter forever, since it would never pop and no one else could ever become front. Proves the
        // `catch_unwind`/`resume_unwind` cleanup releases the ticket AND the governor charge, and that
        // the gate remains fully usable by other writers afterward (not wedged).
        //
        // Round-6 review: the charge is released in the SAME locked transition as the ticket removal
        // (the outer `Err` handler, not the closure's unwind), so no other writer can observe the
        // ticket without its charge or the charge freed while the ticket still counts. We additionally
        // assert the governor is fully reclaimed (no bytes leaked or double-counted) after cleanup.
        let g = gov();
        let gate = WriteGate::new(8, g.clone());
        let held = gate.acquire(WriterClass::Foreground, None, None).unwrap();

        // Queue fault-free first (the injected panic fires on loop ENTRY, regardless of whether the
        // lane is free — arming it now would fire immediately on the first iteration, before this
        // assertion could ever observe the queued state) — the waiter parks normally, blocked on
        // `held`.
        let gate2 = gate.clone();
        let t = std::thread::spawn(move || gate2.acquire(WriterClass::Foreground, None, None));
        assert!(wait_until(|| gate.waiter_count() == 1));
        assert_eq!(g.in_use_by(MemoryOwner::WriteWaiter), WAITER_BYTES);

        // Arm the fault, then wake the parked waiter (releasing `held`): it re-enters the loop's top on
        // that wake and hits the now-armed injected panic.
        gate.arm_panic_while_queued_for_test();
        drop(held);
        let joined = t.join();
        assert!(
            joined.is_err(),
            "the injected panic must propagate to the caller (resume_unwind), not be swallowed"
        );

        // The stranded ticket and its charge are both gone — not merely "eventually", but as part of
        // the SAME cleanup that ran before the panic resumed.
        assert_eq!(
            gate.waiter_count(),
            0,
            "the panicked waiter's ticket must not remain stuck in the queue"
        );
        assert_eq!(
            g.in_use_by(MemoryOwner::WriteWaiter),
            0,
            "the panicked waiter's governor charge must not remain stranded"
        );
        assert_eq!(
            g.in_use(),
            0,
            "the panic cleanup must reclaim the charge exactly — no bytes leaked or double-counted"
        );

        // The gate is NOT wedged: a fresh writer (which would have been queued behind a stranded front
        // ticket, forever, under the bug this fix removes) acquires and releases normally.
        let p = gate.acquire(WriterClass::Foreground, None, None).unwrap();
        drop(p);
        let p2 = gate.acquire(WriterClass::Foreground, None, None).unwrap();
        drop(p2);
    }

    #[test]
    fn already_cancelled_fails_on_free_lane() {
        let gate = WriteGate::new(8, gov());
        let token = CancellationToken::new();
        token.cancel();
        let err = gate
            .acquire(WriterClass::Foreground, Some(&token), None)
            .unwrap_err();
        assert!(matches!(err, GateError::Cancelled));
    }

    #[test]
    fn already_expired_fails_on_free_lane() {
        let gate = WriteGate::new(8, gov());
        let token = CancellationToken::new();
        let past = Deadline::at_instant(Instant::now() - Duration::from_millis(1));
        let err = gate
            .acquire(WriterClass::Foreground, Some(&token), Some(past))
            .unwrap_err();
        assert!(matches!(err, GateError::DeadlineExceeded));
    }

    #[test]
    fn cancelled_precedence_over_deadline_and_busy() {
        // On a free lane with both an already-cancelled token and an already-expired deadline,
        // Cancelled wins (documented precedence).
        let gate = WriteGate::new(8, gov());
        let token = CancellationToken::new();
        token.cancel();
        let past = Deadline::at_instant(Instant::now() - Duration::from_millis(1));
        let err = gate
            .acquire(WriterClass::Foreground, Some(&token), Some(past))
            .unwrap_err();
        assert!(matches!(err, GateError::Cancelled));
    }

    #[test]
    fn try_acquire_refuses_a_busy_lane_with_its_holder_age() {
        let gate = WriteGate::new(8, gov());
        let held = gate.acquire(WriterClass::Foreground, None, None).unwrap();
        let mut seen = LaneSeen::default();
        assert!(matches!(
            gate.try_acquire(WriterClass::Foreground, &mut seen),
            Err(GateError::DeadlineExceeded)
        ));
        assert!(seen.holder_age.is_some());
        assert_eq!(gate.waiters().foreground, 0);
        drop(held);
        assert!(lock_inner(&gate.shared).active_since.is_none());
        let mut seen = LaneSeen::default();
        assert!(gate.try_acquire(WriterClass::Foreground, &mut seen).is_ok());
    }

    #[test]
    fn try_acquire_never_overtakes_a_queued_ticket_on_an_idle_lane() {
        let governor = gov();
        let gate = WriteGate::new(8, governor.clone());
        drop(gate.acquire(WriterClass::Foreground, None, None).unwrap());
        let _charge = governor
            .try_reserve(MemoryOwner::WriteWaiter, WAITER_BYTES)
            .unwrap();
        {
            let mut inner = lock_inner(&gate.shared);
            let ticket = inner.next_ticket;
            inner.next_ticket += 1;
            inner.foreground_waiters += 1;
            inner.queue.push_back(QueuedWaiter {
                ticket,
                waker: CancelWaker::new(),
            });
        }
        let state = || {
            let inner = lock_inner(&gate.shared);
            let queue: Vec<u64> = inner.queue.iter().map(|waiter| waiter.ticket).collect();
            let lane = (
                inner.active,
                inner.active_since.is_some(),
                inner.next_ticket,
            );
            drop(inner);
            let charged = governor.in_use_by(MemoryOwner::WriteWaiter);
            (gate.turns(), gate.waiters(), lane, queue, charged)
        };
        let before = state();
        let mut seen = LaneSeen::default();
        assert!(matches!(
            gate.try_acquire(WriterClass::Foreground, &mut seen),
            Err(GateError::DeadlineExceeded)
        ));
        assert_eq!(seen.holder_age, None);
        assert_eq!(state(), before);
        assert_eq!(before.2, (false, false, 1));
        assert_eq!(before.3, vec![0]);
        assert_eq!(before.4, WAITER_BYTES);
    }

    #[test]
    fn a_queued_waiter_that_expires_reports_the_holder_and_releases_its_charge() {
        let governor = gov();
        let gate = Arc::new(WriteGate::new(8, governor.clone()));
        let held = gate.acquire(WriterClass::Foreground, None, None).unwrap();
        let waiter = {
            let gate = gate.clone();
            std::thread::spawn(move || {
                let mut seen = LaneSeen::default();
                let deadline = Some(Deadline::after(Duration::from_secs(60)));
                let result =
                    gate.acquire_observed(WriterClass::Foreground, None, deadline, &mut seen);
                (result.err(), seen)
            })
        };
        let watchdog = Instant::now() + Duration::from_secs(10);
        while governor.in_use_by(MemoryOwner::WriteWaiter) != WAITER_BYTES {
            assert!(Instant::now() < watchdog, "the waiter never queued");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(gate.waiters().foreground, 1);
        std::thread::sleep(Duration::from_millis(50));
        let floor = lock_inner(&gate.shared).active_since.unwrap().elapsed();
        gate.force_deadline_expired_for_test();
        let (error, seen) = waiter.join().unwrap();
        assert!(matches!(error, Some(GateError::DeadlineExceeded)));
        assert!(seen.holder_age.unwrap() >= floor);
        assert_eq!(gate.waiters().foreground, 0);
        assert_eq!(governor.in_use_by(MemoryOwner::WriteWaiter), 0);
        drop(held);
        assert!(gate.acquire(WriterClass::Foreground, None, None).is_ok());
    }

    #[test]
    fn refusals_before_queueing_report_the_holder_and_charge_nothing() {
        let governor = gov();
        let gate = WriteGate::new(0, governor.clone());
        let held = gate.acquire(WriterClass::Foreground, None, None).unwrap();
        std::thread::sleep(Duration::from_millis(20));
        let mut full = LaneSeen::default();
        assert!(matches!(
            gate.acquire_observed(WriterClass::Foreground, None, None, &mut full),
            Err(GateError::Busy { max: 0 })
        ));
        let mut expired = LaneSeen::default();
        let deadline = Some(Deadline::after(Duration::ZERO));
        assert!(matches!(
            gate.acquire_observed(WriterClass::Foreground, None, deadline, &mut expired),
            Err(GateError::DeadlineExceeded)
        ));
        assert!(full.holder_age.unwrap() >= Duration::from_millis(20));
        assert!(expired.holder_age.unwrap() >= Duration::from_millis(20));
        assert_eq!(gate.waiters().foreground, 0);
        assert_eq!(governor.in_use_by(MemoryOwner::WriteWaiter), 0);
        drop(held);
    }

    #[test]
    fn a_controlled_waiter_that_expires_leaves_the_other_ticket_and_its_exact_charge() {
        let g = gov();
        let gate = WriteGate::new(8, g.clone());
        // The held permit and both workers live in the scope, so a failed assertion releases the
        // lane and the workers finish before the scope joins them.
        std::thread::scope(|scope| {
            let held = gate.acquire(WriterClass::Foreground, None, None).unwrap();
            let preserved = scope.spawn(|| {
                drop(gate.acquire(WriterClass::Foreground, None, None).unwrap());
            });
            assert!(wait_until(|| gate.waiter_count() == 1));
            assert_eq!(g.in_use_by(MemoryOwner::WriteWaiter), WAITER_BYTES);
            let controlled = scope.spawn(|| {
                let deadline = Some(Deadline::after(Duration::from_secs(60)));
                gate.acquire(WriterClass::Foreground, None, deadline).err()
            });
            assert!(wait_until(|| gate.waiter_count() == 2));
            assert_eq!(g.in_use_by(MemoryOwner::WriteWaiter), 2 * WAITER_BYTES);

            gate.force_deadline_expired_for_test();
            assert!(matches!(
                controlled.join().unwrap(),
                Some(GateError::DeadlineExceeded)
            ));
            assert_eq!(gate.waiter_count(), 1);
            assert_eq!(g.in_use_by(MemoryOwner::WriteWaiter), WAITER_BYTES);

            drop(held);
            preserved.join().unwrap();
        });
        assert_eq!(gate.waiter_count(), 0);
        assert_eq!(g.in_use_by(MemoryOwner::WriteWaiter), 0);
    }
}
