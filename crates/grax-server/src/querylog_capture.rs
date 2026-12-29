//! Test-only shared capture of the Phase 5 observability events.
//!
//! The drive's query-log events fire on a background thread (a `spawn_blocking` read task or the
//! dedicated writer thread), so a thread-local `with_default` subscriber on the test thread would never
//! see them — a **global** subscriber is required. `tracing` allows exactly one global default, so every
//! querylog-consuming test funnels through this one process-global capturing subscriber (installed
//! once). Compiled only under `cfg(test)`.
//!
//! Phase 5 Slice 16a expands the capture to keep events at ANY of the observability targets —
//! [`TARGET_QUERYLOG`] (`grax_query::querylog`), [`TARGET_ACCESS`] (`grax_server::access`) and
//! [`TARGET_WRITE_OUTCOME`] (`grax_server::write_outcome`) — and the listeners' own,
//! [`TARGET_LISTENER`] (`grax_server::listener`). It records each event's originating `target` under
//! the synthetic [`TARGET_KEY`] field so a test can filter by it (e.g. to join an access line with
//! the query-log line for the same `request_id`). Events at any other target are ignored. S3a-f additionally captures every `grax_server::bootstrap` target so
//! its configuration-redaction proof cannot miss a module-local bootstrap event.
//!
//! Phase 5 Slice 22a-s7 adds per-test capture SESSIONS on top of the one shared subscriber, so a test
//! observes only events minted on its own behalf under libtest's in-process parallelism, not just
//! nextest's process isolation. [`begin_session`] allocates a session and enters it on the calling
//! thread; [`CaptureSession::token`] yields a [`CaptureToken`] cloneable into another thread (a
//! `spawn_blocking` task, the dedicated writer thread), whose [`CaptureToken::enter`] marks THAT thread
//! as acting on the session's behalf until the returned guard drops — which restores whatever session
//! (or lack of one) was active before, never unconditionally clearing to "none." That restore-prior,
//! not clear-to-none, behavior is what keeps a session from leaking onto a later, unrelated task when
//! tokio's `spawn_blocking` pool reuses the same OS thread. [`CaptureToken::events`] additionally lets
//! a `Send`-safe token read its session's events from a different thread than the one that owns the
//! `CaptureSession` (22a-s15), for a consumer that cannot hold the (deliberately `!Send`/`!Sync`)
//! session itself. As of 22a-s17, session-local capture is the ONLY consumption API — the earlier
//! staged-migration legacy shared buffer has been fully removed.

#![cfg(test)]

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

/// The `grax-query` per-statement query-log target.
pub(crate) const TARGET_QUERYLOG: &str = "grax_query::querylog";
/// The `grax-server` per-request access-log target (Phase 5 Slice 16a).
pub(crate) const TARGET_ACCESS: &str = "grax_server::access";
/// The `grax-server` per-write definitive-outcome target (emitted from Slice 16c; captured here from
/// 16a so the capture is ready for it).
pub(crate) const TARGET_WRITE_OUTCOME: &str = "grax_server::write_outcome";

/// The listeners' own target.
pub(crate) const TARGET_LISTENER: &str = "grax_server::listener";

/// The synthetic captured-event key under which the originating `target` is recorded (Phase 5 Slice
/// 16a). No real observability event carries a field of this name, so it never collides.
pub(crate) const TARGET_KEY: &str = "__target";

/// The targets this subscriber keeps.
const CAPTURED_TARGETS: [&str; 4] = [
    TARGET_QUERYLOG,
    TARGET_ACCESS,
    TARGET_WRITE_OUTCOME,
    TARGET_LISTENER,
];
const BOOTSTRAP_TARGET_PREFIX: &str = "grax_server::bootstrap";

/// One captured event's fields (`field name -> rendered value`), including the synthetic
/// [`TARGET_KEY`] entry recording its originating `target`.
pub(crate) type CapturedEvent = BTreeMap<String, String>;

thread_local! {
    /// The capture session (if any) the CURRENT thread is acting on behalf of, per 22a-s7. Read by
    /// [`CapturingSubscriber::event`] to route an event into the right session buffer, and by
    /// [`CaptureToken::current`] so a hook can capture "whatever session is active when I'm
    /// constructed."
    static CURRENT_SESSION: RefCell<Option<u64>> = const { RefCell::new(None) };
}

/// Session id -> that session's own captured-event buffer.
type SessionRegistry = BTreeMap<u64, Arc<Mutex<Vec<CapturedEvent>>>>;

/// The global session registry. Entries are inserted by [`begin_session`] and removed by
/// [`CaptureSession::drop`], bounding memory across a long test run.
fn session_registry() -> &'static Mutex<SessionRegistry> {
    static REGISTRY: OnceLock<Mutex<SessionRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn next_session_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::SeqCst)
}

/// A cheap, cloneable handle naming one capture session (22a-s7). Cloned into another thread (a
/// `spawn_blocking` task, the dedicated writer thread) and [`enter`](CaptureToken::enter)ed there so
/// that thread's emitted events are attributed to the session, exactly like the thread that began it.
#[derive(Clone)]
pub(crate) struct CaptureToken {
    session_id: u64,
}

impl CaptureToken {
    /// The session active on the CALLING thread right now, if any — how a hook captures "whatever
    /// session is active when I'm constructed" (22a-s8/s9's `TestHook`/`WriterHook::default()`).
    pub(crate) fn current() -> Option<CaptureToken> {
        CURRENT_SESSION
            .with(|c| *c.borrow())
            .map(|session_id| CaptureToken { session_id })
    }

    /// Mark the CALLING thread as acting on behalf of this session until the returned guard drops,
    /// which restores whatever session (or lack of one) was active before — never unconditionally
    /// "none." Thread-local, so it must be re-entered on every new OS thread a session's work runs on;
    /// restoring the PRIOR value (not clearing to `None`) is what keeps one test's session from
    /// leaking onto a later, unrelated task when tokio's `spawn_blocking` pool reuses the same thread.
    pub(crate) fn enter(&self) -> CaptureEnterGuard {
        let previous = CURRENT_SESSION.with(|c| c.replace(Some(self.session_id)));
        CaptureEnterGuard {
            previous,
            _not_send_or_sync: std::marker::PhantomData,
        }
    }

    /// A snapshot of every event attributed to this token's session so far — `Send`-safe (a
    /// `CaptureToken` carries no thread-affine guard), so a consumer that must read a session's events
    /// from a DIFFERENT thread than the one that owns the `CaptureSession` (a flush probe, invoked
    /// on the thread of a log sink's writer) can do so via a cloned token rather than needing thread-unsafe access to the session itself. Returns empty if the session has
    /// already ended (its `CaptureSession` dropped, removing its buffer from the registry).
    pub(crate) fn events(&self) -> Vec<CapturedEvent> {
        session_registry()
            .lock()
            .unwrap()
            .get(&self.session_id)
            .map(|buffer| buffer.lock().unwrap().clone())
            .unwrap_or_default()
    }
}

/// RAII guard returned by [`CaptureToken::enter`]; restores the calling thread's prior active session
/// (or lack of one) on drop, including across a panic-unwind through the entered scope. Deliberately
/// `!Send`/`!Sync` (via the `PhantomData<*const ()>` marker): the guard's `Drop` touches THIS thread's
/// `CURRENT_SESSION`, so moving it to another thread and dropping it there would restore the wrong
/// thread's state — a caller must `enter()` fresh on whatever thread the work actually runs on
/// (`CaptureToken` itself stays `Send + Clone` for exactly that purpose).
pub(crate) struct CaptureEnterGuard {
    previous: Option<u64>,
    _not_send_or_sync: std::marker::PhantomData<*const ()>,
}

impl Drop for CaptureEnterGuard {
    fn drop(&mut self) {
        CURRENT_SESSION.with(|c| *c.borrow_mut() = self.previous);
    }
}

/// An owned per-test capture session (22a-s7). Begins entered on the thread that created it (via
/// [`begin_session`]) for the session's whole lifetime; [`token`](CaptureSession::token) yields a
/// [`CaptureToken`] cloneable into other threads that should act on this session's behalf.
/// [`events`](CaptureSession::events) reads only events attributed to this session — never another
/// concurrently running test's. Dropping the session removes its buffer from the registry.
pub(crate) struct CaptureSession {
    session_id: u64,
    _enter: CaptureEnterGuard,
}

impl CaptureSession {
    /// A cloneable handle to this session, for entering it on another thread.
    pub(crate) fn token(&self) -> CaptureToken {
        CaptureToken {
            session_id: self.session_id,
        }
    }

    /// Make the subscriber panic on the next query event of this session.
    pub(crate) fn panic_on_next_query_event(&self) {
        PANIC_IN_SESSION.store(self.session_id, Ordering::SeqCst);
    }

    /// A snapshot of every event attributed to this session so far.
    pub(crate) fn events(&self) -> Vec<CapturedEvent> {
        self.token().events()
    }
}

impl Drop for CaptureSession {
    fn drop(&mut self) {
        session_registry().lock().unwrap().remove(&self.session_id);
    }
}

/// Begin a new per-test capture session (22a-s7): installs the one process-global subscriber if it
/// isn't already (idempotent), allocates this session's buffer, and enters it on the CALLING thread
/// for the session's whole lifetime.
pub(crate) fn begin_session() -> CaptureSession {
    install_global_subscriber_once();
    let session_id = next_session_id();
    session_registry()
        .lock()
        .unwrap()
        .insert(session_id, Arc::new(Mutex::new(Vec::new())));
    let previous = CURRENT_SESSION.with(|c| c.replace(Some(session_id)));
    CaptureSession {
        session_id,
        _enter: CaptureEnterGuard {
            previous,
            _not_send_or_sync: std::marker::PhantomData,
        },
    }
}

/// The session whose next query event panics in the subscriber; 0 is none.
static PANIC_IN_SESSION: AtomicU64 = AtomicU64::new(0);

struct CapturingSubscriber;

struct RecordVisitor<'a>(&'a mut CapturedEvent);

impl Visit for RecordVisitor<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

impl Subscriber for CapturingSubscriber {
    fn enabled(&self, _m: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _s: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _s: &Id, _v: &Record<'_>) {}
    fn record_follows_from(&self, _s: &Id, _f: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let target = event.metadata().target();
        if !CAPTURED_TARGETS.contains(&target) && !target.starts_with(BOOTSTRAP_TARGET_PREFIX) {
            return;
        }
        let mine = CURRENT_SESSION.with(|c| *c.borrow()).unwrap_or(0);
        let armed = target == TARGET_QUERYLOG && mine != 0;
        let order = Ordering::SeqCst;
        if armed
            && PANIC_IN_SESSION
                .compare_exchange(mine, 0, order, order)
                .is_ok()
        {
            panic!("grax-server test: the subscriber panics on a query event");
        }
        let mut fields = CapturedEvent::new();
        event.record(&mut RecordVisitor(&mut fields));
        // Record the originating target under the synthetic key so tests can filter by it (Slice
        // 16a) — inserted AFTER the event fields so it can never be shadowed by one.
        fields.insert(TARGET_KEY.to_string(), target.to_string());
        if let Some(session_id) = CURRENT_SESSION.with(|c| *c.borrow()) {
            if let Some(buffer) = session_registry().lock().unwrap().get(&session_id).cloned() {
                buffer.lock().unwrap().push(fields);
            }
        }
    }
    fn enter(&self, _s: &Id) {}
    fn exit(&self, _s: &Id) {}
}

/// Install the one process-global capturing subscriber, idempotently (`tracing` allows exactly one
/// global default, so this must run at most once regardless of how many sessions begin).
fn install_global_subscriber_once() {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        let _ = tracing::subscriber::set_global_default(CapturingSubscriber);
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 22a-s7 (strengthened in review): concurrent capture sessions receive only events emitted while
    /// their own scope token is active on the emitting thread — proven across real OS threads. This
    /// exercises NESTED `enter()` calls to check the general RAII correctness property (the design must
    /// hold regardless of nesting depth, even though today's production callers — 22a-s8's per-call
    /// entries, 22a-s9's per-thread-lifetime entry — each enter only once, not nested).
    ///
    /// Two distinct restore properties are checked, each on the SAME thread the guard was entered on
    /// (never inferred from a different thread's behavior):
    /// 1. An inner guard's `Drop` restores the OUTER entered session (not unconditionally "none") —
    ///    checked by emitting again, still under the un-dropped outer guard, right after the inner
    ///    guard drops during a panic-unwind.
    /// 2. The outer guard's OWN `Drop` restores THAT THREAD's pre-entry state (nothing entered) — a
    ///    guard whose `Drop` were a no-op, leaving the inner-restored outer session active forever,
    ///    would satisfy property 1 but must fail this one. Checked by emitting on that exact thread
    ///    again, after the outer guard has gone out of scope.
    #[test]
    fn concurrent_capture_scopes_are_disjoint() {
        let session_a = begin_session();
        let session_b = begin_session();

        // `begin_session` enters on the CALLING thread, so session B (begun second) is the one active
        // on THIS thread now; emit directly here to prove same-thread attribution follows the most
        // recently entered session, not "whichever session object was begun first."
        emit_marker("b-own-thread");

        // `CaptureToken::current()` — how `TestHook`/`WriterHook::default()` (22a-s8/s9) capture the
        // ambient session at construction time — observes exactly the session active on THIS thread.
        assert_eq!(
            CaptureToken::current().map(|t| t.session_id),
            Some(session_b.session_id),
            "CaptureToken::current() observes whichever session is active on the calling thread"
        );

        // A real, separate OS thread enters session A's cloned token and emits — cross-thread
        // attribution.
        let token_a = session_a.token();
        std::thread::spawn(move || {
            let _enter = token_a.enter();
            emit_marker("a-spawned-thread");
        })
        .join()
        .unwrap();

        // A second real OS thread enters A (outer), then NESTS an inner enter of B, emits under B, and
        // panics INSIDE the inner scope. After `catch_unwind` returns, the still-active OUTER guard (A)
        // must be the active session (property 1) — checked by an emission still inside the outer
        // block. The outer guard then drops at the end of that block, and a THIRD emission — still on
        // this SAME thread — must land in neither session (property 2), proving the outer guard's own
        // drop actually restored this thread's original (pre-entry) state.
        let token_a2 = session_a.token();
        let token_b = session_b.token();
        std::thread::spawn(move || {
            {
                let _enter_a = token_a2.enter();
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let _enter_b = token_b.enter();
                    emit_marker("b-nested-before-panic");
                    panic!(
                        "intentional unwind to prove the inner guard restores the OUTER session, not none"
                    );
                }));
                assert!(result.is_err(), "the inner entered closure must have panicked");
                // Property 1: the inner guard's drop (during the unwind above) restored the OUTER
                // session (A), not "none" — this emission is still inside the outer `enter_a` scope.
                emit_marker("a-after-nested-unwind");
                // `_enter_a` drops HERE, at the end of this block, on THIS thread.
            }
            // Property 2: on this SAME thread, after the outer guard's own drop, nothing is entered —
            // an emission here must land in neither session, and `CaptureToken::current()` observes
            // that directly as `None` (the negative case, complementing the positive check above).
            assert_eq!(
                CaptureToken::current().map(|t| t.session_id),
                None,
                "CaptureToken::current() is None once every entered guard on this thread has dropped"
            );
            emit_marker("unattributed-same-thread-after-outer-drop");
        })
        .join()
        .unwrap();

        let markers_of = |session: &CaptureSession| -> Vec<String> {
            session
                .events()
                .iter()
                .filter_map(|e| e.get("marker").cloned())
                .collect()
        };
        let a_markers = markers_of(&session_a);
        let b_markers = markers_of(&session_b);

        assert_eq!(
            a_markers,
            vec![
                "a-spawned-thread".to_string(),
                "a-after-nested-unwind".to_string()
            ]
        );
        assert_eq!(
            b_markers,
            vec![
                "b-own-thread".to_string(),
                "b-nested-before-panic".to_string()
            ]
        );
        assert!(
            !a_markers.contains(&"unattributed-same-thread-after-outer-drop".to_string())
                && !b_markers.contains(&"unattributed-same-thread-after-outer-drop".to_string()),
            "an event emitted after the outer guard's own drop, on that same thread, must be \
             attributed to neither session"
        );
    }

    fn emit_marker(marker: &str) {
        tracing::event!(target: TARGET_QUERYLOG, tracing::Level::INFO, marker = marker);
    }
}
