//! Standalone lifecycle core primitives (Phase 5 Slice 20.2-S2), fully wired into `ExecutionService`,
//! the HTTP/gRPC listeners, and the shutdown workers by Slice 20.2-S3a–S3x.
//!
//! This crate-private module supplies the three runtime-neutral primitives `service.rs` builds its
//! `default_shutdown_coordinator` from, the HTTP/gRPC listeners observe for graceful stop, and
//! `crate::runtime_bridge::shutdown_and_join` drives as the real, live caller of shutdown.
//!
//! The primitives and the invariants they enforce:
//!
//! * [`Lifecycle`] — one shared, cheaply cloneable, **monotonic** state (D4) behind a single mutex,
//!   plus a **race-free admission/work-registration fence** (D5) whose registration follows the actual
//!   work by RAII (D9): a registry entry disappears only when the final [`WorkRegistration`] clone
//!   drops, never by a speculative counter.
//! * [`ShutdownCoordinator`] — one **explicit, idempotent** shutdown join barrier (D6) that itself
//!   owns the fixed nine-step D7 order, records each barrier strictly *after* its operation completes
//!   (D10), contains action failures and panics so every later release step is still attempted,
//!   retains the *first* failure, and publishes a terminal `Stopped`/`Failed` **only after** all nine
//!   barrier attempts have completed. An unwind of the coordinator itself resumes from the recorded
//!   progress and makes the result `Failed`. Concurrent callers join the one operation and all
//!   receive the identical terminal result.
//!
//! Boundaries: no `unsafe` (the crate is `#![forbid(unsafe_code)]`); no Tokio/Tonic/Axum edge and
//! no async runtime (`std` + `grax_core` only); `grax-wire` is untouched; the one dependency edge is
//! one-way (`grax-server::lifecycle → grax_core + std`). This module adds no write arbiter — its state
//! mutex is admission/coordination only, never write ordering.
//!
//! The temporary S2→S3 module-wide `dead_code` staging allowance was removed in Phase 5 Slice 20.2-S3t,
//! once `crate::runtime_bridge::shutdown_and_join` gave `ExecutionService::shutdown` (and therefore
//! `ShutdownCoordinator`/`Lifecycle`) a real, live, non-test caller. Any item still dead after that
//! wiring carries its own narrow, individually justified `#[allow(dead_code)]`.

use crate::host_log::{HostedLogs, LogOutcomes};
use crate::hosted::{
    CloseDetail, DurableWork, LateCloseStatus, LateCloser, Release, ReleaseStatus, RetainedDatabase,
};
use crate::operator::OperationAtShutdown;
use crate::writer::{WriteRecord, WritesAtShutdown};
use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant};

use grax_core::CancellationToken;

// ---------------------------------------------------------------------------
// State, admission, and work-registration vocabulary
// ---------------------------------------------------------------------------

/// The standalone native lifecycle state. Mirrors the S1 wire vocabulary but is `pub(crate)` and takes
/// no wire dependency; S3 maps native ↔ wire. Deliberately **not** `PartialOrd`: `Failed` is terminal
/// yet is not an ordinal point on the clean chain, so transitions are explicit, never accidental.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) enum LifecycleState {
    Running,
    Draining,
    Stopping,
    Stopped,
    Failed,
}

/// The two resource/drain classes D7 distinguishes, recorded without importing any execution,
/// transport, scheduler, or wire type.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) enum WorkClass {
    Reader,
    Writer,
    /// An operation and the request that asks for one. Shutdown joins the operation's thread and
    /// then drains this class, which also covers a request with no thread yet.
    Operator,
}

/// The five lifecycle-relevant execution shapes an admitted unit of work may take (Phase 5 Slice
/// 20.3-Q01). Every registration records its exact kind; [`WorkKind::class`] is the sole, exhaustive
/// projection onto the coarser D7 [`WorkClass`] drain view — the two are never stored independently, so
/// they cannot drift.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) enum WorkKind {
    StreamingRead,
    ReadDispatch,
    AdminProjection,
    PlainWrite,
    DispatchWrite,
    Compaction,
    Backup,
}

impl WorkKind {
    /// The exhaustive, no-wildcard `WorkKind` -> `WorkClass` projection D7 drains by.
    pub(crate) const fn class(self) -> WorkClass {
        match self {
            WorkKind::StreamingRead | WorkKind::ReadDispatch | WorkKind::AdminProjection => {
                WorkClass::Reader
            }
            WorkKind::PlainWrite | WorkKind::DispatchWrite => WorkClass::Writer,
            WorkKind::Compaction | WorkKind::Backup => WorkClass::Operator,
        }
    }
}

/// A monotonic, never-reused admission identity. Ids start at 1; `WorkId(0)` is never issued.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub(crate) struct WorkId(u64);

/// A typed non-admission result. Returning this acquires **nothing** in the lifecycle core: no id, no
/// registry entry, no token cancellation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AdmissionError {
    /// Admission is closed; the service already left `Running` (the current state is carried).
    NotRunning(LifecycleState),
    /// The `u64` work-id space is exhausted (`u64::MAX` was already issued). Practically unreachable,
    /// but handled with checked arithmetic rather than a wrap that could alias a live registration.
    WorkIdExhausted,
    /// A new registration arrived during `publish_draining`'s short seal-before-publication interval
    /// (Phase 5 Slice 20.3-Q02): `LifecycleState` is still truthfully `Running`, but admission has
    /// already sealed and closure is waiting out any live submission handoffs. `NotRunning(Draining)`
    /// would lie about the current public state; this is the honest, immediate, non-waiting rejection.
    Sealed,
}

/// An RAII handle proving one unit of admitted work is registered with the lifecycle. It is cloneable
/// over one shared lease: an admitted operation may fan out into a caller handle, a blocking task, a
/// channel producer, and a buffered payload owner, and the registry entry is removed only when the
/// **final** share drops (D9). A non-cloneable handle would impose a false single-owner model and
/// could release lifecycle ownership while another part of the work still owns resources.
#[derive(Clone)]
#[must_use = "the registration must follow the admitted work until its final resource owner drops"]
pub(crate) struct WorkRegistration {
    query: Option<crate::query_registry::QueryRegistration>,
    lease: Arc<WorkLease>,
}

impl WorkRegistration {
    pub(crate) fn with_query(mut self, query: crate::query_registry::QueryRegistration) -> Self {
        self.query = Some(query);
        self
    }

    pub(crate) fn retire_query(&self) {
        if let Some(query) = &self.query {
            query.retire();
        }
    }

    pub(crate) fn claim_query_terminal(
        &self,
        outcome: crate::query_registry::QueryTerminalOutcome,
    ) -> Option<crate::query_registry::QueryTerminalClaimResult> {
        self.query
            .as_ref()
            .map(|query| query.claim_terminal(outcome))
    }

    pub(crate) fn claim_query_cause(
        &self,
        outcome: crate::query_registry::QueryTerminalOutcome,
    ) -> Option<crate::query_registry::QueryTerminalClaimResult> {
        self.query.as_ref()?.claim_cause(outcome)
    }

    /// The query lease this work registration carries, if any — cloned by a writer path that must
    /// close terminal control at its own last controllable boundary: commit entry for a plain write
    /// (S3a-c Story 8), pre-engine entry for a dispatch job (Story 9). The clone lets a commit-entry
    /// callback outlive the borrow of the surrounding unwind owner.
    pub(crate) fn query_registration(&self) -> Option<crate::query_registry::QueryRegistration> {
        self.query.clone()
    }

    /// A test-only registration probe (no production caller).
    #[cfg(test)]
    pub(crate) fn id(&self) -> WorkId {
        self.lease.id
    }

    /// A test-only registration probe (no production caller).
    #[cfg(test)]
    pub(crate) fn class(&self) -> WorkClass {
        self.lease.kind.class()
    }

    pub(crate) fn cancellation(&self) -> &CancellationToken {
        &self.lease.cancellation
    }
}

/// The typed, race-free rejection [`WorkHandoff::begin_submission`] returns when admission has already
/// sealed (Phase 5 Slice 20.3-Q02). A caller that observes this must not perform its nonblocking
/// submission — no `spawn_blocking`, no `try_send`, nothing that would create a task/job.
///
/// Phase 5 Slice 20.3-Q03 is the first real production caller (streaming reads); Q04-Q06 wire the
/// read-dispatch, admin-projection, and writer-job entry points through the same handoff.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HandoffError {
    Sealed,
}

/// The pending capability returned alongside a [`WorkRegistration`] by
/// [`Lifecycle::register_work_with_handoff`] (Phase 5 Slice 20.3-Q02): proof the caller may attempt
/// exactly one nonblocking-submission bracket before admission closes. Holding this across parsing,
/// resource assembly, or an async permit wait does **not** block `publish_draining` — only a WON
/// [`SubmissionGuard`] (below) does, and only for the short duration of the actual submission call.
///
/// Phase 5 Slice 20.3-Q03 is the first real production caller (streaming reads, via
/// `ExecutionService::register_reader_with_handoff`); Q04-Q06 wire the read-dispatch,
/// admin-projection, and writer-job entry points through the same handoff.
pub(crate) struct WorkHandoff {
    lifecycle: Weak<LifecycleInner>,
    id: WorkId,
    /// Held so the registry entry outlives the handoff attempt regardless of what the caller does with
    /// its own separately-returned `WorkRegistration` clone; never read directly (D9 drop-only share).
    registration: WorkRegistration,
}

impl WorkHandoff {
    /// Attempt to win the short, exclusive submission bracket. Under the lifecycle mutex: if `Running`
    /// and not yet sealed, insert this exact `WorkId` into the active-handoff set and return a live
    /// [`SubmissionGuard`]; otherwise return [`HandoffError::Sealed`] without ever inserting. The
    /// check-and-insert is one atomic critical section — there is no window where a caller could
    /// observe "not yet sealed" and then insert after a concurrent seal, or vice versa.
    ///
    /// A winning caller must keep the returned guard alive across exactly one immediate, nonblocking
    /// submission call (`spawn_blocking`/`try_send`) and drop it immediately afterward. It must not
    /// await, run user code, or enter the spawned/blocking work while the guard is held — the guard
    /// brackets the submission instant, not the work's own execution.
    pub(crate) fn begin_submission(self) -> Result<SubmissionGuard, HandoffError> {
        let WorkHandoff {
            lifecycle,
            id,
            registration,
        } = self;
        let Some(inner) = lifecycle.upgrade() else {
            return Err(HandoffError::Sealed);
        };
        {
            let mut data = lock_state(&inner);
            if data.state != LifecycleState::Running || data.handoffs_sealed {
                #[cfg(test)]
                emit_event(&inner, TestEvent::HandoffRejected(id));
                return Err(HandoffError::Sealed);
            }
            data.active_handoffs.insert(id);
            #[cfg(test)]
            emit_event(&inner, TestEvent::HandoffActivated(id));
        }
        Ok(SubmissionGuard {
            lifecycle,
            id,
            registration,
        })
    }
}

/// The active submission bracket a won [`WorkHandoff::begin_submission`] returns (Phase 5 Slice
/// 20.3-Q02). While live, `publish_draining` cannot publish `Draining` — it seals admission (so no
/// FUTURE handoff can win) and then waits for every already-active guard to drop. The caller holds no
/// lifecycle mutex while this guard is live; it brackets only the one nonblocking submission call.
///
/// Phase 5 Slice 20.3-Q03 is the first real production caller (streaming reads); Q04-Q06 wire the
/// read-dispatch, admin-projection, and writer-job entry points through the same handoff.
#[must_use = "keep the submission guard alive through the nonblocking submission call"]
pub(crate) struct SubmissionGuard {
    lifecycle: Weak<LifecycleInner>,
    id: WorkId,
    /// Held purely for its `Drop` (D9), matching `WorkLease`'s existing drop-only share convention:
    /// keeps the registry entry alive for at least as long as the active submission bracket. Never
    /// read outside its own `Drop`, matching `ReadRegistration::Held`'s identical field-level allow.
    #[allow(dead_code)]
    registration: WorkRegistration,
}

impl Drop for SubmissionGuard {
    /// Removes this exact `WorkId` from the active-handoff set under the lifecycle mutex, emits the
    /// test observation while still holding it, releases the mutex, THEN notifies `handoff_changed` —
    /// mirroring `WorkLease::drop`'s existing "unlock, then notify" ordering so a parked
    /// `publish_draining` waiter reacquiring the same mutex here can never nest or deadlock. The held
    /// `WorkRegistration` drops only after this whole body returns, so its own possible final
    /// `WorkLease::drop` reacquires the mutex cleanly, never while it is still held here.
    fn drop(&mut self) {
        if let Some(inner) = self.lifecycle.upgrade() {
            {
                let mut data = lock_state(&inner);
                data.active_handoffs.remove(&self.id);
                #[cfg(test)]
                emit_event(&inner, TestEvent::HandoffReleased(self.id));
            }
            inner.handoff_changed.notify_all();
        }
    }
}

/// One shared, cheaply cloneable view of the lifecycle state and admission fence. Every clone reads the
/// same value.
#[derive(Clone)]
pub(crate) struct Lifecycle {
    inner: Arc<LifecycleInner>,
}

struct LifecycleInner {
    state: Mutex<LifecycleData>,
    /// The work-registry condvar (Phase 5 Slice 20.2-S3n4): signaled by every [`WorkLease`] removal
    /// attempt (unconditionally, via `notify_all`), never on insertion (admission is already sealed by
    /// the time a drain wait can matter). Paired with `state`, not a second lock: a waiter's predicate
    /// check and its transition into [`Condvar::wait`] share one guard.
    work_changed: Condvar,
    /// The submission-handoff condvar (Phase 5 Slice 20.3-Q02): signaled by every [`SubmissionGuard`]
    /// drop, never on activation. Separate from `work_changed` so a handoff release never masquerades
    /// as a class-registry drain change; both share the same `state` mutex.
    handoff_changed: Condvar,
    /// What [`Lifecycle::on_first_seal`] was given.
    seal_hook: OnceLock<Box<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    hook: Option<TestHook>,
    #[cfg(test)]
    durable: Mutex<DurableTest>,
}

/// One of the operations a hosted shutdown must finish before anything is closed.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DurableOp {
    Seal,
    Cancel,
    Commits,
    Scheduler,
    Writer,
    /// After the release step's close, before the serving claim's shares go.
    Close,
    /// In a late close, before its wait for readers.
    LateDrain,
    /// In a late close, before it closes the logs.
    LateLogs,
    /// In a late close, before it releases the database.
    LateRelease,
}

#[cfg(test)]
#[derive(Default)]
struct DurableTest {
    faults: Vec<(DurableOp, Option<Arc<TestGate>>, bool)>,
    ran: Vec<DurableOp>,
}

struct LifecycleData {
    state: LifecycleState,
    /// The next id to issue, or `None` once the space is exhausted. Registry length/entries are the
    /// sole authority on "active work"; there is no separate counter that could underflow.
    next_work_id: Option<u64>,
    work: BTreeMap<WorkId, RegisteredWork>,
    /// Every successfully registered `WorkKind`, in insertion order (Phase 5 Slice 20.3-Q01). Test-only
    /// observation compiled out of production; not consulted by any admission/drain/shutdown decision.
    #[cfg(test)]
    registration_kind_history: Vec<WorkKind>,
    /// Monotonic: set by `seal_admission`, never reset (Phase 5 Slice
    /// 20.3-Q02). Once true, every subsequent `begin_submission`/new registration is rejected without
    /// acquiring anything.
    handoffs_sealed: bool,
    /// The exact `WorkId`s with a currently live `SubmissionGuard` — the precise predicate
    /// `publish_draining` waits on, not a speculative counter (Phase 5 Slice 20.3-Q02). Pending (not
    /// yet activated) handoffs are deliberately NOT members: only a WON, in-progress submission
    /// bracket blocks `Draining` publication.
    active_handoffs: BTreeSet<WorkId>,
}

struct RegisteredWork {
    kind: WorkKind,
    cancellation: CancellationToken,
}

/// Count registry entries currently classed `class` under an already-locked `data` (Phase 5 Slice
/// 20.2-S3n4). The `BTreeMap` remains the sole registration authority — no second counter — so this is
/// the one shared filter both [`Lifecycle::wait_for_class_drained`]'s predicate and the test-only
/// [`Lifecycle::registered_work_count`] snapshot use. The exact `WorkKind` (Phase 5 Slice 20.3-Q01) is
/// the one stored value; class is always derived from it, never stored separately.
fn class_count(data: &LifecycleData, class: WorkClass) -> usize {
    data.work
        .values()
        .filter(|work| work.kind.class() == class)
        .count()
}

/// The unique owner of one registry entry's lifetime. `Drop` (running once, after the last
/// [`WorkRegistration`] clone drops) removes the id under the lifecycle lock; the removed
/// [`RegisteredWork`] and its token are dropped *after* the lock is released so no token/captured
/// destructor runs under it.
struct WorkLease {
    lifecycle: Weak<LifecycleInner>,
    id: WorkId,
    #[cfg(test)]
    kind: WorkKind,
    cancellation: CancellationToken,
}

impl Drop for WorkLease {
    fn drop(&mut self) {
        if let Some(inner) = self.lifecycle.upgrade() {
            let removed = {
                let mut data = lock_state(&inner);
                data.work.remove(&self.id)
            };
            // Notify unconditionally, for every removal attempt, AFTER releasing `state` (Phase 5 Slice
            // 20.2-S3n4): `notify_all` (never `notify_one`) so a future reader-class waiter (S3o6)
            // sharing this same condvar can never be starved by a writer-class wakeup or vice versa —
            // every waiter cheaply rechecks its own class predicate under the mutex. The removed
            // `RegisteredWork`/token is dropped separately, after the notification, so no
            // token/captured destructor runs under the lock or ahead of the wake.
            inner.work_changed.notify_all();
            drop(removed);
        }
    }
}

impl Lifecycle {
    /// Construct a standalone lifecycle whose state starts `Running` with an empty registry and next
    /// id 1 (Phase 5 Slice 20.2-S3n4). Every [`ShutdownCoordinator`] is built FROM an already-built
    /// `Lifecycle` (never the reverse) so a caller — `service.rs`'s `default_shutdown_coordinator`, in
    /// particular — can capture a clone of the exact same lifecycle in a D7 action BEFORE the
    /// coordinator that owns it exists.
    pub(crate) fn new() -> Self {
        Self::build(
            #[cfg(test)]
            None,
        )
    }

    /// The private, hook-bearing construction path. Exposes no way for a caller to inject arbitrary
    /// initial state (state/next-id/registry are always the fixed starting values above); only the
    /// `#[cfg(test)]` observation hook varies.
    fn build(#[cfg(test)] hook: Option<TestHook>) -> Self {
        Lifecycle {
            inner: Arc::new(LifecycleInner {
                state: Mutex::new(LifecycleData {
                    state: LifecycleState::Running,
                    next_work_id: Some(1),
                    work: BTreeMap::new(),
                    #[cfg(test)]
                    registration_kind_history: Vec::new(),
                    handoffs_sealed: false,
                    active_handoffs: BTreeSet::new(),
                }),
                work_changed: Condvar::new(),
                handoff_changed: Condvar::new(),
                seal_hook: OnceLock::new(),
                #[cfg(test)]
                hook,
                #[cfg(test)]
                durable: Mutex::default(),
            }),
        }
    }

    #[cfg(test)]
    fn new_with_test_hook(hook: TestHook) -> Self {
        Self::build(Some(hook))
    }

    /// A minimal, `#[cfg(test)]`-only bridge letting `service::tests` build a STANDALONE,
    /// hook-wired `Lifecycle` — one that emits `TestEvent`s (most importantly
    /// [`TestEvent::ClassWaitParked`]) — before it is threaded into a hand-built `ShutdownActions`
    /// table (Phase 5 Slice 20.2-S3n4, `finish_commits_waits_for_past_commit_writer_terminal`).
    /// `Lifecycle::new_with_test_hook`/`TestHook` stay private to this module;
    /// [`ShutdownCoordinator::new_with_admission_test_hook`] already covers building a hook-wired
    /// `Lifecycle` INSIDE the coordinator, but that test needs the reverse construction order — a
    /// `Lifecycle` clone captured inside `actions` BEFORE the coordinator (and its `actions` table)
    /// exists — exactly the ordering `Lifecycle::new` itself exists to support for the non-hooked
    /// case, so this constructor mirrors it one level down.
    ///
    /// Deliberately narrower than `TestHook`'s full shape: it wires only the `TestEvent` channel, not
    /// `registration_locked`/`closure_locked` gating, since no known standalone-`Lifecycle` caller
    /// needs to freeze `register_work`/`publish_draining` at a linearization point outside a
    /// `ShutdownCoordinator`.
    #[cfg(test)]
    pub(crate) fn new_with_test_event_sender(events: std::sync::mpsc::Sender<TestEvent>) -> Self {
        Self::new_with_test_hook(TestHook {
            events: Arc::new(Mutex::new(events)),
            registration_locked: None,
            closure_locked: None,
        })
    }

    /// A locked snapshot of the current state. Every clone observes the same value.
    pub(crate) fn state(&self) -> LifecycleState {
        lock_state(&self.inner).state
    }

    /// The D5 admission fence's shared registration body (Phase 5 Slice 20.3-Q02): one state check,
    /// one checked ID allocation, one registry insertion, one kind-history append — used by both
    /// [`Lifecycle::register_work`] and [`Lifecycle::register_work_with_handoff`] so the two entry
    /// points can never diverge on what "admitted" means. `AdmissionError::Sealed` is returned only
    /// for a truthful `Running`-but-sealed observation during `publish_draining`'s short
    /// seal-before-publication interval; anything already past `Running` still gets the real
    /// `NotRunning(actual_state)`.
    ///
    /// The caller must create no governed reservation, snapshot, lane submission, or blocking task
    /// before this returns `Ok`, so a returned [`AdmissionError`] truly means nothing was acquired.
    fn register_work_locked(
        &self,
        kind: WorkKind,
        cancellation: CancellationToken,
    ) -> Result<WorkRegistration, AdmissionError> {
        #[cfg(test)]
        let reg_gate = self.registration_gate();
        #[cfg(test)]
        self.emit_event(TestEvent::RegistrationLockAttempted);

        let mut data = lock_state(&self.inner);

        #[cfg(test)]
        if let Some(gate) = &reg_gate {
            gate.enter();
        }

        if data.state != LifecycleState::Running {
            let state = data.state;
            drop(data);
            return Err(AdmissionError::NotRunning(state));
        }
        if data.handoffs_sealed {
            drop(data);
            return Err(AdmissionError::Sealed);
        }
        let id_value = match data.next_work_id {
            Some(value) => value,
            None => {
                drop(data);
                return Err(AdmissionError::WorkIdExhausted);
            }
        };
        let id = WorkId(id_value);
        // Compute the next slot with checked arithmetic *before* insertion: `u64::MAX` is a valid final
        // id and flips the counter to `None`; no id wraps, aliases an earlier registration, or reuses 0.
        data.next_work_id = id_value.checked_add(1);
        data.work.insert(
            id,
            RegisteredWork {
                kind,
                cancellation: cancellation.clone(),
            },
        );
        #[cfg(test)]
        data.registration_kind_history.push(kind);
        drop(data);

        Ok(WorkRegistration {
            query: None,
            lease: Arc::new(WorkLease {
                lifecycle: Arc::downgrade(&self.inner),
                id,
                #[cfg(test)]
                kind,
                cancellation,
            }),
        })
    }

    /// Test-only plain-registration scaffolding retained for the lifecycle unit suite and the one
    /// deliberate `service.rs` shutdown-invariant bypass,
    /// `coordinator_terminal_invariant_remains_failed_after_repair`. This is not a production
    /// registration path; production callers use [`Lifecycle::register_work_with_handoff`].
    #[cfg(test)]
    pub(crate) fn register_work(
        &self,
        kind: WorkKind,
        cancellation: CancellationToken,
    ) -> Result<WorkRegistration, AdmissionError> {
        self.register_work_locked(kind, cancellation)
    }

    /// [`Lifecycle::register_work`] plus a [`WorkHandoff`] pending capability for the SAME accepted
    /// `WorkId` (Phase 5 Slice 20.3-Q02): the returned registration and the handoff's own internal
    /// clone of it refer to one registry entry, so a pending/active handoff can never outlive its
    /// registry ownership by accident.
    ///
    /// Phase 5 Slice 20.3-Q03 is the first real production caller (streaming reads, via
    /// `ExecutionService::register_reader_with_handoff`); Q04-Q06 wire the read-dispatch,
    /// admin-projection, and writer-job entry points through the same handoff.
    pub(crate) fn register_work_with_handoff(
        &self,
        kind: WorkKind,
        cancellation: CancellationToken,
    ) -> Result<(WorkRegistration, WorkHandoff), AdmissionError> {
        let registration = self.register_work_locked(kind, cancellation)?;
        let handoff = WorkHandoff {
            lifecycle: Arc::downgrade(&self.inner),
            id: registration.lease.id,
            registration: registration.clone(),
        };
        Ok((registration, handoff))
    }

    /// A locked snapshot of every `kind` successfully registered on this lifecycle, in insertion order
    /// (Phase 5 Slice 20.3-Q01). Test-only observation: a rejected registration appends nothing, and
    /// this history is never consulted by any production admission/drain/shutdown decision.
    #[cfg(test)]
    pub(crate) fn registration_kind_history(&self) -> Vec<WorkKind> {
        lock_state(&self.inner).registration_kind_history.clone()
    }

    /// A locked snapshot count of registry entries currently classed `class` (Phase 5 Slice 20.2 S3f1).
    /// Locks `LifecycleData` once and counts `work.values()` whose stored class equals the argument; it
    /// returns a snapshot only — no wait, notify, mutation, token clone, or id/registration exposure.
    /// The sole test-only lifetime oracle for the S3f writer/reader focused proofs.
    /// The real drain waits are proven by the shutdown tests in `service.rs`.
    #[cfg(test)]
    pub(crate) fn registered_work_count(&self, class: WorkClass) -> usize {
        class_count(&lock_state(&self.inner), class)
    }

    /// The number of registered writers, or `None` while admission is not sealed: a registration
    /// could still succeed, or a submission handoff is still active.
    pub(crate) fn sealed_writer_count(&self) -> Option<usize> {
        let data = lock_state(&self.inner);
        let sealed = data.handoffs_sealed && data.active_handoffs.is_empty();
        sealed.then(|| {
            data.work
                .values()
                .filter(|work| work.kind.class() == WorkClass::Writer)
                .count()
        })
    }

    /// Block until the lifecycle's `class` registry is empty (Phase 5 Slice 20.2-S3n4): the production
    /// D7 slot-4 (`FinishCommits`) drain primitive. Standard condvar predicate loop: the predicate
    /// check and the transition into [`Condvar::wait`] share one guard, so a registration removal can
    /// never happen between an unlocked count check and parking. [`WorkLease::drop`] must itself
    /// acquire this same `state` mutex before it can remove an entry and `notify_all`, so a
    /// notification that races before this call actually parks is never lost — it simply means the
    /// removal already happened before this method's own next (or first) lock acquisition, and the
    /// freshly reacquired guard reflects it directly.
    ///
    /// Slot 2 has already sealed registration under this same lock before slot 4 ever runs
    /// (`register_work`'s D5 fence checks `Running` under this mutex), so the predicate can only shrink
    /// from here — no generation counter is needed.
    ///
    /// Deliberately **unbounded**: no timeout, deadline, or retry budget (D8). A write that has passed
    /// the storage pre-commit check must be allowed to finish the durable commit/fsync however long
    /// that takes; a leaked registration must surface as a shutdown that never completes, never a
    /// falsely completed barrier.
    pub(crate) fn wait_for_class_drained(&self, class: WorkClass) {
        self.wait_for_class(class, None);
    }

    /// The bounded form, for work a hosted shutdown may give up on. False if `class` still has a
    /// registration at `deadline`.
    pub(crate) fn wait_for_class_drained_until(&self, class: WorkClass, deadline: Instant) -> bool {
        self.wait_for_class(class, Some(deadline))
    }

    fn wait_for_class(&self, class: WorkClass, deadline: Option<Instant>) -> bool {
        let mut data = lock_state(&self.inner);
        while class_count(&data, class) != 0 {
            let remaining = deadline.map(|at| at.saturating_duration_since(Instant::now()));
            if remaining == Some(Duration::ZERO) {
                return false;
            }
            #[cfg(test)]
            self.emit_event(TestEvent::ClassWaitParked(class));
            data = match remaining {
                None => wait_state(&self.inner.work_changed, data),
                Some(remaining) => {
                    self.inner
                        .work_changed
                        .wait_timeout(data, remaining)
                        .unwrap_or_else(PoisonError::into_inner)
                        .0
                }
            };
        }
        true
    }

    /// Has `hook` run when admission is first sealed; a second hook is ignored.
    ///
    /// It runs once, under the lifecycle lock, so whoever sees admission sealed sees what it did.
    /// It must therefore not call back into the lifecycle, and the locks it takes come after this
    /// one.
    pub(crate) fn on_first_seal(&self, hook: impl Fn() + Send + Sync + 'static) {
        let _ = self.inner.seal_hook.set(Box::new(hook));
    }

    /// Seal admission, wait out the submissions already won, and publish `Running → Draining`.
    /// Safe to repeat in any state.
    ///
    /// The first call runs the [`Lifecycle::on_first_seal`] hook before it waits or publishes. The
    /// answer is false only if the hook panicked in this call; admission is sealed all the same.
    ///
    /// Phase 5 Slice 20.3-Q02: sealing and publication are no longer one instant. Once `Running` is
    /// observed, `handoffs_sealed` is set FIRST (permanently — no later registration/handoff can ever
    /// win again), then this waits for every currently WON `SubmissionGuard` to drop before writing
    /// `Draining`. A winning guard therefore always completes its nonblocking submission strictly
    /// before `Draining` becomes visible; a handoff that loses the seal race is rejected immediately
    /// and never waits or retries. Pending (not-yet-activated) handoffs are deliberately excluded from
    /// this predicate — see `LifecycleData::active_handoffs`'s own doc comment.
    pub(crate) fn seal_admission(&self) -> bool {
        #[cfg(test)]
        self.durable_fault_point(DurableOp::Seal);
        #[cfg(test)]
        let gate = self.closure_gate();
        #[cfg(test)]
        self.emit_event(TestEvent::ClosureLockAttempted);
        let hook_completed = {
            let mut data = lock_state(&self.inner);
            #[cfg(test)]
            if let Some(gate) = &gate {
                gate.enter();
            }
            let first = !std::mem::replace(&mut data.handoffs_sealed, true);
            // Contained: an unwind here would leave admission sealed and `Draining` unpublished.
            let hook = self.inner.seal_hook.get().filter(|_| first);
            let completed = hook.is_none_or(isolate);
            #[cfg(test)]
            self.emit_event(TestEvent::HandoffsSealed);
            while !data.active_handoffs.is_empty() {
                #[cfg(test)]
                self.emit_event(TestEvent::HandoffSealWaitParked(data.active_handoffs.len()));
                data = wait_state(&self.inner.handoff_changed, data);
            }
            if data.state == LifecycleState::Running {
                data.state = LifecycleState::Draining;
            }
            completed
        };
        #[cfg(test)]
        self.durable_ran(DurableOp::Seal);
        hook_completed
    }

    /// True once no registration can succeed and no submission handoff is active.
    pub(crate) fn admission_sealed(&self) -> bool {
        self.sealed_writer_count().is_some()
    }

    /// Snapshot every registered token under the lock, release it, then cancel
    /// each token outside the lock with a per-token panic boundary. Returns whether every cancellation
    /// completed without unwinding. The barrier is recorded by the caller only after this returns, so
    /// the record is causally later than the whole cancellation fan-out (D10).
    pub(crate) fn cancel_registered_work(&self) -> bool {
        let snapshot: Vec<CancellationToken> = {
            let data = lock_state(&self.inner);
            // Newest first: a statement still queued behind another is cancelled before the one
            // whose end would let it be picked up.
            data.work
                .values()
                .rev()
                .map(|work| work.cancellation.clone())
                .collect()
        };
        let mut ok = true;
        for token in snapshot {
            if !isolate(|| token.cancel()) {
                ok = false;
            }
        }
        ok
    }

    /// Make the next `op` wait at `hold`, then panic if `panic`, before it does anything.
    #[cfg(test)]
    pub(crate) fn arm_durable_fault(
        &self,
        op: DurableOp,
        hold: Option<Arc<TestGate>>,
        panic: bool,
    ) {
        let mut test = self
            .inner
            .durable
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        test.faults.push((op, hold, panic));
    }

    #[cfg(test)]
    pub(crate) fn durable_fault_point(&self, op: DurableOp) {
        let fault = {
            let mut test = self
                .inner
                .durable
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let armed = test.faults.iter().position(|fault| fault.0 == op);
            armed.map(|index| test.faults.remove(index))
        };
        if let Some((_, hold, panic)) = fault {
            if let Some(hold) = hold {
                hold.enter();
            }
            assert!(!panic, "injected fault in {op:?}");
        }
    }

    #[cfg(test)]
    pub(crate) fn durable_ran(&self, op: DurableOp) {
        let mut test = self
            .inner
            .durable
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        test.ran.push(op);
    }

    /// The operations that really ran, in order.
    #[cfg(test)]
    pub(crate) fn durable_runs(&self) -> Vec<DurableOp> {
        let test = self
            .inner
            .durable
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        test.ran.clone()
    }

    #[cfg(test)]
    pub(crate) fn emit_event(&self, event: TestEvent) {
        emit_event(&self.inner, event);
    }

    #[cfg(test)]
    fn registration_gate(&self) -> Option<Arc<TestGate>> {
        self.inner
            .hook
            .as_ref()
            .and_then(|hook| hook.registration_locked.clone())
    }

    #[cfg(test)]
    fn closure_gate(&self) -> Option<Arc<TestGate>> {
        self.inner
            .hook
            .as_ref()
            .and_then(|hook| hook.closure_locked.clone())
    }
}

// ---------------------------------------------------------------------------
// Shutdown coordinator vocabulary
// ---------------------------------------------------------------------------

/// The nine fixed D7 shutdown steps, in order. Public so a [`ShutdownReport`] can name which step a
/// barrier or failure belongs to; the canonical order itself stays crate-private (see [`ShutdownStep::ALL`]).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[non_exhaustive]
pub enum ShutdownStep {
    StopListeners,
    CloseAdmission,
    CancelWork,
    FinishCommits,
    StopScheduler,
    DrainReaders,
    JoinWriter,
    JoinLog,
    ReleaseBackend,
}

impl ShutdownStep {
    /// The single source of truth for the D7 order; iterate this rather than duplicating it.
    pub(crate) const ALL: [ShutdownStep; 9] = [
        ShutdownStep::StopListeners,
        ShutdownStep::CloseAdmission,
        ShutdownStep::CancelWork,
        ShutdownStep::FinishCommits,
        ShutdownStep::StopScheduler,
        ShutdownStep::DrainReaders,
        ShutdownStep::JoinWriter,
        ShutdownStep::JoinLog,
        ShutdownStep::ReleaseBackend,
    ];
}

/// A cheaply cloneable, non-panic-payload error a shutdown action returns. `Arc<str>` keeps the first
/// terminal failure cheap to clone and identical for every waiter.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ShutdownActionError {
    message: Arc<str>,
    timed_out: bool,
    /// Why a close did not release the database.
    close: Option<CloseDetail>,
}

impl ShutdownActionError {
    pub(crate) fn new(message: impl Into<Arc<str>>) -> Self {
        ShutdownActionError {
            message: message.into(),
            timed_out: false,
            close: None,
        }
    }

    /// The database did not close.
    pub(crate) fn close(detail: CloseDetail) -> Self {
        ShutdownActionError {
            close: Some(detail),
            ..Self::new("the database did not close")
        }
    }

    /// The step gave up waiting at its deadline.
    pub(crate) fn timed_out() -> Self {
        ShutdownActionError {
            timed_out: true,
            ..Self::new("shutdown step deadline reached")
        }
    }
}

/// The outcome recorded for one step's barrier.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ShutdownStepOutcome {
    Completed,
    Failed(ShutdownActionError),
    TimedOut,
    Panicked,
    Invariant(&'static str),
}

/// One recorded barrier: the step and the outcome its underlying operation reached.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ShutdownBarrier {
    pub(crate) step: ShutdownStep,
    pub(crate) outcome: ShutdownStepOutcome,
}

/// The classified cause of a terminal `Failed`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ShutdownFailureCause {
    Action(ShutdownActionError),
    TimedOut,
    Panicked,
    Invariant(&'static str),
}

/// The first failure encountered during shutdown, retained and returned identically to all callers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ShutdownFailure {
    pub(crate) step: ShutdownStep,
    pub(crate) cause: ShutdownFailureCause,
}

/// The single terminal result every shutdown caller receives.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ShutdownResult {
    Stopped,
    Failed(ShutdownFailure),
}

/// The public, closed terminal classification of a completed shutdown (Phase 5 Slice 20.2-S4a1). A
/// deliberately narrower public projection of [`ShutdownResult`] — it carries no failure cause or
/// message. D4 fixes this as the complete terminal vocabulary, so it is not `#[non_exhaustive]`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShutdownStatus {
    Stopped,
    Failed,
}

/// How one shutdown step ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum StepOutcome {
    Completed,
    Failed(FailureCause),
    /// The step gave up waiting at its deadline.
    TimedOut,
    /// No outcome was recorded for the step.
    NotRun,
}

/// Why a shutdown step failed. Carries no message or panic payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum FailureCause {
    ActionFailed,
    Panicked,
    SchedulerWorkerPanicked,
    WriterThreadPanicked,
    LogFailed,
    /// The database did not close.
    Close(CloseDetail),
}

/// An immutable, public, post-hoc snapshot of one completed shutdown run: its terminal
/// [`ShutdownStatus`], the first failed step if any, the exact
/// [`ShutdownStep`] order its barriers were recorded in, and each step's [`StepOutcome`]. Exposes no
/// internal failure message or panic payload.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShutdownReport {
    status: ShutdownStatus,
    failed_step: Option<ShutdownStep>,
    barrier_steps: Vec<ShutdownStep>,
    step_outcomes: Vec<(ShutdownStep, StepOutcome)>,
    writes_at_shutdown: Option<WritesAtShutdown>,
    durable_work_settled: Option<bool>,
    steps_finished_late: Option<Vec<ShutdownStep>>,
    release_status: Option<ReleaseStatus>,
    log_outcomes: Option<LogOutcomes>,
    /// Boxed to keep a report small enough to be handed back inside an error.
    operation_at_shutdown: Option<Box<OperationAtShutdown>>,
}

impl ShutdownReport {
    /// The operation, [`ExecutionService::compact`](crate::ExecutionService::compact) or
    /// [`ExecutionService::backup`](crate::ExecutionService::backup),
    /// that was running when shutdown came to cancel it, as of when the report was made: how long
    /// shutdown waited for it, and how it ended. `None` if none was running then: one that ended
    /// after admission closed but before the cancellation is not reported. `None` also if shutdown
    /// never got to cancel, in which case [`ShutdownReport::durable_work_settled`] is
    /// `Some(false)` and the operation may still be running.
    ///
    /// The wait includes a compaction's reading of figures, and the time of the step which could
    /// not be interrupted is not measured.
    pub fn operation_at_shutdown(&self) -> Option<OperationAtShutdown> {
        self.operation_at_shutdown.as_deref().copied()
    }

    /// What became of each log, as of when the report was made: a log that timed out is still being
    /// closed. `None` for a service started with
    /// [`ExecutionService::start`](crate::ExecutionService::start), and if the log step did not
    /// close them: for example because the durable work was unfinished, when the service still
    /// holds both, or because the step never ran or unwound first.
    pub fn log_outcomes(&self) -> Option<LogOutcomes> {
        self.log_outcomes
    }

    /// What became of the database. It records what the close did, whatever the steps and
    /// [`status`](Self::status) say. `None` for a service started with
    /// [`ExecutionService::start`](crate::ExecutionService::start).
    pub fn release_status(&self) -> Option<ReleaseStatus> {
        self.release_status
    }

    /// The steps whose work was still missing when they ended and was done by a later step, as of
    /// when the report was made. A step that failed only after its work is not listed. `None` for a
    /// service started with [`ExecutionService::start`](crate::ExecutionService::start).
    pub fn steps_finished_late(&self) -> Option<&[ShutdownStep]> {
        self.steps_finished_late.as_deref()
    }

    /// Whether, when the report was made, admission was sealed, commits were drained and the
    /// scheduler and writer threads were joined. It can be true with a failed step, when a later
    /// step finished the work. `None` for a service started with
    /// [`ExecutionService::start`](crate::ExecutionService::start).
    pub fn durable_work_settled(&self) -> Option<bool> {
        self.durable_work_settled
    }

    /// The writes a hosted shutdown waited for, and how each ended. `None` for a service started
    /// with [`ExecutionService::start`](crate::ExecutionService::start), and for a run in which
    /// admission was never confirmed sealed.
    pub fn writes_at_shutdown(&self) -> Option<&WritesAtShutdown> {
        self.writes_at_shutdown.as_ref()
    }

    /// The completed run's terminal classification.
    pub fn status(&self) -> ShutdownStatus {
        self.status
    }

    /// The first step that failed, or `None` for a clean `Stopped` run.
    /// A run that failed only because the coordinator itself panicked names the step it was at.
    pub fn failed_step(&self) -> Option<ShutdownStep> {
        self.failed_step
    }

    /// The exact steps whose barriers were recorded, in the order they were recorded. A barrier is
    /// recorded only after its action completes. All nine are present unless the coordinator
    /// panicked again while recovering from its own panic.
    pub fn barrier_steps(&self) -> &[ShutdownStep] {
        &self.barrier_steps
    }

    /// One outcome per step, all nine in canonical order, whether or not an earlier step failed.
    /// [`status`](Self::status) can be `Failed` with all nine `Completed`, when the coordinator
    /// itself panicked or its final state check failed; [`failed_step`](Self::failed_step) names
    /// the step it was at, `ReleaseBackend` for the final check.
    pub fn step_outcomes(&self) -> &[(ShutdownStep, StepOutcome)] {
        &self.step_outcomes
    }
}

/// One shutdown step's release action. Boxed `FnMut` (not `FnOnce`) so invocation and destruction can
/// be panic-isolated in separate boundaries; each box is nevertheless taken and invoked exactly once.
pub(crate) type ShutdownAction =
    Box<dyn FnMut() -> Result<(), ShutdownActionError> + Send + 'static>;

/// The seven-plus-two per-step actions the owner supplies. In S2 these are trivial test closures; in
/// S3 they perform the real listener stop, cancel, commit-settle, scheduler/reader/writer/log joins,
/// and backend release.
pub(crate) struct ShutdownActions {
    stop_listeners: Option<ShutdownAction>,
    close_admission: Option<ShutdownAction>,
    cancel_work: Option<ShutdownAction>,
    finish_commits: Option<ShutdownAction>,
    stop_scheduler: Option<ShutdownAction>,
    drain_readers: Option<ShutdownAction>,
    join_writer: Option<ShutdownAction>,
    join_log: Option<ShutdownAction>,
    release_backend: Option<ShutdownAction>,
}

impl ShutdownActions {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        stop_listeners: ShutdownAction,
        close_admission: ShutdownAction,
        cancel_work: ShutdownAction,
        finish_commits: ShutdownAction,
        stop_scheduler: ShutdownAction,
        drain_readers: ShutdownAction,
        join_writer: ShutdownAction,
        join_log: ShutdownAction,
        release_backend: ShutdownAction,
    ) -> Self {
        ShutdownActions {
            stop_listeners: Some(stop_listeners),
            close_admission: Some(close_admission),
            cancel_work: Some(cancel_work),
            finish_commits: Some(finish_commits),
            stop_scheduler: Some(stop_scheduler),
            drain_readers: Some(drain_readers),
            join_writer: Some(join_writer),
            join_log: Some(join_log),
            release_backend: Some(release_backend),
        }
    }

    fn slot(&mut self, step: ShutdownStep) -> &mut Option<ShutdownAction> {
        match step {
            ShutdownStep::StopListeners => &mut self.stop_listeners,
            ShutdownStep::CloseAdmission => &mut self.close_admission,
            ShutdownStep::CancelWork => &mut self.cancel_work,
            ShutdownStep::FinishCommits => &mut self.finish_commits,
            ShutdownStep::StopScheduler => &mut self.stop_scheduler,
            ShutdownStep::DrainReaders => &mut self.drain_readers,
            ShutdownStep::JoinWriter => &mut self.join_writer,
            ShutdownStep::JoinLog => &mut self.join_log,
            ShutdownStep::ReleaseBackend => &mut self.release_backend,
        }
    }
}

impl Drop for ShutdownActions {
    /// Actions still here are being discarded, possibly during an unwind, where a second panic
    /// would abort.
    fn drop(&mut self) {
        for step in ShutdownStep::ALL {
            if let Some(action) = self.slot(step).take() {
                isolate(move || drop(action));
            }
        }
    }
}

/// The explicit, idempotent shutdown coordinator. Owns the fixed D7 order, joins concurrent callers,
/// and publishes one retained terminal result.
#[derive(Clone)]
pub(crate) struct ShutdownCoordinator {
    inner: Arc<ShutdownInner>,
}

struct ShutdownInner {
    lifecycle: Lifecycle,
    run: Mutex<ShutdownRun>,
    complete: Condvar,
}

struct ShutdownRun {
    phase: ShutdownPhase,
    actions: Option<ShutdownActions>,
    barriers: Vec<ShutdownBarrier>,
    /// Of the step `ShutdownStep::ALL[barriers.len()]`; kept here so a resumed run can read it.
    progress: StepProgress,
    /// The last step entered, which is where a coordinator panic is attributed.
    current_step: ShutdownStep,
    /// Set for a hosted service.
    write_record: Option<Arc<WriteRecord>>,
    /// Taken from the record as the result is published.
    writes_at_shutdown: Option<WritesAtShutdown>,
    /// Set for a hosted service.
    durable: Option<Arc<DurableWork>>,
    /// Set for a hosted service. It keeps what its close could not give up.
    release: Option<Arc<Release>>,
    /// Read from it as the result is published.
    release_status: Option<ReleaseStatus>,
    /// Set for a hosted service.
    logs: Option<Arc<HostedLogs>>,
    /// Set for a hosted service. It closes what unfinished work left open.
    late_close: Option<Arc<LateCloser>>,
    /// Read from them as the result is published.
    log_outcomes: Option<LogOutcomes>,
    operation_at_shutdown: Option<OperationAtShutdown>,
    /// Steps that ended with their own durable work not done.
    missed: Vec<ShutdownStep>,
    /// Read from it as the result is published, like `steps_finished_late`.
    durable_work_settled: Option<bool>,
    steps_finished_late: Option<Vec<ShutdownStep>>,
    #[cfg(any(test, feature = "host-selectors"))]
    faults: Vec<FaultPoint>,
    /// Entered by the first fault to fire, before it panics.
    #[cfg(test)]
    fault_hold: Option<Arc<TestGate>>,
    /// Entered between the two writes of [`ShutdownCoordinator::publish`].
    #[cfg(test)]
    publish_hold: Option<Arc<TestGate>>,
}

#[derive(Clone)]
enum StepProgress {
    NotStarted,
    /// The core operation before the action is done; holds whether it succeeded.
    CoreDone(bool),
    /// The action may or may not have been invoked.
    Started,
    Returned(ShutdownStepOutcome),
}

/// Where a test can make the coordinator itself panic. Each armed point fires once.
#[cfg(any(test, feature = "host-selectors"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FaultPoint {
    Leadership,
    BeforeCore(ShutdownStep),
    AfterCore(ShutdownStep),
    ActionReturned(ShutdownStep),
    BeforeBarrier(ShutdownStep),
    AfterFinish(ShutdownStep),
    BarrierRecorded(ShutdownStep),
}

/// Publishes a failed result if the leader unwinds out of [`ShutdownCoordinator::shutdown`], so no
/// follower waits forever.
struct LeaderGuard<'a>(&'a ShutdownCoordinator);

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        let step = {
            let run = lock_run(&self.0.inner);
            if !matches!(run.phase, ShutdownPhase::Running) {
                return;
            }
            run.current_step
        };
        self.0.publish(self.0.terminal_result(Some(step)));
    }
}

enum ShutdownPhase {
    Ready,
    Running,
    Complete(ShutdownResult),
}

impl ShutdownCoordinator {
    /// Construct a coordinator over an already-built `lifecycle` (Phase 5 Slice 20.2-S3n4). The
    /// coordinator is no longer the only place that can create a `Lifecycle`: a caller — e.g.
    /// `service.rs`'s `default_shutdown_coordinator` — builds the lifecycle first via
    /// [`Lifecycle::new`], captures a clone of it in a D7 action (typically `FinishCommits`, to drain
    /// the very registry that lifecycle owns), and only then passes the original here. [`build`] moves
    /// `lifecycle` directly into `ShutdownInner`; it never allocates a second one, so
    /// [`ShutdownCoordinator::lifecycle`] and every clone the caller kept are, by construction, views
    /// of the identical shared object.
    ///
    /// [`build`]: ShutdownCoordinator::build
    pub(crate) fn new(lifecycle: Lifecycle, actions: ShutdownActions) -> Self {
        Self::build(lifecycle, actions)
    }

    fn build(lifecycle: Lifecycle, actions: ShutdownActions) -> Self {
        ShutdownCoordinator {
            inner: Arc::new(ShutdownInner {
                lifecycle,
                run: Mutex::new(ShutdownRun {
                    phase: ShutdownPhase::Ready,
                    actions: Some(actions),
                    barriers: Vec::with_capacity(ShutdownStep::ALL.len()),
                    progress: StepProgress::NotStarted,
                    current_step: ShutdownStep::StopListeners,
                    write_record: None,
                    writes_at_shutdown: None,
                    durable: None,
                    release: None,
                    release_status: None,
                    logs: None,
                    late_close: None,
                    log_outcomes: None,
                    operation_at_shutdown: None,
                    missed: Vec::new(),
                    durable_work_settled: None,
                    steps_finished_late: None,
                    #[cfg(any(test, feature = "host-selectors"))]
                    faults: Vec::new(),
                    #[cfg(test)]
                    fault_hold: None,
                    #[cfg(test)]
                    publish_hold: None,
                }),
                complete: Condvar::new(),
            }),
        }
    }

    /// Have the report carry what `record` holds when the result is published.
    pub(crate) fn report_writes_from(&self, record: Arc<WriteRecord>) {
        lock_run(&self.inner).write_record = Some(record);
    }

    /// Track the durable work of a hosted service.
    pub(crate) fn track_durable_work(&self, durable: Arc<DurableWork>) {
        lock_run(&self.inner).durable = Some(durable);
    }

    /// Report the release status of a hosted service.
    pub(crate) fn track_release(&self, release: Arc<Release>) {
        lock_run(&self.inner).release = Some(release);
    }

    /// Track the logs of a hosted service.
    pub(crate) fn track_logs(&self, logs: Arc<HostedLogs>) {
        lock_run(&self.inner).logs = Some(logs);
    }

    /// Give a hosted service its close for after unfinished work.
    pub(crate) fn track_late_close(&self, late_close: Arc<LateCloser>) {
        lock_run(&self.inner).late_close = Some(late_close);
    }

    /// Run the late close if the published result left durable work unfinished.
    pub(crate) fn close_after_settlement(&self) -> LateCloseStatus {
        let late_close = {
            let run = lock_run(&self.inner);
            // Set only as the result is published.
            if run.durable_work_settled != Some(false) {
                return LateCloseStatus::NotDue;
            }
            run.late_close.clone()
        };
        late_close.map_or(LateCloseStatus::NotDue, |late_close| late_close.run())
    }

    /// Whether shutdown has been started.
    pub(crate) fn has_begun(&self) -> bool {
        !matches!(lock_run(&self.inner).phase, ShutdownPhase::Ready)
    }

    /// The handle a hosted service's close did not give up, once.
    pub(crate) fn take_retained(&self) -> Option<RetainedDatabase> {
        let release = lock_run(&self.inner).release.clone();
        release.and_then(|release| release.take_retained())
    }

    /// Finish what a completed run left unfinished. False before the result is published, so this
    /// never starts or races a shutdown.
    pub(crate) fn finish_durable_work(&self) -> bool {
        let durable = {
            let run = lock_run(&self.inner);
            if !matches!(run.phase, ShutdownPhase::Complete(_)) {
                return false;
            }
            run.durable.clone()
        };
        durable.is_some_and(|durable| durable.finish())
    }

    /// A clone of the one state/admission object owned by this coordinator.
    pub(crate) fn lifecycle(&self) -> Lifecycle {
        self.inner.lifecycle.clone()
    }

    /// A snapshot of the completed barriers. While shutdown runs this may be a strict prefix of
    /// [`ShutdownStep::ALL`]; after terminal publication it holds exactly nine records. A test-only
    /// trace observer (no production caller).
    #[cfg(test)]
    pub(crate) fn barriers(&self) -> Vec<ShutdownBarrier> {
        lock_run(&self.inner).barriers.clone()
    }

    /// Project the public [`ShutdownReport`] for this coordinator's completed run (Phase 5 Slice
    /// 20.2-S4a1, S4a2). Reads the terminal `ShutdownResult` and the complete barrier vector directly
    /// under the existing run lock — never `shutdown()`/`barriers()` — so it neither re-runs D7 nor
    /// widens the test-only partial-trace observer to a normal-build caller. Panics if called before
    /// [`ShutdownPhase::Complete`]: its real production caller,
    /// `crate::runtime_bridge::shutdown` (Phase 5 Slice 20.2-S4d), only projects after its own
    /// `service.shutdown()` call has already returned.
    pub(crate) fn project_shutdown_report(&self) -> ShutdownReport {
        let run = lock_run(&self.inner);
        let result = match &run.phase {
            ShutdownPhase::Complete(result) => result,
            _ => panic!("project_shutdown_report called before shutdown() completed"),
        };
        // One exhaustive match derives both correlated fields together, so `Stopped` paired with
        // `Some(_)` or `Failed` paired with `None` is unrepresentable through this projection.
        let (status, failed_step) = match result {
            ShutdownResult::Stopped => (ShutdownStatus::Stopped, None),
            ShutdownResult::Failed(failure) => (ShutdownStatus::Failed, Some(failure.step)),
        };
        let barrier_steps = run.barriers.iter().map(|barrier| barrier.step).collect();
        let step_outcomes = ShutdownStep::ALL
            .into_iter()
            .enumerate()
            .map(|(index, step)| {
                let outcome = run
                    .barriers
                    .get(index)
                    .map_or(StepOutcome::NotRun, public_outcome);
                (step, outcome)
            })
            .collect();
        ShutdownReport {
            status,
            failed_step,
            barrier_steps,
            step_outcomes,
            writes_at_shutdown: run.writes_at_shutdown.clone(),
            durable_work_settled: run.durable_work_settled,
            steps_finished_late: run.steps_finished_late.clone(),
            release_status: run.release_status,
            log_outcomes: run.log_outcomes,
            operation_at_shutdown: run.operation_at_shutdown.map(Box::new),
        }
    }

    /// Stand `action` in for what `step` would run. Only before shutdown has begun.
    #[cfg(test)]
    pub(crate) fn replace_action_for_test(&self, step: ShutdownStep, action: ShutdownAction) {
        let mut run = lock_run(&self.inner);
        let actions = run.actions.as_mut().expect("shutdown has not begun");
        *actions.slot(step) = Some(action);
    }

    #[cfg(any(test, feature = "host-selectors"))]
    pub(crate) fn arm_fault_for_test(&self, point: FaultPoint) {
        lock_run(&self.inner).faults.push(point);
    }

    #[cfg(test)]
    fn hold_fault_for_test(&self, gate: Arc<TestGate>) {
        lock_run(&self.inner).fault_hold = Some(gate);
    }

    #[cfg(test)]
    fn hold_publication_for_test(&self, gate: Arc<TestGate>) {
        lock_run(&self.inner).publish_hold = Some(gate);
    }

    #[cfg(test)]
    fn unfired_faults(&self) -> Vec<FaultPoint> {
        lock_run(&self.inner).faults.clone()
    }

    #[cfg(any(test, feature = "host-selectors"))]
    fn fault_point(&self, point: FaultPoint) {
        {
            let mut run = lock_run(&self.inner);
            let Some(index) = run.faults.iter().position(|armed| *armed == point) else {
                return;
            };
            run.faults.remove(index);
            #[cfg(test)]
            if let Some(gate) = run.fault_hold.take() {
                drop(run);
                gate.enter();
            }
        }
        #[cfg(feature = "host-selectors")]
        let what = std::hint::black_box(crate::host::seam_texts::COORDINATOR_PANIC);
        #[cfg(not(feature = "host-selectors"))]
        let what = "injected coordinator panic";
        panic!("{what} at {point:?}");
    }

    /// Let `step` do its work and then report that it failed. Only before shutdown has begun.
    #[cfg(any(test, feature = "host-selectors"))]
    pub(crate) fn fail_step_for_test(&self, step: ShutdownStep) {
        let mut run = lock_run(&self.inner);
        let actions = run.actions.as_mut().expect("shutdown has not begun");
        let slot = actions.slot(step);
        let mut real = slot.take().expect("every step has its action");
        *slot = Some(Box::new(move || {
            real()?;
            #[cfg(feature = "host-selectors")]
            let what = std::hint::black_box(crate::host::seam_texts::STEP_FAILURE);
            #[cfg(not(feature = "host-selectors"))]
            let what = "injected";
            Err(ShutdownActionError::new(what))
        }));
    }

    /// Replace exactly one action slot of an already-built, otherwise-real coordinator (Phase 5
    /// Slice 20.2-S3x) — a test-only seam letting a fixture substitute ONE production D7 closure
    /// (e.g. the permanent 20.2 `JoinLog` no-op, or the resource-free `CancelWork` no-op) while every
    /// other slot, the lifecycle, and the coordinator identity stay the real ones a live
    /// `ExecutionService` owns. No production caller exists; this is strictly narrower than a fully
    /// custom `ShutdownActions` table.
    ///
    /// Panics unless `phase` is still [`ShutdownPhase::Ready`] — replacement after a caller has
    /// started or completed shutdown is a fixture bug, never a legitimate race to tolerate. The
    /// displaced action is dropped AFTER the run lock releases (mirrors [`ShutdownCoordinator::shutdown`]
    /// itself taking `actions` out from under the lock before invoking/dropping it, and
    /// [`Lifecycle::cancel_registered_work`]'s snapshot-then-release-then-act pattern), so no captured
    /// resource's destructor ever runs under the production run mutex.
    #[cfg(test)]
    pub(crate) fn replace_ready_action_for_test(
        &self,
        step: ShutdownStep,
        replacement: ShutdownAction,
    ) {
        let displaced = {
            let mut run = lock_run(&self.inner);
            assert!(
                matches!(run.phase, ShutdownPhase::Ready),
                "replace_ready_action_for_test called after a shutdown caller started or completed \
                 shutdown — install every fixture replacement before spawning any caller"
            );
            let actions = run
                .actions
                .as_mut()
                .expect("Ready phase always retains its ShutdownActions table");
            actions
                .slot(step)
                .replace(replacement)
                .expect("every ShutdownStep slot is populated before Ready is ever observable")
        };
        drop(displaced);
    }

    /// Run (or join) shutdown. The first caller becomes leader and drives the nine steps; every
    /// concurrent or repeated caller waits for or clones the same retained terminal result.
    pub(crate) fn shutdown(&self) -> ShutdownResult {
        let mut actions = {
            let mut run = lock_run(&self.inner);
            #[cfg(test)]
            let mut parked_emitted = false;
            loop {
                match &run.phase {
                    ShutdownPhase::Complete(result) => return result.clone(),
                    ShutdownPhase::Running => {
                        // Follower: join the in-progress operation. The park notification is emitted
                        // under `run` immediately before the condvar wait — the standard lost-wake-safe
                        // pattern requires the predicate and the park to share the guard. (This is the
                        // narrow, documented exception to "no test event under a production lock": the
                        // send is a bounded, non-reentrant, non-blocking `mpsc` push, exactly like the
                        // admission-gate exception, and it runs no user code.)
                        #[cfg(test)]
                        if !parked_emitted {
                            self.inner.lifecycle.emit_event(TestEvent::WaiterParked);
                            parked_emitted = true;
                        }
                        run = wait_run(&self.inner.complete, run);
                    }
                    ShutdownPhase::Ready => {
                        run.phase = ShutdownPhase::Running;
                        break run
                            .actions
                            .take()
                            .expect("Ready phase always holds the sole ShutdownActions");
                    }
                }
            }
        };

        // Leader: drive all nine steps outside the `run` lock, then publish and store the result.
        let guard = LeaderGuard(self);
        let first = catch_unwind(AssertUnwindSafe(|| {
            #[cfg(any(test, feature = "host-selectors"))]
            self.fault_point(FaultPoint::Leadership);
            self.run_shutdown(&mut actions, None)
        }));
        let result = match first {
            Ok(result) => result,
            Err(payload) => {
                dispose_payload(payload);
                let step = lock_run(&self.inner).current_step;
                self.run_shutdown(&mut actions, Some(step))
            }
        };
        self.publish(result.clone());
        drop(guard);
        result
    }

    /// Run every step not yet recorded, then classify the run. `fault` is the step at which an
    /// earlier call unwound.
    fn run_shutdown(
        &self,
        actions: &mut ShutdownActions,
        fault: Option<ShutdownStep>,
    ) -> ShutdownResult {
        loop {
            let (step, progress) = {
                let mut run = lock_run(&self.inner);
                let Some(&step) = ShutdownStep::ALL.get(run.barriers.len()) else {
                    break;
                };
                run.current_step = step;
                (step, run.progress.clone())
            };
            let outcome = match progress {
                StepProgress::NotStarted => {
                    #[cfg(any(test, feature = "host-selectors"))]
                    self.fault_point(FaultPoint::BeforeCore(step));
                    let core_ok = self.run_core(step);
                    lock_run(&self.inner).progress = StepProgress::CoreDone(core_ok);
                    #[cfg(any(test, feature = "host-selectors"))]
                    self.fault_point(FaultPoint::AfterCore(step));
                    self.invoke(step, core_ok, actions)
                }
                StepProgress::CoreDone(core_ok) => self.invoke(step, core_ok, actions),
                // The action may have run; running it again is not safe.
                StepProgress::Started => ShutdownStepOutcome::Panicked,
                StepProgress::Returned(outcome) => outcome,
            };
            #[cfg(any(test, feature = "host-selectors"))]
            self.fault_point(FaultPoint::BeforeBarrier(step));
            let outcome = self.finish_step(step, outcome);
            #[cfg(any(test, feature = "host-selectors"))]
            self.fault_point(FaultPoint::AfterFinish(step));
            self.record_barrier(step, outcome);
        }
        self.terminal_result(fault)
    }

    /// The core operation that precedes a step's action. It must stay safe to repeat.
    fn run_core(&self, step: ShutdownStep) -> bool {
        match step {
            // Core atomically publishes `Draining`, closing admission.
            ShutdownStep::CloseAdmission => self.publish_draining(),
            // Core snapshots and cancels every registered token outside the lock.
            ShutdownStep::CancelWork => {
                let durable = lock_run(&self.inner).durable.clone();
                let Some(durable) = durable else {
                    return self.inner.lifecycle.cancel_registered_work();
                };
                // A hosted service cancels nothing until the seal is confirmed and the write
                // record is on.
                let mut clean = false;
                isolate(|| clean = durable.seal()) && clean
            }
            _ => true,
        }
    }

    /// Invoke a step's action, never invoked before, and store its outcome.
    fn invoke(
        &self,
        step: ShutdownStep,
        core_ok: bool,
        actions: &mut ShutdownActions,
    ) -> ShutdownStepOutcome {
        lock_run(&self.inner).progress = StepProgress::Started;
        let action = run_action(actions.slot(step));
        let outcome = if core_ok {
            action
        } else {
            ShutdownStepOutcome::Panicked
        };
        #[cfg(any(test, feature = "host-selectors"))]
        self.fault_point(FaultPoint::ActionReturned(step));
        lock_run(&self.inner).progress = StepProgress::Returned(outcome.clone());
        outcome
    }

    /// The core operation that follows a step's action. It must stay safe to repeat.
    fn finish_step(&self, step: ShutdownStep, action: ShutdownStepOutcome) -> ShutdownStepOutcome {
        // Readers are drained first; only then does core publish `Stopping`.
        if step != ShutdownStep::DrainReaders {
            return action;
        }
        if self.publish_stopping() || action != ShutdownStepOutcome::Completed {
            action
        } else {
            ShutdownStepOutcome::Panicked
        }
    }

    /// The terminal result the recorded barriers and `fault` add up to.
    fn terminal_result(&self, fault: Option<ShutdownStep>) -> ShutdownResult {
        let first_failure = lock_run(&self.inner)
            .barriers
            .iter()
            .find(|barrier| barrier.outcome != ShutdownStepOutcome::Completed)
            .map(|barrier| ShutdownFailure {
                step: barrier.step,
                cause: failure_cause(barrier.outcome.clone()),
            });
        if let Some(failure) = first_failure {
            return ShutdownResult::Failed(failure);
        }
        if let Some(step) = fault {
            return ShutdownResult::Failed(ShutdownFailure {
                step,
                cause: ShutdownFailureCause::Panicked,
            });
        }

        let (is_stopping, registry_empty) = {
            let data = lock_state(&self.inner.lifecycle.inner);
            (data.state == LifecycleState::Stopping, data.work.is_empty())
        };
        if is_stopping && registry_empty {
            return ShutdownResult::Stopped;
        }
        let cause = if !is_stopping {
            ShutdownFailureCause::Invariant("shutdown completed without reaching Stopping")
        } else {
            ShutdownFailureCause::Invariant("work registry not empty at shutdown completion")
        };
        ShutdownResult::Failed(ShutdownFailure {
            step: ShutdownStep::ReleaseBackend,
            cause,
        })
    }

    /// Publish the terminal state and result, then wake followers. Both locks are held across both
    /// writes, so neither can be observed without the other; this is the one place they nest, always
    /// `run` before `state`.
    fn publish(&self, result: ShutdownResult) {
        let state = match result {
            ShutdownResult::Stopped => LifecycleState::Stopped,
            ShutdownResult::Failed(_) => LifecycleState::Failed,
        };
        // Read before the state lock is taken: the record's lock comes first.
        let record = lock_run(&self.inner).write_record.clone();
        let (writes, overflow) = match record.and_then(|record| record.snapshot()) {
            Some((writes, overflow)) => (Some(writes), overflow),
            None => (None, 0),
        };
        let (durable, mut late) = {
            let run = lock_run(&self.inner);
            (run.durable.clone(), run.missed.clone())
        };
        let settled = durable.as_ref().map(|durable| durable.settled());
        let operation = durable
            .as_ref()
            .and_then(|durable| durable.operation_at_shutdown());
        let release = lock_run(&self.inner).release.clone();
        let release_status = release.map(|release| release.status());
        let logs = lock_run(&self.inner).logs.clone();
        let log_outcomes = logs.and_then(|logs| logs.outcomes());
        let late = durable.map(|durable| {
            late.retain(|&step| durable.done(step) == Some(true));
            late
        });
        {
            let mut run = lock_run(&self.inner);
            let mut data = lock_state(&self.inner.lifecycle.inner);
            data.state = state;
            run.durable_work_settled = settled;
            run.steps_finished_late = late;
            run.release_status = release_status;
            run.log_outcomes = log_outcomes;
            run.writes_at_shutdown = writes;
            run.operation_at_shutdown = operation;
            #[cfg(test)]
            if let Some(gate) = run.publish_hold.take() {
                gate.enter();
            }
            run.phase = ShutdownPhase::Complete(result.clone());
        }
        self.inner.complete.notify_all();
        #[cfg(test)]
        {
            self.inner
                .lifecycle
                .emit_event(TestEvent::StatePublished(state));
            self.inner
                .lifecycle
                .emit_event(TestEvent::TerminalStored(result));
        }
        // Last: a subscriber may call back into shutdown, or panic.
        if overflow > 0 {
            let report = || {
                tracing::error!(
                    overflow,
                    "the record of writes awaited at shutdown was too small"
                )
            };
            if let Err(payload) = catch_unwind(AssertUnwindSafe(report)) {
                dispose_payload(payload);
            }
        }
    }

    /// Step 2 core operation: seal admission and publish `Draining`. Returns whether it completed
    /// without unwinding.
    fn publish_draining(&self) -> bool {
        let mut hook_completed = true;
        let published = isolate(|| {
            hook_completed = self.inner.lifecycle.seal_admission();
            #[cfg(test)]
            self.inner
                .lifecycle
                .emit_event(TestEvent::StatePublished(LifecycleState::Draining));
        });
        published && hook_completed
    }

    /// Step 6 core operation: publish `Draining → Stopping` after the reader-drain action.
    fn publish_stopping(&self) -> bool {
        isolate(|| {
            let lifecycle = &self.inner.lifecycle;
            {
                let mut data = lock_state(&lifecycle.inner);
                if data.state == LifecycleState::Draining {
                    data.state = LifecycleState::Stopping;
                }
            }
            #[cfg(test)]
            lifecycle.emit_event(TestEvent::StatePublished(LifecycleState::Stopping));
        })
    }

    fn record_barrier(&self, step: ShutdownStep, outcome: ShutdownStepOutcome) {
        let barrier = ShutdownBarrier { step, outcome };
        let durable = lock_run(&self.inner).durable.clone();
        let missed = durable.is_some_and(|durable| durable.done(step) == Some(false));
        {
            let mut run = lock_run(&self.inner);
            if missed {
                run.missed.push(step);
            }
            run.barriers.push(barrier.clone());
            run.progress = StepProgress::NotStarted;
        }
        #[cfg(test)]
        self.inner
            .lifecycle
            .emit_event(TestEvent::BarrierRecorded(barrier));
        #[cfg(any(test, feature = "host-selectors"))]
        self.fault_point(FaultPoint::BarrierRecorded(step));
    }

    /// Construct a coordinator around a fresh, standalone, hook-bearing `Lifecycle`. Phase 5 Slice
    /// 20.2-S3n4 preserves this exact `(actions, hook)` call shape for the focused S2 tests below and
    /// for [`ShutdownCoordinator::new_with_admission_test_hook`]; only its internal construction now
    /// goes through [`Lifecycle::new_with_test_hook`] rather than allocating `LifecycleInner` itself.
    #[cfg(test)]
    fn new_with_test_hook(actions: ShutdownActions, hook: TestHook) -> Self {
        let lifecycle = Lifecycle::new_with_test_hook(hook);
        Self::build(lifecycle, actions)
    }

    /// Construct a coordinator with the S2 admission-race test hook installed (Phase 5 Slice
    /// 20.2-S3h): the one narrow, purpose-named entry point `service::tests` uses to reuse the
    /// EXACT `registration_locked`/`closure_locked` gates and `TestEvent` stream
    /// `admission_fence_linearizes_registration_against_draining` already proves against
    /// `Lifecycle::register_work`/`ShutdownCoordinator::publish_draining` — this time wired into a
    /// REAL `ExecutionService` via `ExecutionService::start_with_test_hooks_and_shutdown_coordinator`.
    /// Wraps the caller's actions/event-sender/gates in the existing PRIVATE `TestHook` and delegates
    /// to [`ShutdownCoordinator::new_with_test_hook`]: no new hook shape, no second admission fence,
    /// no crate-visible `TestHook`.
    #[cfg(test)]
    pub(crate) fn new_with_admission_test_hook(
        actions: ShutdownActions,
        events: std::sync::mpsc::Sender<TestEvent>,
        registration_locked: Option<Arc<TestGate>>,
        closure_locked: Option<Arc<TestGate>>,
    ) -> Self {
        Self::new_with_test_hook(
            actions,
            TestHook {
                events: Arc::new(Mutex::new(events)),
                registration_locked,
                closure_locked,
            },
        )
    }
}

// ---------------------------------------------------------------------------
// Lock, panic, and outcome helpers
// ---------------------------------------------------------------------------

fn lock_state(inner: &LifecycleInner) -> MutexGuard<'_, LifecycleData> {
    inner.state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The freestanding counterpart of [`Lifecycle::emit_event`] (Phase 5 Slice 20.3-Q02), taking a raw
/// `&LifecycleInner` rather than `&Lifecycle`: [`WorkHandoff`]/[`SubmissionGuard`] hold only a
/// `Weak<LifecycleInner>` (mirroring [`WorkLease`]'s existing shape), never a full `Lifecycle` clone,
/// so they need this to reach the same test-event hook `Lifecycle::emit_event` uses.
#[cfg(test)]
fn emit_event(inner: &LifecycleInner, event: TestEvent) {
    if let Some(hook) = &inner.hook {
        let tx = hook.events.lock().unwrap_or_else(PoisonError::into_inner);
        let _ = tx.send(event);
    }
}

fn lock_run(inner: &ShutdownInner) -> MutexGuard<'_, ShutdownRun> {
    inner.run.lock().unwrap_or_else(PoisonError::into_inner)
}

fn wait_run<'a>(cv: &Condvar, guard: MutexGuard<'a, ShutdownRun>) -> MutexGuard<'a, ShutdownRun> {
    cv.wait(guard).unwrap_or_else(PoisonError::into_inner)
}

/// The `LifecycleData` counterpart of [`wait_run`] (Phase 5 Slice 20.2-S3n4), sharing the same poison
/// recovery convention.
fn wait_state<'a>(
    cv: &Condvar,
    guard: MutexGuard<'a, LifecycleData>,
) -> MutexGuard<'a, LifecycleData> {
    cv.wait(guard).unwrap_or_else(PoisonError::into_inner)
}

fn failure_cause(outcome: ShutdownStepOutcome) -> ShutdownFailureCause {
    match outcome {
        ShutdownStepOutcome::Completed => {
            unreachable!("failure_cause is only called for a non-Completed outcome")
        }
        ShutdownStepOutcome::Failed(error) => ShutdownFailureCause::Action(error),
        ShutdownStepOutcome::TimedOut => ShutdownFailureCause::TimedOut,
        ShutdownStepOutcome::Panicked => ShutdownFailureCause::Panicked,
        ShutdownStepOutcome::Invariant(reason) => ShutdownFailureCause::Invariant(reason),
    }
}

fn public_outcome(barrier: &ShutdownBarrier) -> StepOutcome {
    match barrier.outcome {
        ShutdownStepOutcome::Completed => StepOutcome::Completed,
        ShutdownStepOutcome::Failed(ref error) => StepOutcome::Failed(
            error
                .close
                .map_or_else(|| action_failure_cause(barrier.step), FailureCause::Close),
        ),
        ShutdownStepOutcome::TimedOut => StepOutcome::TimedOut,
        ShutdownStepOutcome::Panicked => StepOutcome::Failed(FailureCause::Panicked),
        ShutdownStepOutcome::Invariant(_) => StepOutcome::Failed(FailureCause::ActionFailed),
    }
}

/// What an action's error means at each step. The production scheduler and writer actions have only
/// the one way to fail. The log action also reports unfinished durable work, a defensive case that
/// is classed as a log failure too.
fn action_failure_cause(step: ShutdownStep) -> FailureCause {
    match step {
        ShutdownStep::StopScheduler => FailureCause::SchedulerWorkerPanicked,
        ShutdownStep::JoinWriter => FailureCause::WriterThreadPanicked,
        ShutdownStep::JoinLog => FailureCause::LogFailed,
        ShutdownStep::StopListeners
        | ShutdownStep::CloseAdmission
        | ShutdownStep::CancelWork
        | ShutdownStep::FinishCommits
        | ShutdownStep::DrainReaders
        | ShutdownStep::ReleaseBackend => FailureCause::ActionFailed,
    }
}

/// Dispose of a caught panic payload in a second, nested isolation boundary (mirrors
/// `grax_core::cancel::run_isolated`): an ordinary payload is freed here, and only a payload whose own
/// destructor *also* panics is finally leaked, so a double-panicking payload can never unwind out.
pub(crate) fn dispose_payload(payload: Box<dyn Any + Send>) {
    if let Err(doomed) = catch_unwind(AssertUnwindSafe(move || drop(payload))) {
        std::mem::forget(doomed);
    }
}

/// Run a core operation, containing any unwind. Returns `true` on clean completion, `false` if it
/// panicked (the payload is safely disposed).
pub(crate) fn isolate<F: FnOnce()>(f: F) -> bool {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(()) => true,
        Err(payload) => {
            dispose_payload(payload);
            false
        }
    }
}

/// Take, invoke, and drop one step's action, each in isolated panic boundaries. The step outcome is the
/// **first** non-successful component in chronological order (invocation before box destruction).
fn run_action(slot: &mut Option<ShutdownAction>) -> ShutdownStepOutcome {
    let mut boxed = match slot.take() {
        Some(action) => action,
        None => return ShutdownStepOutcome::Invariant("shutdown action missing"),
    };
    let invoke = catch_unwind(AssertUnwindSafe(&mut boxed));
    let drop_result = catch_unwind(AssertUnwindSafe(move || drop(boxed)));
    match invoke {
        Ok(Ok(())) => match drop_result {
            Ok(()) => ShutdownStepOutcome::Completed,
            Err(payload) => {
                dispose_payload(payload);
                ShutdownStepOutcome::Panicked
            }
        },
        Ok(Err(error)) => {
            // The action already failed; a later box-destruction panic cannot replace the first cause.
            if let Err(payload) = drop_result {
                dispose_payload(payload);
            }
            if error.timed_out {
                ShutdownStepOutcome::TimedOut
            } else {
                ShutdownStepOutcome::Failed(error)
            }
        }
        Err(payload) => {
            dispose_payload(payload);
            if let Err(second) = drop_result {
                dispose_payload(second);
            }
            ShutdownStepOutcome::Panicked
        }
    }
}

/// These primitives cross and are shared across threads; a regression that made any of them
/// non-`Send`/`Sync`/`'static` should fail to compile here rather than at the first use site.
const _: fn() = || {
    fn assert_send_sync_static<T: Send + Sync + 'static>() {}
    assert_send_sync_static::<Lifecycle>();
    assert_send_sync_static::<WorkRegistration>();
    assert_send_sync_static::<ShutdownCoordinator>();
    assert_send_sync_static::<WorkHandoff>();
    assert_send_sync_static::<SubmissionGuard>();
};

// ---------------------------------------------------------------------------
// Deterministic test-only boundary hooks; absent from production builds
// ---------------------------------------------------------------------------

#[cfg(test)]
#[derive(Clone)]
struct TestHook {
    // The one shared event sender, held behind `Arc<Mutex<_>>`. Cloning the hook clones the `Arc`,
    // not the sender: every clone, on whichever thread it runs, sends its events through this same
    // mutex-protected sender, so all events arrive on one stream in the order the sends take the
    // lock.
    events: Arc<Mutex<std::sync::mpsc::Sender<TestEvent>>>,
    registration_locked: Option<Arc<TestGate>>,
    closure_locked: Option<Arc<TestGate>>,
}

// Phase 5 Slice 20.2-S3h: `pub(crate)` so `service::tests` can distinguish
// `RegistrationLockAttempted` from `ClosureLockAttempted` on the shared event stream produced by
// `ShutdownCoordinator::new_with_admission_test_hook` below. `TestHook` itself, `publish_draining`,
// the lifecycle mutex/data, and all state mutation stay private — only this event vocabulary and
// `TestGate` (below) are exposed, and only under `#[cfg(test)]`.
#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum TestEvent {
    RegistrationLockAttempted,
    ClosureLockAttempted,
    ActionEntered(ShutdownStep),
    ActionCompleted(ShutdownStep),
    StatePublished(LifecycleState),
    WaiterParked,
    BarrierRecorded(ShutdownBarrier),
    TerminalStored(ShutdownResult),
    CancellationFired(WorkId),
    /// Emitted from [`Lifecycle::wait_for_class_drained`] (Phase 5 Slice 20.2-S3n4) immediately before
    /// each `Condvar::wait` — i.e. on the FIRST predicate check and again after every spurious/notified
    /// recheck that still finds the class nonempty — while STILL HOLDING the state lock, mirroring
    /// `WaiterParked`'s own "emit under the lock, immediately before parking" convention. A test that
    /// observes this event is guaranteed the waiter cannot leave `wait_for_class_drained` until AFTER
    /// the state mutex has next been acquired and released by some other operation (e.g. a
    /// `WorkLease::drop`), giving a race-free ordering anchor with no timeout/poll.
    ClassWaitParked(WorkClass),
    /// The reader drain of the default actions is about to wait with a deadline.
    ReaderDrainBounded(Duration),
    /// Emitted from [`WorkHandoff::begin_submission`] (Phase 5 Slice 20.3-Q02) under the lifecycle
    /// mutex, immediately after the winning `WorkId` is inserted into the active-handoff set.
    HandoffActivated(WorkId),
    /// Emitted from `publish_draining` (Phase 5 Slice 20.3-Q02) under the lifecycle mutex, immediately
    /// after the monotonic `handoffs_sealed` write.
    HandoffsSealed,
    /// Emitted from `publish_draining` (Phase 5 Slice 20.3-Q02) under the lifecycle mutex, immediately
    /// before each `Condvar::wait` on the active-handoff set, carrying the observed nonzero size — the
    /// same "emit under the lock, immediately before parking" convention as `ClassWaitParked`.
    HandoffSealWaitParked(usize),
    /// Emitted from [`WorkHandoff::begin_submission`] (Phase 5 Slice 20.3-Q02) under the lifecycle
    /// mutex when a pending handoff observes admission already sealed; the `WorkId` never becomes
    /// active.
    HandoffRejected(WorkId),
    /// Emitted from [`SubmissionGuard`]'s `Drop` (Phase 5 Slice 20.3-Q02) under the lifecycle mutex,
    /// immediately after the exact `WorkId` is removed from the active-handoff set and before the
    /// `handoff_changed` condvar notification.
    HandoffReleased(WorkId),
}

/// A constrained test-only gate: it can freeze one side at a linearization point while it holds a
/// production lock. It runs no callback/user code — arrival is a bounded bool/condvar update — so it is
/// the direct proof of the lock's behavior, never a way to smuggle arbitrary code under the lock.
///
/// Phase 5 Slice 20.2-S3h: the struct and its `new`/`enter`/`wait_until_arrived`/`open` are
/// `pub(crate)` so `service::tests` can reuse the EXACT gates `register_work`/`publish_draining`
/// already park on (via `ShutdownCoordinator::new_with_admission_test_hook`'s `registration_locked`/
/// `closure_locked`), and so a service test can ALSO park a step-2
/// `CloseAdmission` action after core `Draining` publication and before step 3, entirely outside the
/// lifecycle mutex. `open` is idempotent (repeat calls just re-set an already-`true` bool and
/// notify), so it doubles as a panic-safe cleanup primitive.
#[cfg(test)]
pub(crate) struct TestGate {
    state: Mutex<TestGateState>,
    cv: Condvar,
}

#[cfg(test)]
struct TestGateState {
    arrived: bool,
    open: bool,
}

#[cfg(test)]
impl TestGate {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(TestGate {
            state: Mutex::new(TestGateState {
                arrived: false,
                open: false,
            }),
            cv: Condvar::new(),
        })
    }

    /// Mark arrival, wake anyone waiting on arrival, then block until opened. A gate opened before a
    /// side arrives proceeds immediately (matches the repository's latch conventions).
    pub(crate) fn enter(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.arrived = true;
        self.cv.notify_all();
        while !state.open {
            state = self.cv.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
    }

    pub(crate) fn wait_until_arrived(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        while !state.arrived {
            state = self.cv.wait(state).unwrap_or_else(PoisonError::into_inner);
        }
    }

    pub(crate) fn open(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.open = true;
        self.cv.notify_all();
    }
}

#[cfg(test)]
mod phase5_tests {
    use super::*;
    use crate::writer::WriterHook;
    use crate::{ExecutionService, ServerConfig};
    use grax::log::{BoundedLogController, LogConfig};
    use grax::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::thread;
    use std::time::Duration;

    /// Deadlock failsafe only — never an ordering oracle. Arrival events, gates, and joined results
    /// order the tests; this bound merely turns a genuine deadlock into a readable failure.
    const FAILSAFE: Duration = Duration::from_secs(10);

    type SharedTx = Arc<Mutex<Sender<TestEvent>>>;

    /// A user-controllable gate a test action can block on (distinct from the internal `TestGate`,
    /// which parks under a production lock).
    #[derive(Clone)]
    struct ActionGate {
        inner: Arc<(Mutex<bool>, Condvar)>,
    }

    impl ActionGate {
        fn new() -> Self {
            ActionGate {
                inner: Arc::new((Mutex::new(false), Condvar::new())),
            }
        }
        fn wait(&self) {
            let (lock, cv) = &*self.inner;
            let mut open = lock.lock().unwrap_or_else(PoisonError::into_inner);
            while !*open {
                open = cv.wait(open).unwrap_or_else(PoisonError::into_inner);
            }
        }
        fn open(&self) {
            let (lock, cv) = &*self.inner;
            *lock.lock().unwrap_or_else(PoisonError::into_inner) = true;
            cv.notify_all();
        }
    }

    fn channel() -> (SharedTx, Receiver<TestEvent>) {
        let (tx, rx) = mpsc::channel();
        (Arc::new(Mutex::new(tx)), rx)
    }

    fn send(tx: &SharedTx, event: TestEvent) {
        let guard = tx.lock().unwrap_or_else(PoisonError::into_inner);
        let _ = guard.send(event);
    }

    /// A trivial recording action for one step.
    fn recording_action(step: ShutdownStep, tx: SharedTx) -> ShutdownAction {
        Box::new(move || {
            send(&tx, TestEvent::ActionEntered(step));
            send(&tx, TestEvent::ActionCompleted(step));
            Ok(())
        })
    }

    #[test]
    fn registered_work_is_cancelled_newest_first() {
        let lifecycle = Lifecycle::new();
        let cancelled = Arc::new(Mutex::new(Vec::new()));
        let work: Vec<_> = (0..3)
            .map(|registered| {
                let token = CancellationToken::new();
                let seen = Arc::clone(&cancelled);
                let subscription = token.register(move || seen.lock().unwrap().push(registered));
                let registration = lifecycle
                    .register_work(WorkKind::PlainWrite, token)
                    .expect("admitted");
                (registration, subscription)
            })
            .collect();

        assert!(lifecycle.cancel_registered_work());

        assert_eq!(*cancelled.lock().unwrap(), [2, 1, 0]);
        drop(work);
    }

    #[test]
    fn the_seal_hook_runs_before_handoffs_are_waited_for_and_before_draining() {
        let (tx, rx) = mpsc::channel();
        let lifecycle = Lifecycle::new_with_test_event_sender(tx);
        let ran = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&ran);
        lifecycle.on_first_seal(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        let (_registration, handoff) = lifecycle
            .register_work_with_handoff(WorkKind::PlainWrite, CancellationToken::new())
            .expect("registered");
        let submission = handoff.begin_submission().expect("not yet sealed");

        let sealing = lifecycle.clone();
        let sealed = thread::spawn(move || sealing.seal_admission());
        while rx.recv_timeout(FAILSAFE).expect("the seal waits")
            != TestEvent::HandoffSealWaitParked(1)
        {}
        assert_eq!(ran.load(Ordering::SeqCst), 1);
        assert_eq!(lifecycle.state(), LifecycleState::Running);

        drop(submission);
        assert!(sealed.join().expect("sealed"));
        assert_eq!(lifecycle.state(), LifecycleState::Draining);
        assert!(lifecycle.seal_admission());
        assert_eq!(ran.load(Ordering::SeqCst), 1, "only the first seal");
    }

    #[test]
    fn a_panicking_seal_hook_fails_the_step_and_draining_is_still_published() {
        // Called directly, with nothing around it to contain the panic.
        let direct = Lifecycle::new();
        direct.on_first_seal(|| panic!("injected seal panic"));
        assert!(!direct.seal_admission());
        assert_eq!(direct.state(), LifecycleState::Draining);
        assert!(direct.seal_admission(), "the hook is not run again");

        let lifecycle = Lifecycle::new();
        lifecycle.on_first_seal(|| panic!("injected seal panic"));
        let (tx, _rx) = channel();
        let coordinator =
            ShutdownCoordinator::new(lifecycle.clone(), into_actions(recording_actions(&tx)));

        let report = coordinator.shutdown();

        assert!(matches!(report, ShutdownResult::Failed(_)), "{report:?}");
        let projected = coordinator.project_shutdown_report();
        assert_eq!(projected.failed_step(), Some(ShutdownStep::CloseAdmission));
        assert!(lifecycle.admission_sealed());
        assert!(lifecycle.seal_admission(), "the hook is not run again");
    }

    /// All nine recording actions in D7 order.
    fn recording_actions(tx: &SharedTx) -> [ShutdownAction; 9] {
        ShutdownStep::ALL.map(|step| recording_action(step, tx.clone()))
    }

    fn into_actions(actions: [ShutdownAction; 9]) -> ShutdownActions {
        let [a1, a2, a3, a4, a5, a6, a7, a8, a9] = actions;
        ShutdownActions::new(a1, a2, a3, a4, a5, a6, a7, a8, a9)
    }

    fn hook(tx: &SharedTx, reg: Option<Arc<TestGate>>, close: Option<Arc<TestGate>>) -> TestHook {
        TestHook {
            events: tx.clone(),
            registration_locked: reg,
            closure_locked: close,
        }
    }

    /// Collect events until `pred` matches one, returning the whole prefix (inclusive). Panics on
    /// timeout so a deadlock surfaces as a readable failure rather than a hang.
    fn drain_until(rx: &Receiver<TestEvent>, pred: impl Fn(&TestEvent) -> bool) -> Vec<TestEvent> {
        let mut seen = Vec::new();
        loop {
            let event = rx
                .recv_timeout(FAILSAFE)
                .expect("expected event before failsafe timeout");
            let matched = pred(&event);
            seen.push(event);
            if matched {
                return seen;
            }
        }
    }

    fn drain_all(rx: &Receiver<TestEvent>) -> Vec<TestEvent> {
        // By the time a test calls this, `shutdown()` has returned, so every synchronous emit is
        // already queued: a non-blocking drain suffices (no failsafe wait needed).
        let mut seen = Vec::new();
        while let Ok(event) = rx.try_recv() {
            seen.push(event);
        }
        seen
    }

    fn position(events: &[TestEvent], target: &TestEvent) -> usize {
        events
            .iter()
            .position(|event| event == target)
            .unwrap_or_else(|| panic!("event {target:?} not observed in {events:?}"))
    }

    fn assert_before(events: &[TestEvent], earlier: &TestEvent, later: &TestEvent) {
        assert!(
            position(events, earlier) < position(events, later),
            "expected {earlier:?} before {later:?} in {events:?}"
        );
    }

    fn registry_len(coord: &ShutdownCoordinator) -> usize {
        lock_state(&coord.inner.lifecycle.inner).work.len()
    }

    // 8.1 -----------------------------------------------------------------

    #[test]
    fn clean_shutdown_publishes_monotonic_states_only_after_owned_barriers() {
        let (tx, rx) = channel();
        let gate3 = ActionGate::new();
        let gate7 = ActionGate::new();

        let mut actions = recording_actions(&tx);
        {
            let tx3 = tx.clone();
            let g3 = gate3.clone();
            actions[2] = Box::new(move || {
                send(&tx3, TestEvent::ActionEntered(ShutdownStep::CancelWork));
                g3.wait();
                send(&tx3, TestEvent::ActionCompleted(ShutdownStep::CancelWork));
                Ok(())
            });
            let tx7 = tx.clone();
            let g7 = gate7.clone();
            actions[6] = Box::new(move || {
                send(&tx7, TestEvent::ActionEntered(ShutdownStep::JoinWriter));
                g7.wait();
                send(&tx7, TestEvent::ActionCompleted(ShutdownStep::JoinWriter));
                Ok(())
            });
        }
        let coord =
            ShutdownCoordinator::new_with_test_hook(into_actions(actions), hook(&tx, None, None));
        let lifecycle = coord.lifecycle();
        let other = lifecycle.clone();
        assert_eq!(lifecycle.state(), LifecycleState::Running);
        assert_eq!(other.state(), LifecycleState::Running);

        let runner = coord.clone();
        let handle = thread::spawn(move || runner.shutdown());

        // After step 2, every clone sees Draining and admission is closed; nothing terminal yet.
        drain_until(&rx, |event| {
            *event == TestEvent::StatePublished(LifecycleState::Draining)
        });
        assert_eq!(lifecycle.state(), LifecycleState::Draining);
        assert_eq!(other.state(), LifecycleState::Draining);
        assert!(matches!(
            lifecycle.register_work(WorkKind::StreamingRead, CancellationToken::new()),
            Err(AdmissionError::NotRunning(LifecycleState::Draining))
        ));

        // Release step 3; after step 6 the state is Stopping (still not terminal).
        gate3.open();
        drain_until(&rx, |event| {
            *event == TestEvent::StatePublished(LifecycleState::Stopping)
        });
        assert_eq!(lifecycle.state(), LifecycleState::Stopping);

        gate7.open();
        assert_eq!(handle.join().unwrap(), ShutdownResult::Stopped);

        let events = drain_all(&rx);
        assert_before(
            &events,
            &TestEvent::BarrierRecorded(ShutdownBarrier {
                step: ShutdownStep::ReleaseBackend,
                outcome: ShutdownStepOutcome::Completed,
            }),
            &TestEvent::StatePublished(LifecycleState::Stopped),
        );

        // Terminal state is stable.
        assert_eq!(lifecycle.state(), LifecycleState::Stopped);
        assert_eq!(other.state(), LifecycleState::Stopped);
    }

    // 8.2 -----------------------------------------------------------------

    #[test]
    fn admission_fence_linearizes_registration_against_draining() {
        // Registration wins: register_work holds the state lock at its gate while step 2 contends.
        {
            let (tx, rx) = channel();
            let reg_gate = TestGate::new();
            let coord = ShutdownCoordinator::new_with_test_hook(
                into_actions(recording_actions(&tx)),
                hook(&tx, Some(reg_gate.clone()), None),
            );
            let lifecycle = coord.lifecycle();
            let token = CancellationToken::new();
            let observed = token.clone();

            let (reg_tx, reg_rx) = mpsc::channel::<WorkRegistration>();
            let register_lc = lifecycle.clone();
            let register = thread::spawn(move || {
                let registration = register_lc
                    .register_work(WorkKind::StreamingRead, token)
                    .expect("registration wins admission");
                reg_tx.send(registration).unwrap();
            });

            // register_work is parked holding the state lock.
            reg_gate.wait_until_arrived();
            let runner = coord.clone();
            let shutdown = thread::spawn(move || runner.shutdown());

            // Step 2 has attempted the contended state lock and is blocked behind registration.
            drain_until(&rx, |event| *event == TestEvent::ClosureLockAttempted);
            reg_gate.open();

            let registration = reg_rx
                .recv_timeout(FAILSAFE)
                .expect("registration returned");
            register.join().unwrap();
            let _result = shutdown.join().unwrap();

            // The winning token was registered before Draining and is cancelled by step 3.
            assert!(observed.is_cancelled());
            assert_eq!(registration.class(), WorkClass::Reader);
            drop(registration);
        }

        // Closure wins: step 2 holds the state lock at its gate while register_work contends.
        {
            let (tx, rx) = channel();
            let close_gate = TestGate::new();
            // Hold the coordinator at step 3 (after Draining, before Stopping) so the contending
            // rejection deterministically observes Draining rather than racing ahead to a later state.
            let gate3 = ActionGate::new();
            let mut actions = recording_actions(&tx);
            {
                let tx3 = tx.clone();
                let g3 = gate3.clone();
                actions[2] = Box::new(move || {
                    send(&tx3, TestEvent::ActionEntered(ShutdownStep::CancelWork));
                    g3.wait();
                    send(&tx3, TestEvent::ActionCompleted(ShutdownStep::CancelWork));
                    Ok(())
                });
            }
            let coord = ShutdownCoordinator::new_with_test_hook(
                into_actions(actions),
                hook(&tx, None, Some(close_gate.clone())),
            );
            let lifecycle = coord.lifecycle();
            let token = CancellationToken::new();
            let rejected = token.clone();

            let runner = coord.clone();
            let shutdown = thread::spawn(move || runner.shutdown());

            // Step 2 is parked holding the state lock (after StopListeners).
            close_gate.wait_until_arrived();

            let register_lc = lifecycle.clone();
            let (res_tx, res_rx) = mpsc::channel();
            let register = thread::spawn(move || {
                let result = register_lc.register_work(WorkKind::StreamingRead, token);
                res_tx.send(result).unwrap();
            });

            // register_work has attempted the contended state lock and is blocked behind closure.
            drain_until(&rx, |event| *event == TestEvent::RegistrationLockAttempted);
            close_gate.open();

            let result = res_rx.recv_timeout(FAILSAFE).expect("register returned");
            register.join().unwrap();

            assert!(matches!(
                result,
                Err(AdmissionError::NotRunning(LifecycleState::Draining))
            ));
            // The rejected token acquired nothing and is never cancelled.
            assert!(!rejected.is_cancelled());

            gate3.open();
            let _outcome = shutdown.join().unwrap();
        }
    }

    // Phase 5 Slice 20.3-Q02 -------------------------------------------------

    /// Using the real
    /// `register_work_with_handoff`, `begin_submission`, and `publish_draining` operations on
    /// concurrent threads, a pending handoff (A) that activates before sealing prevents `Draining`
    /// publication until its `SubmissionGuard` drops (including through a caught caller unwind), while
    /// a second pending handoff (B) and a fresh registration attempted after sealing are both rejected
    /// without ever becoming active/admitted. `Draining` then publishes and is observable before
    /// `Stopping` is ever reached; a subsequent registration returns `NotRunning(Draining)`.
    #[test]
    fn handoff_fence_linearizes_submission_against_draining() {
        let (tx, rx) = channel();
        // Hold the coordinator at slot 3 (CancelWork) so the post-Draining/pre-Stopping checks below
        // are deterministic — a positive gate, not a race against the remaining trivial recording
        // actions.
        let gate3 = ActionGate::new();
        let mut actions = recording_actions(&tx);
        {
            let tx3 = tx.clone();
            let g3 = gate3.clone();
            actions[2] = Box::new(move || {
                send(&tx3, TestEvent::ActionEntered(ShutdownStep::CancelWork));
                g3.wait();
                send(&tx3, TestEvent::ActionCompleted(ShutdownStep::CancelWork));
                Ok(())
            });
        }
        let coord =
            ShutdownCoordinator::new_with_test_hook(into_actions(actions), hook(&tx, None, None));
        let lifecycle = coord.lifecycle();

        // 1. A registers and immediately wins its submission bracket, entirely before any seal exists.
        let (registration_a, handoff_a) = lifecycle
            .register_work_with_handoff(WorkKind::StreamingRead, CancellationToken::new())
            .expect("A registers while Running");
        let id_a = registration_a.id();
        let guard_a = handoff_a
            .begin_submission()
            .expect("A wins the submission bracket before any seal exists");

        // B registers too, so its pending handoff already exists before closure ever seals.
        let (registration_b, handoff_b) = lifecycle
            .register_work_with_handoff(WorkKind::StreamingRead, CancellationToken::new())
            .expect("B registers while Running, before any seal");
        let id_b = registration_b.id();

        // 2. Run the real publish_draining (inside coord.shutdown()) on a second thread.
        let runner = coord.clone();
        let shutdown = thread::spawn(move || runner.shutdown());

        // Closure must seal, then park behind A's still-active guard -- positive ordering events, not
        // a timed assertion that state did not change.
        drain_until(&rx, |event| *event == TestEvent::HandoffsSealed);
        drain_until(&rx, |event| *event == TestEvent::HandoffSealWaitParked(1));

        // 3. While closure is parked: B's pending handoff and a fresh plain registration are both
        //    rejected immediately, without ever becoming active or admitted.
        assert!(matches!(
            handoff_b.begin_submission(),
            Err(HandoffError::Sealed)
        ));
        assert!(matches!(
            lifecycle.register_work(WorkKind::StreamingRead, CancellationToken::new()),
            Err(AdmissionError::Sealed)
        ));
        let events = drain_until(&rx, |event| *event == TestEvent::HandoffRejected(id_b));
        assert!(
            !events.contains(&TestEvent::HandoffActivated(id_b)),
            "B must never become active once sealed"
        );

        // 4. Release A via a deliberate panic while its guard is still on the stack: proves RAII
        //    cleanup (the active identity is removed and closure is woken) under unwind, not just a
        //    normal return. The local marker demonstrates the bracket surrounds real caller work while
        //    no lifecycle mutex is held.
        let submission_entered = std::cell::Cell::new(false);
        let unwind = catch_unwind(AssertUnwindSafe(|| {
            let _guard = guard_a;
            submission_entered.set(true);
            panic!("Q02 test: deliberate panic while SubmissionGuard is live");
        }));
        assert!(
            unwind.is_err(),
            "the deliberate panic must be caught here, not propagate"
        );
        assert!(submission_entered.get());

        // 5. `HandoffReleased(A)` (from the guard's Drop, mid-unwind) must precede `StatePublished
        //    (Draining)` (from publish_draining's wait waking, rechecking the now-empty predicate, and
        //    writing state) -- proven by position within one combined event window, not by timing.
        let events = drain_until(&rx, |event| {
            *event == TestEvent::StatePublished(LifecycleState::Draining)
        });
        assert_before(
            &events,
            &TestEvent::HandoffReleased(id_a),
            &TestEvent::StatePublished(LifecycleState::Draining),
        );
        assert_eq!(lifecycle.state(), LifecycleState::Draining);

        // A post-publication registration is rejected with the real current state -- held here at
        // slot 3, deterministically before Stopping can ever be reached.
        assert!(matches!(
            lifecycle.register_work(WorkKind::StreamingRead, CancellationToken::new()),
            Err(AdmissionError::NotRunning(LifecycleState::Draining))
        ));

        // Both registration owners must fully drop before the registry can report empty at
        // shutdown's terminal check.
        drop(registration_a);
        drop(registration_b);

        gate3.open();
        let result = shutdown.join().unwrap();
        assert_eq!(result, ShutdownResult::Stopped);
        assert_eq!(lifecycle.state(), LifecycleState::Stopped);
    }

    // 8.3 -----------------------------------------------------------------

    #[test]
    fn work_registration_cancels_exact_winners_and_releases_on_final_drop() {
        let (tx, rx) = channel();

        // The final registration shares are dropped from inside the cancel step's action — i.e. after
        // step 3 has already snapshotted the tokens — so a clean Stopped is still reachable.
        type Held = Arc<Mutex<Option<(WorkRegistration, WorkRegistration)>>>;
        let held: Held = Arc::new(Mutex::new(None));
        let mut actions = recording_actions(&tx);
        {
            let tx3 = tx.clone();
            let held3 = held.clone();
            actions[2] = Box::new(move || {
                send(&tx3, TestEvent::ActionEntered(ShutdownStep::CancelWork));
                *held3.lock().unwrap_or_else(PoisonError::into_inner) = None;
                send(&tx3, TestEvent::ActionCompleted(ShutdownStep::CancelWork));
                Ok(())
            });
        }
        let coord =
            ShutdownCoordinator::new_with_test_hook(into_actions(actions), hook(&tx, None, None));
        let lifecycle = coord.lifecycle();

        let reader_token = CancellationToken::new();
        let writer_token = CancellationToken::new();
        let reader = lifecycle
            .register_work(WorkKind::StreamingRead, reader_token.clone())
            .expect("reader admitted");
        let writer = lifecycle
            .register_work(WorkKind::PlainWrite, writer_token.clone())
            .expect("writer admitted");
        let reader_id = reader.id();
        let writer_id = writer.id();
        assert_ne!(reader_id, writer_id);

        // A never-registered token must never be cancelled by shutdown.
        let stranger = CancellationToken::new();

        // Cancellation observers fire on cancel; retain the subscriptions so they stay registered.
        let mut subscriptions = Vec::new();
        for (id, token) in [(reader_id, &reader_token), (writer_id, &writer_token)] {
            let tx = tx.clone();
            subscriptions.push(token.register(move || send(&tx, TestEvent::CancellationFired(id))));
        }

        // Split the reader ownership; dropping the original keeps the entry alive via the clone.
        let reader_clone = reader.clone();
        drop(reader);
        assert_eq!(registry_len(&coord), 2);

        // Hand the surviving shares to the cancel action, which releases them at the drain boundary.
        *held.lock().unwrap_or_else(PoisonError::into_inner) = Some((reader_clone, writer));

        let result = coord.shutdown();

        assert_eq!(result, ShutdownResult::Stopped);
        assert!(reader_token.is_cancelled());
        assert!(writer_token.is_cancelled());
        assert!(!stranger.is_cancelled());
        assert_eq!(registry_len(&coord), 0);

        // Each winning token fired exactly once; the stranger never fired.
        let events = drain_all(&rx);
        let fired: Vec<_> = events
            .iter()
            .filter(|event| matches!(event, TestEvent::CancellationFired(_)))
            .collect();
        assert_eq!(fired.len(), 2);
        assert!(fired.contains(&&TestEvent::CancellationFired(reader_id)));
        assert!(fired.contains(&&TestEvent::CancellationFired(writer_id)));

        // Repeated shutdown does not re-fire cancellation callbacks.
        let repeat = coord.shutdown();
        assert_eq!(repeat, ShutdownResult::Stopped);
        assert!(drain_all(&rx)
            .iter()
            .all(|event| !matches!(event, TestEvent::CancellationFired(_))));
        drop(subscriptions);
    }

    // 8.4 -----------------------------------------------------------------

    #[test]
    fn work_id_exhaustion_is_typed_and_never_wraps() {
        let (tx, _rx) = channel();
        let coord = ShutdownCoordinator::new_with_test_hook(
            into_actions(recording_actions(&tx)),
            hook(&tx, None, None),
        );
        let lifecycle = coord.lifecycle();

        {
            let mut data = lock_state(&coord.inner.lifecycle.inner);
            data.next_work_id = Some(u64::MAX);
        }

        let last = lifecycle
            .register_work(WorkKind::StreamingRead, CancellationToken::new())
            .expect("u64::MAX is a valid final id");
        assert_eq!(last.id(), WorkId(u64::MAX));
        {
            let data = lock_state(&coord.inner.lifecycle.inner);
            assert_eq!(data.next_work_id, None);
        }

        let rejected_token = CancellationToken::new();
        let rejected = lifecycle.register_work(WorkKind::PlainWrite, rejected_token.clone());
        assert!(matches!(rejected, Err(AdmissionError::WorkIdExhausted)));
        assert!(!rejected_token.is_cancelled());
        assert_eq!(registry_len(&coord), 1);

        // Dropping work does not recycle ids.
        drop(last);
        assert_eq!(registry_len(&coord), 0);
        let data = lock_state(&coord.inner.lifecycle.inner);
        assert_eq!(data.next_work_id, None);
    }

    // 8.5 -----------------------------------------------------------------

    #[test]
    fn ordered_shutdown_records_all_nine_steps_after_completion() {
        let (tx, rx) = channel();

        // The cancel action releases the one registration (so the registry is empty at terminal) and
        // probes state()/barriers() — which would deadlock if a production lock were held while an
        // action runs. Both the registration and a coordinator clone are handed to it after construction.
        let held: Arc<Mutex<Option<WorkRegistration>>> = Arc::new(Mutex::new(None));
        let probe: Arc<Mutex<Option<ShutdownCoordinator>>> = Arc::new(Mutex::new(None));
        let mut actions = recording_actions(&tx);
        {
            let tx3 = tx.clone();
            let held3 = held.clone();
            let probe3 = probe.clone();
            actions[2] = Box::new(move || {
                send(&tx3, TestEvent::ActionEntered(ShutdownStep::CancelWork));
                if let Some(coord) = &*probe3.lock().unwrap_or_else(PoisonError::into_inner) {
                    // No production lock is held while an action runs; these would deadlock otherwise.
                    let _ = coord.lifecycle().state();
                    let _ = coord.barriers();
                }
                *held3.lock().unwrap_or_else(PoisonError::into_inner) = None;
                send(&tx3, TestEvent::ActionCompleted(ShutdownStep::CancelWork));
                Ok(())
            });
        }
        let coord =
            ShutdownCoordinator::new_with_test_hook(into_actions(actions), hook(&tx, None, None));
        *probe.lock().unwrap_or_else(PoisonError::into_inner) = Some(coord.clone());
        let lifecycle = coord.lifecycle();

        // One registered token whose callback records CancellationFired; the registration is handed to
        // the cancel action to be released there.
        let token = CancellationToken::new();
        let registration = lifecycle
            .register_work(WorkKind::StreamingRead, token.clone())
            .expect("admitted");
        let id = registration.id();
        let tx_cb = tx.clone();
        let _sub = token.register(move || send(&tx_cb, TestEvent::CancellationFired(id)));
        *held.lock().unwrap_or_else(PoisonError::into_inner) = Some(registration);

        let result = coord.shutdown();
        assert_eq!(result, ShutdownResult::Stopped);
        assert_eq!(registry_len(&coord), 0);

        // The public clean projection (Phase 5 Slice 20.2-S4a1) agrees with the internal result and
        // trace, beside the existing `ShutdownResult`/`barriers()` assertions below.
        let report = coord.project_shutdown_report();
        assert_eq!(report.status(), ShutdownStatus::Stopped);
        assert_eq!(report.failed_step(), None);
        assert_eq!(report.barrier_steps(), ShutdownStep::ALL.as_slice());
        assert_eq!(report.step_outcomes(), all_completed());

        let events = drain_all(&rx);

        // Every step completed, in order, with each barrier after its action completion.
        for step in ShutdownStep::ALL {
            let barrier = TestEvent::BarrierRecorded(ShutdownBarrier {
                step,
                outcome: ShutdownStepOutcome::Completed,
            });
            assert!(
                events.contains(&barrier),
                "missing completed barrier for {step:?}"
            );
            assert_before(&events, &TestEvent::ActionCompleted(step), &barrier);
        }
        // The nine barriers appear exactly in D7 order.
        let barriers = coord.barriers();
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());
        assert!(barriers
            .iter()
            .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));

        // Cancellation fired before the CancelWork barrier.
        assert_before(
            &events,
            &TestEvent::CancellationFired(id),
            &TestEvent::ActionCompleted(ShutdownStep::CancelWork),
        );
        assert_before(
            &events,
            &TestEvent::ActionCompleted(ShutdownStep::CancelWork),
            &TestEvent::BarrierRecorded(ShutdownBarrier {
                step: ShutdownStep::CancelWork,
                outcome: ShutdownStepOutcome::Completed,
            }),
        );

        // State publications are correctly ordered around their steps.
        assert_before(
            &events,
            &TestEvent::StatePublished(LifecycleState::Draining),
            &TestEvent::BarrierRecorded(ShutdownBarrier {
                step: ShutdownStep::CloseAdmission,
                outcome: ShutdownStepOutcome::Completed,
            }),
        );
        assert_before(
            &events,
            &TestEvent::ActionCompleted(ShutdownStep::DrainReaders),
            &TestEvent::StatePublished(LifecycleState::Stopping),
        );
        assert_before(
            &events,
            &TestEvent::StatePublished(LifecycleState::Stopping),
            &TestEvent::BarrierRecorded(ShutdownBarrier {
                step: ShutdownStep::DrainReaders,
                outcome: ShutdownStepOutcome::Completed,
            }),
        );
        assert_before(
            &events,
            &TestEvent::BarrierRecorded(ShutdownBarrier {
                step: ShutdownStep::ReleaseBackend,
                outcome: ShutdownStepOutcome::Completed,
            }),
            &TestEvent::StatePublished(LifecycleState::Stopped),
        );
    }

    // 8.6 -----------------------------------------------------------------

    #[test]
    fn concurrent_shutdown_callers_join_one_run_and_share_result() {
        let (tx, rx) = channel();
        let gate1 = ActionGate::new();
        let counter = Arc::new(Mutex::new(0usize));

        let mut actions = recording_actions(&tx);
        {
            let tx1 = tx.clone();
            let g1 = gate1.clone();
            let counter1 = counter.clone();
            actions[0] = Box::new(move || {
                *counter1.lock().unwrap_or_else(PoisonError::into_inner) += 1;
                send(&tx1, TestEvent::ActionEntered(ShutdownStep::StopListeners));
                g1.wait();
                send(
                    &tx1,
                    TestEvent::ActionCompleted(ShutdownStep::StopListeners),
                );
                Ok(())
            });
        }
        let coord =
            ShutdownCoordinator::new_with_test_hook(into_actions(actions), hook(&tx, None, None));

        let leader = {
            let runner = coord.clone();
            thread::spawn(move || runner.shutdown())
        };

        const FOLLOWERS: usize = 4;
        let mut followers = Vec::new();
        for _ in 0..FOLLOWERS {
            let runner = coord.clone();
            followers.push(thread::spawn(move || runner.shutdown()));
        }

        // Wait for every follower to park before releasing the leader's first action.
        let mut parked = 0;
        while parked < FOLLOWERS {
            let event = rx
                .recv_timeout(FAILSAFE)
                .expect("expected a parked follower");
            if event == TestEvent::WaiterParked {
                parked += 1;
            }
        }
        gate1.open();

        let leader_result = leader.join().unwrap();
        assert_eq!(leader_result, ShutdownResult::Stopped);
        for follower in followers {
            assert_eq!(follower.join().unwrap(), ShutdownResult::Stopped);
        }
        // The action ran exactly once.
        assert_eq!(*counter.lock().unwrap_or_else(PoisonError::into_inner), 1);
        assert_eq!(coord.barriers().len(), ShutdownStep::ALL.len());
    }

    // 8.7 -----------------------------------------------------------------

    struct PanicOnDrop;
    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            panic!("captured destructor panic");
        }
    }

    struct MaliciousPayload;
    impl Drop for MaliciousPayload {
        fn drop(&mut self) {
            panic!("payload destructor panic");
        }
    }

    #[test]
    fn shutdown_contains_step_errors_and_panics_and_retains_first_failure() {
        let (tx, _rx) = channel();
        let ran = Arc::new(Mutex::new(Vec::<ShutdownStep>::new()));

        let mut actions = recording_actions(&tx);
        // Step 2 (CloseAdmission) returns the first failure.
        {
            let ran2 = ran.clone();
            actions[1] = Box::new(move || {
                ran2.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(ShutdownStep::CloseAdmission);
                Err(ShutdownActionError::new("first failure"))
            });
        }
        // Step 5 (StopScheduler) panics with a double-panicking payload.
        {
            let ran5 = ran.clone();
            actions[4] = Box::new(move || {
                ran5.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(ShutdownStep::StopScheduler);
                std::panic::panic_any(MaliciousPayload);
            });
        }
        // Step 7 (JoinWriter) succeeds but captures a panicking destructor in its box.
        {
            let ran7 = ran.clone();
            let poison = PanicOnDrop;
            actions[6] = Box::new(move || {
                let _keep = &poison;
                ran7.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(ShutdownStep::JoinWriter);
                Ok(())
            });
        }
        // Remaining steps just record that they ran.
        for (index, step) in ShutdownStep::ALL.into_iter().enumerate() {
            if matches!(
                step,
                ShutdownStep::CloseAdmission
                    | ShutdownStep::StopScheduler
                    | ShutdownStep::JoinWriter
            ) {
                continue;
            }
            let ran_step = ran.clone();
            actions[index] = Box::new(move || {
                ran_step
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(step);
                Ok(())
            });
        }

        let coord =
            ShutdownCoordinator::new_with_test_hook(into_actions(actions), hook(&tx, None, None));
        let result = coord.shutdown();

        // First failure wins and is the chronologically first non-clean step.
        assert_eq!(
            result,
            ShutdownResult::Failed(ShutdownFailure {
                step: ShutdownStep::CloseAdmission,
                cause: ShutdownFailureCause::Action(ShutdownActionError::new("first failure")),
            })
        );

        // Every step was attempted despite the earlier error and panics.
        let ran = ran.lock().unwrap_or_else(PoisonError::into_inner);
        for step in ShutdownStep::ALL {
            assert!(ran.contains(&step), "step {step:?} was not attempted");
        }

        // All nine barriers recorded; the panicking steps are visible in their records.
        let barriers = coord.barriers();
        assert_eq!(barriers.len(), ShutdownStep::ALL.len());
        let scheduler = barriers
            .iter()
            .find(|barrier| barrier.step == ShutdownStep::StopScheduler)
            .unwrap();
        assert_eq!(scheduler.outcome, ShutdownStepOutcome::Panicked);
        let writer = barriers
            .iter()
            .find(|barrier| barrier.step == ShutdownStep::JoinWriter)
            .unwrap();
        assert_eq!(writer.outcome, ShutdownStepOutcome::Panicked);

        // Terminal state is Failed and never regresses.
        assert_eq!(coord.lifecycle().state(), LifecycleState::Failed);
    }

    // 8.8 -----------------------------------------------------------------

    #[test]
    fn shutdown_repeat_after_clean_or_failed_terminal_is_noop() {
        // Clean fixture.
        {
            let (tx, _rx) = channel();
            let count = Arc::new(Mutex::new(0usize));
            let mut actions = recording_actions(&tx);
            let counter = count.clone();
            actions[0] = Box::new(move || {
                *counter.lock().unwrap_or_else(PoisonError::into_inner) += 1;
                Ok(())
            });
            let coord = ShutdownCoordinator::new_with_test_hook(
                into_actions(actions),
                hook(&tx, None, None),
            );
            let first = coord.shutdown();
            assert_eq!(first, ShutdownResult::Stopped);
            let trace = coord.barriers();
            for _ in 0..3 {
                assert_eq!(coord.shutdown(), ShutdownResult::Stopped);
            }
            assert_eq!(*count.lock().unwrap_or_else(PoisonError::into_inner), 1);
            assert_eq!(coord.barriers(), trace);
            assert_eq!(coord.lifecycle().state(), LifecycleState::Stopped);
        }

        // Failed fixture: proves no Failed → Stopped regression and no duplicate action.
        {
            let (tx, _rx) = channel();
            let count = Arc::new(Mutex::new(0usize));
            let mut actions = recording_actions(&tx);
            let counter = count.clone();
            actions[3] = Box::new(move || {
                *counter.lock().unwrap_or_else(PoisonError::into_inner) += 1;
                Err(ShutdownActionError::new("boom"))
            });
            let coord = ShutdownCoordinator::new_with_test_hook(
                into_actions(actions),
                hook(&tx, None, None),
            );
            let first = coord.shutdown();
            let expected = ShutdownResult::Failed(ShutdownFailure {
                step: ShutdownStep::FinishCommits,
                cause: ShutdownFailureCause::Action(ShutdownActionError::new("boom")),
            });
            assert_eq!(first, expected);
            let trace = coord.barriers();
            for _ in 0..3 {
                assert_eq!(coord.shutdown(), expected);
            }
            assert_eq!(*count.lock().unwrap_or_else(PoisonError::into_inner), 1);
            assert_eq!(coord.barriers(), trace);
            assert_eq!(coord.lifecycle().state(), LifecycleState::Failed);
        }
    }

    // 8.9 (Phase 5 Slice 20.2-S3n4) ------------------------------

    /// With no writer registration, `wait_for_class_drained(Writer)` returns synchronously —
    /// no sleep, no arbitrary maximum-duration assertion. A nonempty registry would park this call
    /// forever with no other thread ever able to wake it, so simply returning is the whole proof.
    #[test]
    fn class_drain_wait_returns_immediately_when_empty() {
        let lifecycle = Lifecycle::new();
        lifecycle.wait_for_class_drained(WorkClass::Writer);
    }

    // 8.10 (Phase 5 Slice 20.2-S3n4) -----------------------------

    /// The class predicate is exact and the final-drop wake is exact. A writer waiter stays
    /// parked across an unrelated reader drop AND a non-final writer clone drop, and wakes only once
    /// the last writer share drops. Ordering is anchored entirely by the production
    /// `TestEvent::ClassWaitParked` emission (itself emitted under the same state lock immediately
    /// before each `Condvar::wait`, mirroring `WaiterParked`'s own convention) and by the deterministic
    /// completion channel — never a sleep, a busy-poll, or a count sampled without a gate. `FAILSAFE`
    /// bounds only turn a genuine deadlock into a readable failure.
    #[test]
    fn class_drain_wait_is_class_specific_and_wakes_on_final_drop() {
        let (tx, rx) = channel();
        let lifecycle = Lifecycle::new_with_test_hook(hook(&tx, None, None));

        let reader = lifecycle
            .register_work(WorkKind::StreamingRead, CancellationToken::new())
            .expect("reader admitted");
        let writer = lifecycle
            .register_work(WorkKind::PlainWrite, CancellationToken::new())
            .expect("writer admitted");
        // A second share of the SAME writer registration: the registry holds exactly one `WorkId` for
        // it regardless of how many `WorkRegistration` clones exist, so dropping only one of the two
        // clones must remove nothing and notify nothing (`WorkLease::drop` never runs while an Arc
        // share remains).
        let writer_clone = writer.clone();

        let (completed_tx, completed_rx) = mpsc::channel::<()>();
        let waiter_lifecycle = lifecycle.clone();
        let waiter = thread::spawn(move || {
            waiter_lifecycle.wait_for_class_drained(WorkClass::Writer);
            let _ = completed_tx.send(());
        });

        // The waiter's first predicate check observes both entries and parks — proven by the
        // production-emitted event, taken under the same lock immediately before parking.
        drain_until(&rx, |event| {
            *event == TestEvent::ClassWaitParked(WorkClass::Writer)
        });

        // Dropping the reader removes an unrelated class's entry. `notify_all` (never `notify_one`)
        // still wakes the writer waiter, but its own class predicate is still true (the writer entry
        // has two live shares), so it rechecks and re-parks — proven by a SECOND parked event, not a
        // timed absence of completion.
        drop(reader);
        drain_until(&rx, |event| {
            *event == TestEvent::ClassWaitParked(WorkClass::Writer)
        });
        assert!(
            completed_rx.try_recv().is_err(),
            "an unrelated reader drop must never satisfy the writer predicate"
        );

        // Dropping a non-final writer share removes no registry entry (the Arc refcount is still one),
        // so `WorkLease::drop` never runs and nothing is notified at all — no further parked event is
        // possible as a result of this line.
        drop(writer_clone);
        assert!(
            completed_rx.try_recv().is_err(),
            "a non-final writer clone drop must not complete the drain wait"
        );

        // Dropping the final writer share removes the last Writer entry and wakes the waiter for good.
        drop(writer);
        completed_rx
            .recv_timeout(FAILSAFE)
            .expect("the waiter must wake once the final writer registration drops");
        waiter.join().expect("the waiter thread must not panic");
    }

    // Step outcomes and coordinator panics ---------------------------------

    use ShutdownStep::{
        CancelWork, CloseAdmission, DrainReaders, FinishCommits, JoinLog, JoinWriter,
        ReleaseBackend, StopListeners, StopScheduler,
    };

    fn all_completed() -> Vec<(ShutdownStep, StepOutcome)> {
        ShutdownStep::ALL
            .map(|step| (step, StepOutcome::Completed))
            .to_vec()
    }

    fn with_outcome(
        mut outcomes: Vec<(ShutdownStep, StepOutcome)>,
        step: ShutdownStep,
        outcome: StepOutcome,
    ) -> Vec<(ShutdownStep, StepOutcome)> {
        let slot = outcomes.iter_mut().find(|(at, _)| *at == step);
        slot.expect("every step is listed").1 = outcome;
        outcomes
    }

    #[test]
    fn the_seal_is_confirmed_before_draining_is_published() {
        let lifecycle = Lifecycle::new();
        let (_writer, handoff) = lifecycle
            .register_work_with_handoff(WorkKind::PlainWrite, CancellationToken::new())
            .expect("registered");
        let submission = handoff.begin_submission().expect("not sealed yet");
        lock_state(&lifecycle.inner).handoffs_sealed = true;
        assert_eq!(lifecycle.sealed_writer_count(), None, "handoff active");
        drop(submission);
        assert_eq!(lifecycle.sealed_writer_count(), Some(1));
        assert_eq!(lifecycle.state(), LifecycleState::Running);
    }

    /// Run `scenario` on its own thread so a deadlock fails the test instead of hanging it.
    fn bounded(scenario: impl FnOnce() + Send + 'static) {
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let runner = thread::spawn(move || {
            let _done = done_tx;
            scenario();
        });
        assert_eq!(
            done_rx.recv_timeout(FAILSAFE * 3),
            Err(mpsc::RecvTimeoutError::Disconnected),
            "scenario did not finish"
        );
        if let Err(payload) = runner.join() {
            std::panic::resume_unwind(payload);
        }
    }

    #[test]
    fn report_lists_every_step_outcome_with_its_cause() {
        bounded(|| {
            let (tx, _rx) = channel();
            let mut actions = recording_actions(&tx);
            for index in [0, 4, 6, 7] {
                actions[index] = Box::new(|| Err(ShutdownActionError::new("secret detail")));
            }
            actions[8] = Box::new(|| panic!("secret detail"));
            let coord = ShutdownCoordinator::new_with_test_hook(
                into_actions(actions),
                hook(&tx, None, None),
            );
            coord.shutdown();

            let report = coord.project_shutdown_report();
            assert_eq!(report.status(), ShutdownStatus::Failed);
            assert_eq!(report.failed_step(), Some(StopListeners));
            assert_eq!(report.barrier_steps(), ShutdownStep::ALL.as_slice());
            let failed = StepOutcome::Failed;
            assert_eq!(
                report.step_outcomes(),
                [
                    (StopListeners, failed(FailureCause::ActionFailed)),
                    (CloseAdmission, StepOutcome::Completed),
                    (CancelWork, StepOutcome::Completed),
                    (FinishCommits, StepOutcome::Completed),
                    (StopScheduler, failed(FailureCause::SchedulerWorkerPanicked)),
                    (DrainReaders, StepOutcome::Completed),
                    (JoinWriter, failed(FailureCause::WriterThreadPanicked)),
                    (JoinLog, failed(FailureCause::LogFailed)),
                    (ReleaseBackend, failed(FailureCause::Panicked)),
                ]
            );
            assert!(!format!("{report:?}").contains("secret detail"));
        });
    }

    struct OpenGateOnDrop(Arc<TestGate>);
    impl Drop for OpenGateOnDrop {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    /// Actions that count their own invocations; `failing` returns an error.
    fn counting_actions(
        counts: &Arc<Mutex<[usize; 9]>>,
        failing: Option<ShutdownStep>,
    ) -> ShutdownActions {
        let mut index = 0;
        into_actions(ShutdownStep::ALL.map(|step| {
            let (counts, at) = (counts.clone(), index);
            index += 1;
            Box::new(move || {
                counts.lock().unwrap_or_else(PoisonError::into_inner)[at] += 1;
                if failing == Some(step) {
                    return Err(ShutdownActionError::new("boom"));
                }
                Ok(())
            }) as ShutdownAction
        }))
    }

    type Called = thread::Result<(ShutdownResult, ShutdownReport)>;

    fn call_and_project(
        coord: &ShutdownCoordinator,
    ) -> thread::JoinHandle<(ShutdownResult, ShutdownReport)> {
        let coord = coord.clone();
        thread::spawn(move || {
            let result = coord.shutdown();
            (result, coord.project_shutdown_report())
        })
    }

    /// Lead and follow one shutdown with `faults` armed. The leader is held at the first fault until
    /// the follower is parked.
    fn run_faulted(
        faults: &[FaultPoint],
        failing: Option<ShutdownStep>,
    ) -> (ShutdownCoordinator, [usize; 9], Called, Called) {
        let (tx, rx) = channel();
        let counts = Arc::new(Mutex::new([0usize; 9]));
        let coord = ShutdownCoordinator::new_with_test_hook(
            counting_actions(&counts, failing),
            hook(&tx, None, None),
        );
        for &fault in faults {
            coord.arm_fault_for_test(fault);
        }
        let hold = TestGate::new();
        let _open = OpenGateOnDrop(hold.clone());
        coord.hold_fault_for_test(hold.clone());

        let leader = call_and_project(&coord);
        hold.wait_until_arrived();
        let follower = call_and_project(&coord);
        drain_until(&rx, |event| *event == TestEvent::WaiterParked);
        hold.open();

        let leader = leader.join();
        let follower = follower.join();
        let counts = *counts.lock().unwrap_or_else(PoisonError::into_inner);
        (coord, counts, leader, follower)
    }

    #[test]
    fn coordinator_unwind_resumes_and_fails_the_run() {
        bounded(|| {
            let panicked = StepOutcome::Failed(FailureCause::Panicked);
            // (fault, failing action and its cause, reported failed step, step recorded as panicked)
            let mut cases = vec![(FaultPoint::Leadership, None, StopListeners, None)];
            for step in ShutdownStep::ALL {
                cases.push((FaultPoint::BeforeCore(step), None, step, None));
                cases.push((FaultPoint::AfterCore(step), None, step, None));
                cases.push((FaultPoint::ActionReturned(step), None, step, Some(step)));
                cases.push((FaultPoint::BeforeBarrier(step), None, step, None));
                cases.push((FaultPoint::AfterFinish(step), None, step, None));
                cases.push((FaultPoint::BarrierRecorded(step), None, step, None));
            }
            let earlier = Some((CancelWork, FailureCause::ActionFailed));
            cases.push((
                FaultPoint::BeforeBarrier(JoinLog),
                earlier,
                CancelWork,
                None,
            ));
            for (step, cause) in [
                (CancelWork, FailureCause::ActionFailed),
                (DrainReaders, FailureCause::ActionFailed),
                (JoinWriter, FailureCause::WriterThreadPanicked),
            ] {
                let failing = Some((step, cause));
                cases.push((FaultPoint::BeforeBarrier(step), failing, step, None));
            }

            for (fault, failing, failed_step, lost) in cases {
                let (coord, counts, leader, follower) =
                    run_faulted(&[fault], failing.map(|(step, _)| step));
                let mut outcomes = all_completed();
                if let Some(step) = lost {
                    outcomes = with_outcome(outcomes, step, panicked);
                }
                if let Some((step, cause)) = failing {
                    outcomes = with_outcome(outcomes, step, StepOutcome::Failed(cause));
                }
                let cause = match failing {
                    Some(_) => ShutdownFailureCause::Action(ShutdownActionError::new("boom")),
                    None => ShutdownFailureCause::Panicked,
                };
                let result = ShutdownResult::Failed(ShutdownFailure {
                    step: failed_step,
                    cause,
                });
                let report = ShutdownReport {
                    status: ShutdownStatus::Failed,
                    failed_step: Some(failed_step),
                    barrier_steps: ShutdownStep::ALL.to_vec(),
                    step_outcomes: outcomes,
                    writes_at_shutdown: None,
                    durable_work_settled: None,
                    steps_finished_late: None,
                    release_status: None,
                    log_outcomes: None,
                    operation_at_shutdown: None,
                };
                let expected = (result, report);

                assert_eq!(leader.expect("leader returns"), expected, "{fault:?}");
                assert_eq!(follower.expect("follower returns"), expected, "{fault:?}");
                assert_eq!(coord.unfired_faults(), [], "{fault:?}");
                assert_eq!(counts, [1; 9], "{fault:?}");
                assert_eq!(coord.lifecycle().state(), LifecycleState::Failed);
            }
        });
    }

    #[test]
    fn recovery_seals_admission_before_the_writer_wait() {
        bounded(|| {
            let (tx, rx) = channel();
            let lifecycle = Lifecycle::new_with_test_hook(hook(&tx, None, None));
            let mut actions = recording_actions(&tx);
            let waiting = lifecycle.clone();
            actions[3] = Box::new(move || {
                waiting.wait_for_class_drained(WorkClass::Writer);
                Ok(())
            });
            let coord = ShutdownCoordinator::new(lifecycle.clone(), into_actions(actions));
            coord.arm_fault_for_test(FaultPoint::BeforeCore(CloseAdmission));
            let writer = lifecycle
                .register_work(WorkKind::PlainWrite, CancellationToken::new())
                .expect("writer admitted");

            let leader = call_and_project(&coord);
            drain_until(&rx, |event| {
                *event == TestEvent::ClassWaitParked(WorkClass::Writer)
            });
            assert!(matches!(
                lifecycle.register_work(WorkKind::PlainWrite, CancellationToken::new()),
                Err(AdmissionError::NotRunning(LifecycleState::Draining))
            ));
            drop(writer);

            let (_, report) = leader.join().expect("leader returns");
            assert_eq!(report.failed_step(), Some(CloseAdmission));
            assert_eq!(report.step_outcomes(), all_completed());
            assert_eq!(coord.unfired_faults(), []);
        });
    }

    #[test]
    fn recovery_cancels_registered_work_before_the_reader_wait() {
        bounded(|| {
            let (tx, _rx) = channel();
            let lifecycle = Lifecycle::new();
            let mut actions = recording_actions(&tx);
            let waiting = lifecycle.clone();
            actions[5] = Box::new(move || {
                waiting.wait_for_class_drained(WorkClass::Reader);
                Ok(())
            });
            let coord = ShutdownCoordinator::new(lifecycle.clone(), into_actions(actions));
            coord.arm_fault_for_test(FaultPoint::BeforeCore(CancelWork));

            // The reader lets go only when cancelled.
            let token = CancellationToken::new();
            let held = Arc::new(Mutex::new(Some(
                lifecycle
                    .register_work(WorkKind::StreamingRead, token.clone())
                    .expect("reader admitted"),
            )));
            let _subscription = token.register(move || {
                held.lock().unwrap_or_else(PoisonError::into_inner).take();
            });

            coord.shutdown();

            assert!(token.is_cancelled());
            let report = coord.project_shutdown_report();
            assert_eq!(report.failed_step(), Some(CancelWork));
            assert_eq!(report.step_outcomes(), all_completed());
            assert_eq!(coord.unfired_faults(), []);
        });
    }

    #[test]
    fn recovery_publishes_stopping_before_the_next_step() {
        bounded(|| {
            let (tx, _rx) = channel();
            let lifecycle = Lifecycle::new();
            let seen = Arc::new(Mutex::new(None));
            let mut actions = recording_actions(&tx);
            let (at, observed) = (lifecycle.clone(), seen.clone());
            actions[6] = Box::new(move || {
                *observed.lock().unwrap_or_else(PoisonError::into_inner) = Some(at.state());
                Ok(())
            });
            let coord = ShutdownCoordinator::new(lifecycle, into_actions(actions));
            coord.arm_fault_for_test(FaultPoint::BeforeBarrier(DrainReaders));

            coord.shutdown();

            assert_eq!(
                *seen.lock().unwrap_or_else(PoisonError::into_inner),
                Some(LifecycleState::Stopping)
            );
            assert_eq!(coord.unfired_faults(), []);
        });
    }

    #[test]
    fn terminal_state_and_report_are_published_together() {
        bounded(|| {
            let recovered = FaultPoint::BeforeBarrier(CancelWork);
            let again = FaultPoint::BarrierRecorded(FinishCommits);
            let cases: [(&[FaultPoint], LifecycleState, ShutdownStatus); 3] = [
                (&[], LifecycleState::Stopped, ShutdownStatus::Stopped),
                (&[recovered], LifecycleState::Failed, ShutdownStatus::Failed),
                (
                    &[recovered, again],
                    LifecycleState::Failed,
                    ShutdownStatus::Failed,
                ),
            ];
            for (faults, state, status) in cases {
                let (tx, _rx) = channel();
                let coord = ShutdownCoordinator::new_with_test_hook(
                    into_actions(recording_actions(&tx)),
                    hook(&tx, None, None),
                );
                for &fault in faults {
                    coord.arm_fault_for_test(fault);
                }
                let hold = TestGate::new();
                let _open = OpenGateOnDrop(hold.clone());
                coord.hold_publication_for_test(hold.clone());

                let runner = coord.clone();
                let leader = thread::spawn(move || runner.shutdown());
                hold.wait_until_arrived();
                // Half published: neither lock can be taken, so nothing can be read.
                assert!(
                    matches!(
                        coord.inner.lifecycle.inner.state.try_lock(),
                        Err(std::sync::TryLockError::WouldBlock)
                    ),
                    "{faults:?}"
                );
                assert!(
                    matches!(
                        coord.inner.run.try_lock(),
                        Err(std::sync::TryLockError::WouldBlock)
                    ),
                    "{faults:?}"
                );
                let observing = coord.clone();
                let observer = thread::spawn(move || {
                    let state = observing.lifecycle().state();
                    let report = observing.project_shutdown_report();
                    (state, report.status(), observing.shutdown())
                });
                hold.open();

                let (seen_state, seen_status, retained) = observer.join().expect("observer");
                assert_eq!((seen_state, seen_status), (state, status), "{faults:?}");
                let led = leader.join();
                assert_eq!(led.is_err(), faults.len() == 2, "{faults:?}");
                if let Ok(result) = led {
                    assert_eq!(result, retained, "{faults:?}");
                }
                assert_eq!(coord.unfired_faults(), [], "{faults:?}");
            }
        });
    }

    #[test]
    fn a_second_coordinator_unwind_still_publishes_and_wakes_followers() {
        bounded(|| {
            let faults = [
                FaultPoint::BeforeBarrier(CancelWork),
                FaultPoint::BarrierRecorded(FinishCommits),
            ];
            let (coord, counts, leader, follower) = run_faulted(&faults, None);
            let result = ShutdownResult::Failed(ShutdownFailure {
                step: FinishCommits,
                cause: ShutdownFailureCause::Panicked,
            });
            let mut outcomes = all_completed();
            for (_, outcome) in &mut outcomes[4..] {
                *outcome = StepOutcome::NotRun;
            }
            let report = ShutdownReport {
                status: ShutdownStatus::Failed,
                failed_step: Some(FinishCommits),
                barrier_steps: ShutdownStep::ALL[..4].to_vec(),
                step_outcomes: outcomes,
                writes_at_shutdown: None,
                durable_work_settled: None,
                steps_finished_late: None,
                release_status: None,
                log_outcomes: None,
                operation_at_shutdown: None,
            };

            assert!(leader.is_err(), "the second unwind reaches the leader");
            assert_eq!(
                follower.expect("follower returns"),
                (result.clone(), report)
            );
            assert_eq!(coord.shutdown(), result);
            assert_eq!(coord.unfired_faults(), []);
            assert_eq!(counts, [1, 1, 1, 1, 0, 0, 0, 0, 0]);
            assert_eq!(coord.lifecycle().state(), LifecycleState::Failed);
        });
    }

    struct SetOnDrop(Arc<Mutex<bool>>);
    impl Drop for SetOnDrop {
        fn drop(&mut self) {
            *self.0.lock().unwrap_or_else(PoisonError::into_inner) = true;
        }
    }

    #[test]
    fn a_second_unwind_drops_pending_actions_one_at_a_time() {
        bounded(|| {
            let (tx, _rx) = channel();
            let mut actions = recording_actions(&tx);
            for index in [4, 6] {
                let poison = PanicOnDrop;
                actions[index] = Box::new(move || {
                    let _keep = &poison;
                    Ok(())
                });
            }
            let dropped = Arc::new(Mutex::new(false));
            let witness = SetOnDrop(dropped.clone());
            actions[8] = Box::new(move || {
                let _keep = &witness;
                Ok(())
            });
            let coord = ShutdownCoordinator::new_with_test_hook(
                into_actions(actions),
                hook(&tx, None, None),
            );
            coord.arm_fault_for_test(FaultPoint::BeforeBarrier(CancelWork));
            coord.arm_fault_for_test(FaultPoint::BarrierRecorded(FinishCommits));

            let runner = coord.clone();
            assert!(thread::spawn(move || runner.shutdown()).join().is_err());

            assert!(*dropped.lock().unwrap_or_else(PoisonError::into_inner));
            assert_eq!(
                coord.shutdown(),
                ShutdownResult::Failed(ShutdownFailure {
                    step: FinishCommits,
                    cause: ShutdownFailureCause::Panicked,
                })
            );
        });
    }

    /// A log writer that reports when its worker thread lets go of it.
    struct SignalOnDrop(Sender<()>);
    impl std::io::Write for SignalOnDrop {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl Drop for SignalOnDrop {
        fn drop(&mut self) {
            // Slow, so that a shutdown not waiting for this thread returns before the signal.
            thread::sleep(Duration::from_millis(200));
            let _ = self.0.send(());
        }
    }

    #[test]
    fn coordinator_unwind_still_stops_listeners_and_joins_threads() {
        bounded(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async {
                let cleanup = TemporaryCleanupAuthority::new(
                    TemporaryDatabaseTarget::reserve("lifecycle-coordinator-unwind").unwrap(),
                );
                let owned = OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
                    .expect("create db");
                let db = owned.handle().clone();
                let (writer_exited_tx, writer_exited) = mpsc::channel();
                let (log_closed_tx, log_closed) = mpsc::channel();
                let controller = BoundedLogController::with_writer(
                    &db.governor().clone(),
                    LogConfig::default(),
                    SignalOnDrop(log_closed_tx),
                )
                .expect("log controller");
                let service = ExecutionService::start_with_test_hooks_and_controller(
                    db.clone(),
                    ServerConfig::default(),
                    crate::read_executor::TestHook::default(),
                    WriterHook {
                        exited: Some(writer_exited_tx),
                        ..WriterHook::default()
                    },
                    Lifecycle::new(),
                    controller,
                )
                .expect("service starts");
                assert_eq!(writer_exited.try_recv(), Err(mpsc::TryRecvError::Empty));
                assert_eq!(log_closed.try_recv(), Err(mpsc::TryRecvError::Empty));
                let loopback = "127.0.0.1:0".parse().expect("address");
                let http = crate::listener::spawn_http_listener(
                    Arc::clone(&service),
                    crate::HttpConfig {
                        bind_addr: loopback,
                        allow_insecure_remote: false,
                        max_response_bytes: 1_000_000,
                        max_request_bytes: crate::http::DEFAULT_MAX_REQUEST_BYTES,
                    },
                )
                .await
                .expect("HTTP listener starts");
                let grpc = crate::grpc::spawn_grpc_listener(
                    Arc::clone(&service),
                    crate::GrpcConfig {
                        bind_addr: loopback,
                        ..crate::GrpcConfig::default()
                    },
                )
                .await
                .expect("gRPC listener starts");
                let coord = service.shutdown_coordinator().clone();
                coord.arm_fault_for_test(FaultPoint::BeforeBarrier(StopListeners));

                let outcome = crate::runtime_bridge::shutdown_and_join(
                    Arc::clone(&service),
                    Some(http),
                    Some(grpc),
                )
                .await;
                let Ok(outcome) = outcome else {
                    panic!("the coordinator task must complete");
                };

                assert_eq!(
                    outcome.shutdown,
                    ShutdownResult::Failed(ShutdownFailure {
                        step: StopListeners,
                        cause: ShutdownFailureCause::Panicked,
                    })
                );
                assert!(matches!(outcome.http, Some(Ok(Ok(())))));
                assert!(matches!(outcome.grpc, Some(Ok(Ok(())))));
                assert_eq!(coord.unfired_faults(), []);
                let report = coord.project_shutdown_report();
                assert_eq!(report.step_outcomes(), all_completed());
                assert_eq!(db.scheduler_state(), grax::SchedulerState::Stopped);
                // Without waiting: both threads had finished when shutdown returned.
                assert_eq!(writer_exited.try_recv(), Ok(()));
                assert_eq!(log_closed.try_recv(), Ok(()));
                assert!(!db.is_serving(), "the serving claim is released");
                drop((service, db));
                owned.close().expect("close temporary database");
            });
        });
    }
}
