//! [`IndexScheduler`] — the background maintenance driver for P3's index DDL (scope item 6,
//! ADR-060). [`crate::Database::run_index_job_segment`] is the synchronous, one-shot primitive that
//! does exactly one bounded backfill/cleanup step; this module is what calls it *repeatedly*, on its
//! own, for as long as there's durable work to do.
//!
//! **The durable catalog is the only state that matters.** Every tick re-derives its work list from
//! `index_catalog`/`index_jobs` on disk — due jobs are found by sweeping the catalog in governed
//! batches (each batch's ids are reserved from the memory governor before they are collected, and
//! a batch the governor cannot hold is halved down to a single row rather than refused outright),
//! failed generations by `reclaim_failed_generations` — never from anything the scheduler remembers
//! in memory beyond *where* the sweep stands: a position carried between batches and ticks, so a
//! tick that stops early resumes at the job it was on and a refused window is revisited, not
//! skipped. This is what makes "lost wakeup" and
//! "reopen after a crash" the *same* code path as an ordinary idle tick: a notification is purely a
//! latency optimization (skip the wait, re-scan sooner), never a correctness dependency.
//!
//! **Ownership (Slice 02).** The scheduler is owned by the `grax::Database` facade, never
//! automatically by `grax_storage::Database::create/open` (raw storage handles stay a deterministic
//! low-level API for the Phase 3 tests). At most one scheduler may be active for one live backend:
//! [`IndexScheduler::spawn`] takes a **singleton claim** on the shared database core *before* it
//! reserves governor budget or spawns a thread ([`Database::try_register_scheduler`]); a second start
//! is refused with [`StorageError::SchedulerAlreadyRunning`]. The core keeps only a `Weak` pointer to
//! the scheduler's shared state (the post-commit wake target), so there is no `Arc` cycle: the
//! scheduler strongly owns the storage handle and its worker; the core does not own the scheduler.

pub(crate) mod gate;
mod observation;

pub use observation::SchedulerObservation;

use crate::db::{is_job_error, SegmentOutcome, Skipped, Start};
use crate::{Database, Generation, IndexId, IndexJobId, StorageError};
use gate::{Entry, SchedulerGate};
use grax_core::{CancellationToken, ErrorCode, MemoryOwner, Reservation};
use observation::FailureStreak;
use std::cell::Cell;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

/// Tuning knobs for [`IndexScheduler::spawn_with_config`]. `Default` is a reasonable interactive
/// setting; tests use smaller values to keep runtimes short without changing behavior.
#[derive(Debug, Clone, Copy)]
pub struct SchedulerConfig {
    /// The most nodes/entries one maintenance segment covers; at least 1, or spawning is refused.
    /// An upper bound: a segment that would cross a write limit, or that the memory governor cannot
    /// hold the staged list for, runs with a smaller size.
    pub batch_size: u64,
    /// How long an idle tick (nothing due) waits before re-scanning, absent an earlier wake.
    pub poll_interval: Duration,
    /// Backoff after the first consecutive tick-level failure (I/O, gate, corrupt-catalog).
    pub base_backoff: Duration,
    /// Backoff ceiling (`max_index_retry_backoff`, ADR-060): consecutive failures double the wait,
    /// capped here, so sustained disk pressure degrades to a slow steady poll, not a hot loop.
    pub max_backoff: Duration,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        SchedulerConfig {
            batch_size: 512,
            poll_interval: Duration::from_millis(200),
            base_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(30),
        }
    }
}

/// Observable lifecycle state (Slice 02). Monotonic: a scheduler only ever advances through these,
/// never regresses. `Stopped` (clean worker exit) and `Panicked` (abnormal worker exit) are the two
/// distinguishable terminal states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchedulerState {
    Running,
    ShutdownRequested,
    Stopped,
    Panicked,
}

impl SchedulerState {
    fn rank(self) -> u8 {
        match self {
            SchedulerState::Running => 0,
            SchedulerState::ShutdownRequested => 1,
            SchedulerState::Stopped => 2,
            SchedulerState::Panicked => 3,
        }
    }
    fn from_rank(r: u8) -> Self {
        match r {
            0 => SchedulerState::Running,
            1 => SchedulerState::ShutdownRequested,
            2 => SchedulerState::Stopped,
            _ => SchedulerState::Panicked,
        }
    }
}

/// [`IndexScheduler::join`] error: the background worker exited abnormally (panicked) rather than
/// stopping cleanly. Surfaced rather than silently swallowed (ADR-060 metrics/observability).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("index scheduler worker panicked")]
pub struct SchedulerJoinError;

impl SchedulerJoinError {
    /// A single concrete unit type (not an enum), so this returns directly rather than matching.
    pub const fn code(&self) -> grax_core::ErrorCode {
        grax_core::ErrorCode::SchedulerPanicked
    }
}

/// A coalescing wakeup: any number of [`WakeSignal::notify`] calls between two [`WakeSignal::wait`]s
/// collapse into one pending wake. This *is* the "bounded notification queue" (ADR-060) — bounded to
/// exactly one pending signal, since the scheduler never needs to know *how many* or *which* DDL
/// calls happened, only that it should re-scan the catalog sooner than its next poll tick.
struct WakeSignal {
    pending: Mutex<bool>,
    cv: Condvar,
    #[cfg(test)]
    waiters: AtomicU64,
    #[cfg(test)]
    condvar_returns: AtomicU64,
    /// The duration [`WakeSignal::wait`] was last asked for.
    #[cfg(test)]
    asked: Mutex<Duration>,
}

impl WakeSignal {
    fn new() -> Self {
        WakeSignal {
            pending: Mutex::new(false),
            cv: Condvar::new(),
            #[cfg(test)]
            waiters: AtomicU64::new(0),
            #[cfg(test)]
            condvar_returns: AtomicU64::new(0),
            #[cfg(test)]
            asked: Mutex::new(Duration::ZERO),
        }
    }

    fn notify(&self) {
        let mut pending = self.pending.lock().unwrap();
        *pending = true;
        self.cv.notify_one();
    }

    /// Block for up to `timeout` unless already (or newly) woken; always consumes any pending wake.
    fn wait(&self, timeout: Duration) {
        #[cfg(test)]
        {
            *self.asked.lock().unwrap() = timeout;
        }
        let deadline = std::time::Instant::now() + timeout;
        let mut pending = self.pending.lock().unwrap();
        while !*pending {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            #[cfg(test)]
            self.waiters.fetch_add(1, Ordering::AcqRel);
            let (guard, wait_result) = self.cv.wait_timeout(pending, remaining).unwrap();
            pending = guard;
            #[cfg(test)]
            {
                self.waiters.fetch_sub(1, Ordering::AcqRel);
                self.condvar_returns.fetch_add(1, Ordering::AcqRel);
            }
            if wait_result.timed_out() {
                break;
            }
        }
        *pending = false;
    }
}

/// Reference-counted state shared between the [`IndexScheduler`] handle, its worker thread, and (via a
/// `Weak`) the database core's post-commit wake hook. Bounded and small regardless of database size.
pub(crate) struct SchedulerShared {
    stop: AtomicBool,
    /// This scheduler's process-unique identity, which tells its tick apart at the gate.
    id: u64,
    /// The token of the tick in hand (the last one, between ticks), new for every tick. A pause of
    /// the database's scheduler and `begin_shutdown` cancel it, so a maintenance acquisition still
    /// *queued* for the write lane is dropped promptly (typed `Cancelled`) instead of blocking
    /// behind a foreground writer. A transaction already acquired is unaffected: a commit once
    /// begun is not interrupted, and its result is never reinterpreted as a cancellation or an
    /// expiry. A failure before the engine's commit changed nothing; an error from that commit
    /// leaves the outcome unknown.
    current: Mutex<CancellationToken>,
    wake: WakeSignal,
    /// [`SchedulerState`] rank; advanced monotonically by `begin_shutdown`/`join`.
    state: AtomicU8,
    consecutive_failures: FailureStreak,
    /// Incremented each time the worker enters its *idle* wait (nothing due) — lets a test observe
    /// "the worker is parked" deterministically without a sleep.
    idle_waits: AtomicU64,
    /// Highest database post-commit wake id delivered to this worker. Kept separate from the
    /// coalescing condition-variable signal so a spurious wake cannot impersonate durable work.
    notified_post_commit_wake: AtomicU64,
    /// Highest delivered post-commit wake id followed by a complete scan that found no work left.
    /// This is the correlated completion watermark used by test/benchmark setup barriers.
    completed_post_commit_wake: AtomicU64,
    /// Incremented just before each `run_index_job_segment` call — a progress/liveness counter.
    segments_started: AtomicU64,
    /// Times the worker has found the scheduler paused and gone to wait.
    parks: AtomicU64,
    /// Ticks a pause cut short, which count neither as failed nor as succeeded.
    interrupted_ticks: AtomicU64,
    /// Times the end of a pause has woken the worker.
    resume_wakes: AtomicU64,
    /// Run once by the worker between being turned away and waiting.
    #[cfg(any(test, feature = "fault-injection"))]
    park_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// What the ticks have left undone; see [`IndexScheduler::failures`]. Held for one record or
    /// copy, never across a database call.
    failures: Mutex<FailureLog>,
    /// Test-only fault hook (harmless in production; default `false`): when set, the worker panics at
    /// the start of its next tick. Set only via [`IndexScheduler::trigger_worker_panic_for_test`].
    panic_next_tick: AtomicBool,
}

impl SchedulerShared {
    fn new() -> Self {
        SchedulerShared {
            stop: AtomicBool::new(false),
            id: NEXT_SCHEDULER_ID.fetch_add(1, Ordering::Relaxed),
            current: Mutex::default(),
            wake: WakeSignal::new(),
            state: AtomicU8::new(SchedulerState::Running.rank()),
            consecutive_failures: FailureStreak::default(),
            idle_waits: AtomicU64::new(0),
            notified_post_commit_wake: AtomicU64::new(0),
            completed_post_commit_wake: AtomicU64::new(0),
            segments_started: AtomicU64::new(0),
            parks: AtomicU64::new(0),
            interrupted_ticks: AtomicU64::new(0),
            resume_wakes: AtomicU64::new(0),
            #[cfg(any(test, feature = "fault-injection"))]
            park_hook: Mutex::default(),
            failures: Mutex::default(),
            panic_next_tick: AtomicBool::new(false),
        }
    }

    fn token(&self) -> CancellationToken {
        self.current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Whether the tick in hand is to start nothing further: a stop, or a pause.
    fn interrupted(&self) -> bool {
        self.stop.load(Ordering::Acquire) || self.token().is_cancelled()
    }

    fn request_stop(&self, gate: &SchedulerGate) {
        // Set before the gate is looked at, so a tick entering now sees it or is cancelled.
        self.stop.store(true, Ordering::Release);
        gate.interrupt(self.id);
        self.wake.notify();
    }

    /// Ends the worker's wait, when the database's last pause ends and owes it a wake.
    pub(crate) fn resume(&self) {
        self.resume_wakes.fetch_add(1, Ordering::AcqRel);
        self.wake.notify();
    }

    fn failure_log(&self) -> MutexGuard<'_, FailureLog> {
        self.failures.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records that `subject` was refused or failed, which makes the tick a failed one.
    fn left_undone(&self, subject: FailureSubject, error: &StorageError, report: &mut TickReport) {
        report.unfinished = true;
        self.failure_log().record(subject, error.code());
    }

    /// The post-commit wake entry point used by the core (upgraded from its `Weak`): nudge the
    /// worker to re-scan now. Coalescing and harmless after shutdown.
    pub(crate) fn notify_post_commit_wake(&self, wake_id: u64) {
        self.notified_post_commit_wake
            .fetch_max(wake_id, Ordering::AcqRel);
        self.wake.notify();
    }

    /// Advance `state` to at least `to` (monotonic — never regress).
    fn advance_state(&self, to: SchedulerState) {
        let mut cur = self.state.load(Ordering::Acquire);
        while SchedulerState::from_rank(cur).rank() < to.rank() {
            match self.state.compare_exchange_weak(
                cur,
                to.rank(),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(observed) => cur = observed,
            }
        }
    }

    fn state(&self) -> SchedulerState {
        SchedulerState::from_rank(self.state.load(Ordering::Acquire))
    }
}

/// Symbolic: the scheduler's own live state is small and bounded regardless of database size, but it
/// is still governed, not exempt from the ceiling.
const SCHEDULER_RESERVATION_BYTES: usize = 4096;

/// How long a paused worker waits before it asks again. A resume wakes it, so this is long: a lost
/// wake would show as a scheduler that stays stopped.
const PARKED: Duration = Duration::from_secs(3600);

/// Process-wide scheduler identity source (test observability: distinguish one worker from another,
/// e.g. before vs. after a reopen). Never reused within a process run.
static NEXT_SCHEDULER_ID: AtomicU64 = AtomicU64::new(1);

/// The database-scoped background maintenance scheduler (ADR-060). Owned by the `grax::Database`
/// facade (Slice 02). Drives every `Building`/`Dropping` generation's backfill or cleanup to
/// completion, reclaims bare `Failed` generations, and prunes terminal `index_jobs` history.
pub struct IndexScheduler {
    id: u64,
    db: Arc<Database>,
    shared: Arc<SchedulerShared>,
    /// The worker join handle, behind a `Mutex` so `join()` is a true barrier: concurrent callers
    /// serialize on this lock, the first joins while holding it, and later callers block until it is
    /// released — then all observe the same terminal result.
    handle: Mutex<Option<JoinHandle<()>>>,
    /// Fixed budget under `MemoryOwner::JobStaging`. Taken (released) by the single joiner in
    /// `join()`, so a completed join leaves no reservation — not deferred to `Drop`.
    reservation: Mutex<Option<Reservation>>,
}

/// How the next scheduler start on a thread fails.
#[cfg(any(test, feature = "fault-injection"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchedulerStartFault {
    /// The start returns an I/O error once it has its claim and reservation.
    Fail,
    /// The start panics once its worker runs.
    Panic,
}

#[cfg(any(test, feature = "fault-injection"))]
thread_local! {
    static NEXT_START_FAULT: std::cell::Cell<Option<SchedulerStartFault>> =
        const { std::cell::Cell::new(None) };
}

/// Make the next scheduler start on the calling thread fail as `fault` says. Later ones are whole.
#[cfg(any(test, feature = "fault-injection"))]
pub fn arm_scheduler_start_fault_for_test(fault: SchedulerStartFault) {
    NEXT_START_FAULT.set(Some(fault));
}

impl IndexScheduler {
    /// Spawn with [`SchedulerConfig::default`].
    pub fn spawn(db: Arc<Database>) -> Result<Self, StorageError> {
        Self::spawn_with_config(db, SchedulerConfig::default())
    }

    /// Spawn the background thread. Takes the backend's singleton scheduler claim first (race-free,
    /// before any reservation or thread), then reserves governor budget, then spawns; any failure
    /// after the claim releases it. The worker's very first tick runs immediately (no initial poll
    /// wait), so `Building`/`Dropping`/bare-`Failed` rows left from before this process started resume
    /// right away (ADR-060 reopen-resume).
    pub fn spawn_with_config(
        db: Arc<Database>,
        config: SchedulerConfig,
    ) -> Result<Self, StorageError> {
        Self::spawn_inner(db, config, false)
    }

    fn spawn_inner(
        db: Arc<Database>,
        config: SchedulerConfig,
        inject_spawn_failure: bool,
    ) -> Result<Self, StorageError> {
        if config.batch_size == 0 {
            return Err(StorageError::InvalidArgument {
                reason: "the scheduler segment size must be at least one entry",
            });
        }
        #[cfg(any(test, feature = "fault-injection"))]
        let fault = NEXT_START_FAULT.take();
        #[cfg(any(test, feature = "fault-injection"))]
        let inject_spawn_failure = inject_spawn_failure || fault == Some(SchedulerStartFault::Fail);
        let shared = Arc::new(SchedulerShared::new());

        // Step 1: claim the singleton BEFORE reserving or spawning (race-free at the storage seam).
        db.try_register_scheduler(&shared)?;

        // From here on, any early return must release the claim exactly once.
        let build = || -> Result<Self, StorageError> {
            // Step 2: governed reservation.
            let reservation = db
                .governor()
                .try_reserve(MemoryOwner::JobStaging, SCHEDULER_RESERVATION_BYTES)?;

            // Step 3 (test seam): simulate a thread-start failure to prove the claim is released.
            if inject_spawn_failure {
                return Err(StorageError::Io(
                    "injected scheduler spawn failure (test)".to_string(),
                ));
            }

            // Step 4: spawn the worker. An `ExitGuard` records the terminal state as the worker
            // returns or unwinds, so `state()` is accurate independently of `join()` (a crashed
            // worker reports `Panicked`, not `Running`, without anyone joining it first).
            let thread_db = db.clone();
            let thread_shared = shared.clone();
            let handle = std::thread::Builder::new()
                .name("grax-index-scheduler".to_string())
                .spawn(move || {
                    let mut guard = ExitGuard {
                        shared: &thread_shared,
                        clean: false,
                    };
                    run_loop(&thread_db, &thread_shared, config);
                    guard.clean = true; // reached only if run_loop returned normally (stop observed)
                })
                .map_err(|e| StorageError::Io(format!("spawning index scheduler thread: {e}")))?;

            Ok(IndexScheduler {
                id: shared.id,
                db: db.clone(),
                shared: shared.clone(),
                handle: Mutex::new(Some(handle)),
                reservation: Mutex::new(Some(reservation)),
            })
        };

        match build() {
            Ok(sched) => {
                // Unwinding drops the scheduler, which has to give back everything it holds.
                #[cfg(any(test, feature = "fault-injection"))]
                if fault == Some(SchedulerStartFault::Panic) {
                    panic!("injected scheduler start panic");
                }
                Ok(sched)
            }
            Err(e) => {
                // Release the singleton claim (and let the local reservation, if any, drop) so no
                // claim, thread, or reservation remains after a failed start.
                db.unregister_scheduler();
                Err(e)
            }
        }
    }

    /// This scheduler's process-unique identity (test observability).
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Current lifecycle state (monotonic).
    pub fn state(&self) -> SchedulerState {
        self.shared.state()
    }

    /// Count of times the worker has entered its idle wait (nothing due). Lets a test observe the
    /// worker is parked without a sleep.
    pub fn idle_waits(&self) -> u64 {
        self.shared.idle_waits.load(Ordering::Acquire)
    }

    /// Highest database post-commit wake followed by a complete scan that found no work left.
    pub fn completed_post_commit_wake(&self) -> u64 {
        self.shared
            .completed_post_commit_wake
            .load(Ordering::Acquire)
    }

    /// Count of bounded maintenance segments started (progress/liveness).
    pub fn segments_started(&self) -> u64 {
        self.shared.segments_started.load(Ordering::Acquire)
    }

    /// Times the worker has found the scheduler paused and gone to wait.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn parks(&self) -> u64 {
        self.shared.parks.load(Ordering::Acquire)
    }

    /// Times the end of a pause has woken the worker.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn resume_wakes(&self) -> u64 {
        self.shared.resume_wakes.load(Ordering::Acquire)
    }

    /// Runs `hook` once, on the worker, the next time it is turned away and before it waits.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn on_next_park_for_test(&self, hook: impl FnOnce() + Send + 'static) {
        *self.shared.park_hook.lock().unwrap() = Some(Box::new(hook));
    }

    /// Ticks a pause has cut short.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn interrupted_ticks(&self) -> u64 {
        self.shared.interrupted_ticks.load(Ordering::Acquire)
    }

    /// Nudge the scheduler to re-scan the catalog now. Thread-safe, non-blocking, coalescing, and
    /// harmless after shutdown.
    pub fn wake(&self) {
        self.shared.wake.notify();
    }

    /// Records a post-commit wake as the commit of a DDL would, without waking the worker.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn note_post_commit_wake_for_test(&self, wake_id: u64) {
        self.shared
            .notified_post_commit_wake
            .fetch_max(wake_id, Ordering::AcqRel);
    }

    /// Delivers a post-commit wake through the entry the database uses after a DDL commit, with a
    /// chosen id and no DDL, so a test can land one while a sweep is parked between batches.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn deliver_post_commit_wake_for_test(&self, wake_id: u64) {
        self.shared.notify_post_commit_wake(wake_id);
    }

    /// Request shutdown: thread-safe, non-blocking, idempotent. Sets the stop flag, advances state to
    /// `ShutdownRequested`, and wakes any idle/backoff wait immediately so no further step starts.
    pub fn begin_shutdown(&self) {
        self.shared.advance_state(SchedulerState::ShutdownRequested);
        // Cancels this scheduler's tick, so a maintenance acquisition currently *queued* for the
        // write lane is dropped promptly rather than waiting out a foreground writer ahead of it.
        self.shared.request_stop(self.db.scheduler_gate());
    }

    /// Join the worker — a **true barrier**: every caller waits for the same terminal result.
    /// Concurrent callers serialize on the `handle` mutex; the first takes the handle and joins the
    /// worker *while holding the lock*, so a later caller blocks on the lock until the worker has
    /// actually exited, then reads the recorded terminal state. Idempotent; never joins the current
    /// worker thread (the worker holds no scheduler handle). The single joiner also releases the
    /// governor reservation and singleton claim **exactly once, here** (not deferred to `Drop`), so a
    /// completed join leaves no worker, handle, reservation, or claim. Deadlock-free: the worker never
    /// touches `handle`, and no scheduler mutex / backend lock / `WriteGate` is held across the join.
    pub fn join(&self) -> Result<(), SchedulerJoinError> {
        let mut guard = self.handle.lock().unwrap();
        if let Some(handle) = guard.take() {
            match handle.join() {
                Ok(()) => self.shared.advance_state(SchedulerState::Stopped),
                Err(_) => self.shared.advance_state(SchedulerState::Panicked),
            }
            // Release the reservation and singleton claim now — exactly once (only the joiner that
            // took the handle reaches here). Done while `guard` is held so a concurrent joiner, which
            // is blocked on `guard`, observes the fully-released state once it proceeds.
            drop(self.reservation.lock().unwrap().take());
            self.db.unregister_scheduler();
        }
        // The worker has now exited and the terminal state is set; every caller returns it.
        let panicked = self.shared.state() == SchedulerState::Panicked;
        drop(guard);
        if panicked {
            Err(SchedulerJoinError)
        } else {
            Ok(())
        }
    }

    /// The work that is failing or being refused, as of the ticks run so far.
    ///
    /// A complete tick drops what it no longer meets; one that was cut short, had a whole operation
    /// refused, or found pruning held by a catalog row it cannot read, does not, so an entry can
    /// outlive its cause until then. The list holds sixteen subjects: when it is full, any tick,
    /// complete or not, may evict an entry it has not met to take in a new one. An evicted subject
    /// restarts its count if it returns.
    pub fn failures(&self) -> SchedulerFailures {
        self.shared.failure_log().report()
    }

    /// Consecutive tick-level failures since the last successful tick (ADR-060 observability). A tick
    /// in which any step was refused for want of resources, or a job failed on its own data, counts
    /// once, however much else it did.
    pub fn consecutive_failures(&self) -> u64 {
        self.shared.consecutive_failures.load(Ordering::Acquire)
    }

    /// [`IndexScheduler::consecutive_failures`] together with whether the back-off has reached
    /// its ceiling, so that a caller never pairs values of two ticks.
    pub fn observation(&self) -> SchedulerObservation {
        self.shared.consecutive_failures.observe()
    }

    /// `CREATE INDEX` through the storage handle (which itself wakes this scheduler post-commit).
    pub fn create_index(
        &self,
        label: grax_core::LabelId,
        prop: grax_core::PropKeyId,
    ) -> Result<IndexJobId, StorageError> {
        self.db.create_index(label, prop)
    }

    /// `DROP INDEX` (post-commit wake fires from the storage handle). See [`IndexScheduler::create_index`].
    pub fn drop_index(
        &self,
        label: grax_core::LabelId,
        prop: grax_core::PropKeyId,
    ) -> Result<IndexJobId, StorageError> {
        self.db.drop_index(label, prop)
    }

    /// Request shutdown and join, consuming the handle. Idempotent-safe; also runs on `Drop`, so a
    /// caller that never calls this still gets clean shutdown (just without observing a join panic).
    pub fn close(self) {
        self.begin_shutdown();
        let _ = self.join();
    }

    // ---- test-only seams: `#[cfg(test)]`, so they do NOT exist in production/dependency builds and
    // cannot be invoked by downstream code (used only by this module's unit tests below). --------

    /// Spawn that claims + reserves and then fails at the spawn step, proving a post-claim failure
    /// releases the singleton claim and reservation.
    #[cfg(test)]
    fn spawn_failing_after_claim_for_test(
        db: Arc<Database>,
        config: SchedulerConfig,
    ) -> Result<Self, StorageError> {
        Self::spawn_inner(db, config, true)
    }

    /// Make the worker panic at the start of its next tick (then wake it), to exercise panic
    /// visibility through `state()`/`join()` and resource release on drop.
    #[cfg(test)]
    fn trigger_worker_panic_for_test(&self) {
        self.shared.panic_next_tick.store(true, Ordering::Release);
        self.shared.wake.notify();
    }
}

/// Records the worker's terminal state as its thread returns (`Stopped`) or unwinds (`Panicked`), so
/// `IndexScheduler::state()` is accurate without anyone calling `join()` first (a crashed worker no
/// longer reports `Running` indefinitely). `advance_state` is monotonic, so a later `join()` observing
/// the same terminal is a harmless no-op.
struct ExitGuard<'a> {
    shared: &'a SchedulerShared,
    clean: bool,
}

impl Drop for ExitGuard<'_> {
    fn drop(&mut self) {
        self.shared.advance_state(if self.clean {
            SchedulerState::Stopped
        } else {
            SchedulerState::Panicked
        });
    }
}

impl Drop for IndexScheduler {
    fn drop(&mut self) {
        // Idempotent shutdown + join. `join()` itself releases the reservation and singleton claim
        // exactly once (whether it ran here or was called explicitly earlier), so there is nothing
        // more to release. The scheduler owns its own `Arc<Database>`, so this cleanup does not depend
        // on any other owner's destructor order.
        self.begin_shutdown();
        let _ = self.join();
    }
}

/// What a [`SchedulerFailure`] is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FailureSubject {
    /// One index job.
    Job(IndexJobId),
    /// A catalog row that cannot be read.
    CatalogRow(RowKey),
    /// A job record that pruning cannot read, or a finished one under a damaged key.
    JobRecordRow(RowKey),
    /// A failed generation that cannot be retired: one of its own records cannot be read.
    Generation {
        index: IndexId,
        generation: Generation,
    },
    /// Retiring failed generations, where the failure names no job.
    Reclamation,
    /// Listing the jobs that are due.
    Discovery,
    /// Pruning finished job records.
    Pruning,
}

/// The key of a damaged row, which may be of any length: its first eight bytes, zero-filled if it is
/// shorter, its length, and a hash of the whole that tells apart keys that agree in both.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowKey {
    pub prefix: [u8; 8],
    pub len: usize,
    pub hash: u64,
}

impl RowKey {
    fn of(key: &[u8]) -> Self {
        let mut prefix = [0; 8];
        let kept = key.len().min(prefix.len());
        prefix[..kept].copy_from_slice(&key[..kept]);
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        RowKey {
            prefix,
            len: key.len(),
            hash: hasher.finish(),
        }
    }
}

/// One piece of background work the scheduler has had to leave undone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SchedulerFailure {
    pub subject: FailureSubject,
    /// The code of its latest failure or refusal.
    pub code: ErrorCode,
    /// How many reported ticks have met it, counting a tick once however often it did. A tick that
    /// was cut short or had a whole operation refused does not drop the entries it did not meet, so
    /// a subject that succeeded in one keeps its count unless a full list evicts it, and its next
    /// failure adds to it.
    pub consecutive: u32,
}

/// What [`IndexScheduler::failures`] returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchedulerFailures {
    /// At most [`FAILURE_CAPACITY`] subjects, in no particular order.
    pub entries: Vec<SchedulerFailure>,
    /// A subject has been left out or evicted, and no complete tick since has had room for all.
    pub truncated: bool,
    /// The code of the error that ended the last tick, if one did.
    pub ended_by: Option<ErrorCode>,
}

const FAILURE_CAPACITY: usize = 16;

/// The bounded memory behind [`SchedulerFailures`]: no heap and no error text.
#[derive(Default)]
struct FailureLog {
    /// Each with the number of the last tick that met it.
    entries: [Option<(SchedulerFailure, u64)>; FAILURE_CAPACITY],
    tick: u64,
    /// This tick left a subject out or evicted one.
    lost: bool,
    truncated: bool,
    ended_by: Option<ErrorCode>,
}

// Part of what the scheduler's own reservation stands for.
const _: () = assert!(std::mem::size_of::<Mutex<FailureLog>>() <= 1024);

impl FailureLog {
    fn begin(&mut self) {
        self.tick += 1;
        self.lost = false;
    }

    fn record(&mut self, subject: FailureSubject, code: ErrorCode) {
        let tick = self.tick;
        let mut held = self.entries.iter_mut().flatten();
        if let Some((failure, seen)) = held.find(|(failure, _)| failure.subject == subject) {
            failure.code = code;
            if *seen != tick {
                failure.consecutive = failure.consecutive.saturating_add(1);
                *seen = tick;
            }
            return;
        }
        let new = SchedulerFailure {
            subject,
            code,
            consecutive: 1,
        };
        if let Some(free) = self.entries.iter_mut().find(|entry| entry.is_none()) {
            *free = Some((new, tick));
            return;
        }
        // Only a subject this tick has not met gives way, the one met longest ago: entries that
        // incomplete ticks cannot drop must not hide a new failure for good.
        let stale = self
            .entries
            .iter_mut()
            .flatten()
            .filter(|(_, seen)| *seen < tick)
            .min_by_key(|(_, seen)| *seen);
        if let Some(stale) = stale {
            *stale = (new, tick);
        }
        self.lost = true;
        self.truncated = true;
    }

    /// `complete` says the tick looked at everything, so what it did not meet is gone.
    fn end(&mut self, complete: bool, ended_by: Option<ErrorCode>) {
        self.ended_by = ended_by;
        if !complete {
            return;
        }
        for entry in &mut self.entries {
            if matches!(entry, Some((_, seen)) if *seen != self.tick) {
                *entry = None;
            }
        }
        if !self.lost {
            self.truncated = false;
        }
    }

    fn report(&self) -> SchedulerFailures {
        SchedulerFailures {
            entries: self.entries.iter().flatten().map(|(f, _)| *f).collect(),
            truncated: self.truncated,
            ended_by: self.ended_by,
        }
    }
}

/// What one tick did: whether it started any segment, and whether any step was left undone for a
/// later tick, refused for want of resources (a write limit or the governor) or failed on one job's
/// own data.
struct TickReport {
    progressed: bool,
    unfinished: bool,
    /// Reclamation ran, the sweep went round, pruning ran and was not held, and no whole operation
    /// was refused.
    complete: bool,
    /// Every catalog row was visited: the sweep went from where it began round to where it began.
    swept: bool,
}

/// A refusal that says only that this step does not fit now, so the tick goes on to the next.
fn is_resource_refusal(error: &StorageError) -> bool {
    matches!(
        error,
        StorageError::WriteTooLarge { .. } | StorageError::Resource(_)
    )
}

/// One full sweep over currently-due work: reclaim bare `Failed` generations, then drive every
/// `Building`/`Dropping` job to completion (or to `NoOp`) in catalog order, starting at `position`
/// and wrapping round to it. `run_index_job_segment` reacquires `WriteGate` fresh for every single
/// segment, so a foreground writer gets a fair FIFO turn between every step. Checks for a stop or a
/// pause before every segment and every discovery step (not just once per tick), and every wait for
/// the lane takes the tick's token, so neither allows any later acquisition. What is already under way
/// can still finish: an admitted transaction (an index segment, or one chunk of reclamation or of
/// history pruning) commits, rolls back or fails, and a read outside the lane, such as the scan that
/// lists what reclamation will retire or pruning will delete, runs to its end.
/// A resource refusal of any step is noted and the sweep carries on with the rest, as it does past a
/// segment that failed on its own job's data ([`is_job_error`]), a catalog row or job record that
/// cannot be read and a generation whose own records cannot be, which are left as they are; any
/// other error ends it. That includes a refusal of writes ([`StorageError::WriteRefused`]),
/// whatever its cause, so a store that no longer takes writes records no job error.
/// `position` is where the next sweep must begin: the start
/// of the batch being consumed, then the key after the last one examined; a sweep that ends early
/// leaves it at the first job it did not finish, and a complete one resets it.
///
/// A `Failed` generation whose reclamation does not fit the write limits by itself makes each tick
/// that gets as far as it, and that no other failure, pause or shutdown ends, a refused one, for as
/// long as it is `Failed` and its job record is present: the failure count grows, the base wait
/// doubles up to its ceiling (the jitter added to each wait can make it a quarter longer), and
/// neither the idle count nor the completed wake is published. The sweep still drives the other
/// jobs unless a failure that ends the tick, a pause or a shutdown stops it, and a new wake still
/// cuts the wait short.
///
/// What is left undone is recorded in `shared.failures`.
fn run_tick(
    db: &Database,
    shared: &SchedulerShared,
    batch_size: u64,
    position: &mut Option<Start>,
) -> Result<TickReport, StorageError> {
    shared.failure_log().begin();
    let skipped = Cell::new(false);
    let history_held = Cell::new(false);
    let pass_over = |what: Skipped<'_>, error: &StorageError| {
        skipped.set(true);
        let subject = match what {
            Skipped::CatalogRow(key) => FailureSubject::CatalogRow(RowKey::of(key)),
            Skipped::Generation(index, generation) => FailureSubject::Generation {
                index: IndexId(index),
                generation: Generation(generation),
            },
            Skipped::OversizedGeneration => FailureSubject::Reclamation,
            Skipped::JobRecord(key) => FailureSubject::JobRecordRow(RowKey::of(key)),
            Skipped::HistoryHeld(key) => {
                history_held.set(true);
                FailureSubject::CatalogRow(RowKey::of(key))
            }
        };
        shared.failure_log().record(subject, error.code());
    };
    let mut report = TickReport {
        progressed: false,
        unfinished: false,
        complete: false,
        swept: false,
    };
    let swept = sweep(db, shared, batch_size, position, &pass_over, &mut report);
    let mut result = match swept {
        Ok(()) => Ok(report),
        // A wait a pause cancelled: the tick ends where it is, and what it had already left undone
        // stays. Under a stop it stays the error.
        Err(StorageError::Cancelled)
            if shared.token().is_cancelled() && !shared.stop.load(Ordering::Acquire) =>
        {
            report.complete = false;
            report.swept = false;
            Ok(report)
        }
        Err(e) => Err(e),
    };
    if let Ok(report) = &mut result {
        report.unfinished |= skipped.get();
        report.complete &= !history_held.get();
    }
    let complete = matches!(&result, Ok(report) if report.complete);
    // Only the tick's token cancels a tick's waits, and that is no failure of the tick. A failure
    // of work admitted before the request still is.
    let ended_by = match &result {
        Err(StorageError::Cancelled) | Ok(_) => None,
        Err(e) => Some(e.code()),
    };
    shared.failure_log().end(complete, ended_by);
    result
}

fn sweep(
    db: &Database,
    shared: &SchedulerShared,
    batch_size: u64,
    position: &mut Option<Start>,
    skip: &dyn Fn(Skipped<'_>, &StorageError),
    report: &mut TickReport,
) -> Result<(), StorageError> {
    // Every maintenance acquisition passes the tick's token, so one still queued for the write lane
    // when a stop or a pause is asked for is cancelled promptly rather than blocking behind a
    // foreground writer. The token does not reach a transaction already acquired, which commits, rolls
    // back or fails as it would have; reclamation and pruning ask for the lane, with this token, once
    // per chunk.
    let cancel = &shared.token();
    // Set by a refusal that leaves a whole operation short, which no job's own entry stands for.
    let mut operation_refused = false;
    // Reclaimed ids are consumed on their own, ahead of the catalog walk, and released with their
    // reservation before the first batch is collected. Their list is not a batch, so a refusal
    // beside it is never met by resizing anything. They are `Dropping` rows too, so the walk reaches
    // them if this stops early.
    let reclaimed = match db.reclaim_failed_generations_controlled(cancel, Some(skip)) {
        Ok(ids) => ids,
        Err(e) if is_resource_refusal(&e) => {
            shared.left_undone(FailureSubject::Reclamation, &e, report);
            operation_refused = true;
            None
        }
        Err(e) => return Err(e),
    };
    let drove = drive_jobs(
        db,
        shared,
        batch_size,
        reclaimed.as_ref().map_or(&[], |ids| &ids.items),
        false,
        &mut 0,
        report,
    )?;
    drop(reclaimed);
    if drove == Drove::Stopped {
        return Ok(());
    }
    // A batch is held while its jobs run, so it can itself be what starves a step beside it. A refused
    // attempt is always recorded; the batch is then retried smaller from the same place. Capacity only
    // ever falls, so the retries are bounded by its logarithm.
    let mut capacity = db.due_batch_capacity();
    let origin = *position;
    // Where the first range this sweep had to leave undone begins; the next sweep starts there.
    let mut abandoned: Option<Option<Start>> = None;
    // From the origin to the end of the catalog, then, if that was mid-catalog, from the beginning
    // back to the origin.
    let wrapped = origin.map(|o| (None, Some(o)));
    for (mut cursor, until) in std::iter::once((origin, None)).chain(wrapped) {
        loop {
            *position = cursor;
            db.between_batches();
            if shared.interrupted() {
                return Ok(());
            }
            let mut resume = None;
            let batch = match db.due_job_batch(cursor, until, capacity, &mut resume, Some(skip)) {
                Ok(batch) => batch,
                Err(e) if is_resource_refusal(&e) => {
                    shared.left_undone(FailureSubject::Discovery, &e, report);
                    operation_refused = true;
                    if capacity > 1 {
                        capacity /= 2;
                        continue;
                    }
                    // Not even one job's id can be held: leave this range for the next sweep, which
                    // begins here, and go on to the rest.
                    abandoned.get_or_insert(cursor);
                    match resume {
                        Some(key) => cursor = Some(Start::After(key)),
                        None => break,
                    }
                    continue;
                }
                Err(e) => return Err(e),
            };
            let mut at = 0;
            let drove = drive_jobs(db, shared, batch_size, &batch.jobs, true, &mut at, report);
            let held = batch.jobs.len();
            let in_hand = batch.jobs.get(at).copied();
            // The list is freed, then its reservation is released, before the next batch is built.
            drop(batch);
            // Early exit: a stop, a pause or the wait they cancelled resumes at the job in hand. An
            // error of the store's passes it, so that one job's failing reads do not keep the jobs
            // behind it from running; it is met again when the sweep comes round.
            // Finding it is best effort: the sweep has already ended, so a lookup that fails keeps
            // the batch's own start and leaves the first error to be returned.
            if !matches!(drove, Ok(Drove::Done | Drove::Squeezed)) {
                let failed = drove.is_err() && !shared.interrupted();
                if let Some(start) =
                    in_hand.and_then(|job| db.catalog_start_of_job(job).ok().flatten())
                {
                    *position = Some(match start {
                        Start::At(key) if failed => Start::After(key),
                        start => start,
                    });
                }
            }
            match drove? {
                Drove::Stopped => return Ok(()),
                // Retry from the same place with fewer jobs held beside the one that did not fit.
                Drove::Squeezed => capacity = (held / 2).max(1),
                Drove::Done => match resume {
                    Some(key) => cursor = Some(Start::After(key)),
                    None => break,
                },
            }
        }
    }
    *position = abandoned.flatten();
    report.swept = abandoned.is_none();
    // Terminal `index_jobs` history pruning rides along on the same tick (its own cheap read-only
    // pre-check makes it free when the bound already holds). Not counted toward `progressed`.
    if !shared.interrupted() {
        match db.prune_index_job_history_controlled(cancel, Some(skip)) {
            Ok(_) => report.complete = report.swept && !operation_refused,
            Err(e) if is_resource_refusal(&e) => {
                shared.left_undone(FailureSubject::Pruning, &e, report);
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// How `drive_jobs` ended.
#[derive(PartialEq)]
enum Drove {
    /// Every job was run, or left refused or failed.
    Done,
    /// A stop or a pause was seen.
    Stopped,
    /// A job met a resource refusal while a batch of several was held; the caller retries with a
    /// smaller batch.
    Squeezed,
}

/// Runs each of `jobs` to completion, or to its first resource refusal or failure of its own, either
/// of which leaves that job for a later tick and moves on to the next. With `held_batch`, a resource refusal while several jobs are
/// held (their staging, a write limit that smaller staging would have met, or writer admission) ends
/// the run as `Squeezed` instead, since the held list may be what caused it.
fn drive_jobs(
    db: &Database,
    shared: &SchedulerShared,
    batch_size: u64,
    jobs: &[IndexJobId],
    held_batch: bool,
    at: &mut usize,
    report: &mut TickReport,
) -> Result<Drove, StorageError> {
    let cancel = shared.token();
    for (index, &job_id) in jobs.iter().enumerate() {
        // The job in hand, for a caller that must resume at it after an early exit.
        *at = index;
        loop {
            if shared.interrupted() {
                return Ok(Drove::Stopped);
            }
            report.progressed = true;
            shared.segments_started.fetch_add(1, Ordering::AcqRel);
            match db.run_index_job_segment_controlled(job_id, batch_size, &cancel) {
                Ok(SegmentOutcome::Progressed) => continue,
                Ok(SegmentOutcome::Completed | SegmentOutcome::NoOp) => break,
                Err(e) if held_batch && jobs.len() > 1 && is_resource_refusal(&e) => {
                    shared.left_undone(FailureSubject::Job(job_id), &e, report);
                    return Ok(Drove::Squeezed);
                }
                // This job stays as it was for a later tick; the next one gets its turn.
                Err(e) if is_resource_refusal(&e) || is_job_error(&e) => {
                    shared.left_undone(FailureSubject::Job(job_id), &e, report);
                    break;
                }
                Err(e) => return Err(e),
            }
        }
    }
    Ok(Drove::Done)
}

fn run_loop(db: &Database, shared: &SchedulerShared, config: SchedulerConfig) {
    let mut backoff = config.base_backoff;
    let mut position = None;
    loop {
        if shared.stop.load(Ordering::Acquire) {
            return;
        }
        let tick = match db.scheduler_gate().enter(shared.id, &shared.stop) {
            Entry::Exit => return,
            Entry::Paused => {
                shared.parks.fetch_add(1, Ordering::AcqRel);
                #[cfg(any(test, feature = "fault-injection"))]
                {
                    let hook = shared.park_hook.lock().unwrap().take();
                    if let Some(hook) = hook {
                        hook();
                    }
                }
                shared.wake.wait(PARKED);
                continue;
            }
            Entry::Run(tick) => tick,
        };
        *shared
            .current
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = tick.token().clone();
        // Test-only injected panic (default off) — exercises panic visibility via join()/state().
        if shared.panic_next_tick.load(Ordering::Acquire) {
            panic!("grax test: injected index-scheduler worker panic");
        }
        // Capture the durable-work watermark before scanning. A notification racing after this load
        // remains pending and cannot be reported complete by this tick; a later tick observes it.
        let observed_post_commit_wake = shared.notified_post_commit_wake.load(Ordering::Acquire);
        let result = run_tick(db, shared, config.batch_size, &mut position);
        let cut_short = tick.token().is_cancelled();
        // Ended before any wait: a pause must not wait for a backoff.
        drop(tick);
        match result {
            // A pause cut the tick short and nothing in it failed: no count, no change of backoff
            // and no completion.
            Ok(TickReport {
                unfinished: false,
                complete: false,
                ..
            }) if cut_short => {
                if shared.stop.load(Ordering::Acquire) {
                    return;
                }
                shared.interrupted_ticks.fetch_add(1, Ordering::AcqRel);
            }
            Ok(TickReport {
                unfinished: true, ..
            }) => {
                // Some step was refused or failed for one job: one failed tick, however many steps
                // were and however much else succeeded, and it never counts as idle or completes
                // the wake it observed.
                if shared.stop.load(Ordering::Acquire) {
                    return;
                }
                shared
                    .consecutive_failures
                    .failed(backoff >= config.max_backoff);
                shared.wake.wait(jittered(backoff));
                backoff = (backoff * 2).min(config.max_backoff);
            }
            Ok(TickReport {
                progressed, swept, ..
            }) => {
                // A sweep cut short by shutdown completed nothing, so it settles no earlier failure.
                if shared.stop.load(Ordering::Acquire) {
                    return;
                }
                shared.consecutive_failures.succeeded();
                backoff = config.base_backoff;
                if !progressed && swept {
                    // The complete sweep that began after `observed_post_commit_wake` found no work and
                    // no refusal. Publish that exact correlated watermark before the generic idle
                    // counter/condvar wait; spurious condition-variable returns therefore cannot
                    // advance completion.
                    shared
                        .completed_post_commit_wake
                        .fetch_max(observed_post_commit_wake, Ordering::AcqRel);
                    // Idle: nothing due. Record the park (test observability) and wait for a wake or
                    // the poll interval — never a hot loop.
                    shared.idle_waits.fetch_add(1, Ordering::AcqRel);
                    shared.wake.wait(config.poll_interval);
                }
                // Progress this tick: loop again immediately; more may remain and re-scanning is cheap.
            }
            Err(_) => {
                // A maintenance acquisition cancelled by shutdown surfaces as an error here; since
                // shutdown is requested (`stop` set), treat it as a clean exit — not a tick failure to
                // back off on (Slice 03). Any genuine error coinciding with shutdown is likewise moot.
                if shared.stop.load(Ordering::Acquire) {
                    return;
                }
                shared
                    .consecutive_failures
                    .failed(backoff >= config.max_backoff);
                shared.wake.wait(jittered(backoff));
                backoff = (backoff * 2).min(config.max_backoff);
            }
        }
    }
}

/// `backoff` plus up to 25% jitter, so many databases don't all retry in lockstep.
fn jittered(backoff: Duration) -> Duration {
    let jitter_frac = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0)
        % 1000) as f64
        / 1000.0
        * 0.25;
    backoff.mul_f64(1.0 + jitter_frac)
}

// The fault-injection seams (`spawn_failing_after_claim_for_test`, `trigger_worker_panic_for_test`)
// are `#[cfg(test)]`, so they exist ONLY in this crate's own unit-test build and cannot be reached by
// integration tests or downstream code (Slice 02 review, major 4). These two tests are therefore the
// only places they can be exercised, and must live here as unit tests rather than in
// `tests/index_scheduler.rs`.
#[cfg(test)]
mod phase5_tests {
    use super::*;
    use crate::kv::family::CfId;
    use crate::{FaultPlan, IndexReadProduct, IndexState};
    use grax_core::{LabelId, PropKeyId, Value};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use std::collections::BTreeMap;
    use std::time::Instant;

    /// Yielding busy-wait with a generous deadlock failsafe; a passing test satisfies `cond` in
    /// milliseconds, so correctness is the condition, never elapsed time.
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

    fn fast_config() -> SchedulerConfig {
        SchedulerConfig {
            batch_size: 4,
            poll_interval: Duration::from_millis(20),
            base_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(200),
        }
    }

    fn long_poll_config() -> SchedulerConfig {
        SchedulerConfig {
            batch_size: 4,
            poll_interval: Duration::from_secs(3600),
            base_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(200),
        }
    }

    /// A condition-variable notification without the protected `pending` predicate simulates a
    /// spurious wake. The waiter must re-enter the wait rather than returning as if durable work had
    /// been signalled; a real notification then releases it normally.
    #[test]
    fn wake_signal_rechecks_pending_after_spurious_condvar_return() {
        let signal = Arc::new(WakeSignal::new());
        let returned = Arc::new(AtomicBool::new(false));
        let waiter = {
            let signal = Arc::clone(&signal);
            let returned = Arc::clone(&returned);
            std::thread::spawn(move || {
                signal.wait(Duration::from_secs(30));
                returned.store(true, Ordering::Release);
            })
        };

        assert!(wait_until(|| signal.waiters.load(Ordering::Acquire) == 1));
        // `waiters` increments immediately before `wait_timeout`; taking `pending` proves the waiter
        // has completed the condition variable's atomic unlock-and-register step. Notify while holding
        // that mutex so the waiter cannot reacquire it until after this simulated spurious wake lands.
        let pending = signal.pending.lock().unwrap();
        signal.cv.notify_one();
        drop(pending);
        assert!(wait_until(|| {
            signal.condvar_returns.load(Ordering::Acquire) >= 1
        }));
        assert!(
            !returned.load(Ordering::Acquire),
            "a condvar return without pending work must not release the waiter"
        );
        assert!(wait_until(|| signal.waiters.load(Ordering::Acquire) == 1));

        signal.notify();
        waiter.join().unwrap();
        assert!(returned.load(Ordering::Acquire));
    }

    #[test]
    fn an_armed_start_fault_fires_once_and_leaves_nothing_held() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("armed-start").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
                .unwrap();
        let db = owned.handle();
        let held = db.governor().in_use();
        for fault in [SchedulerStartFault::Fail, SchedulerStartFault::Panic] {
            arm_scheduler_start_fault_for_test(fault);
            let started = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                IndexScheduler::spawn(db.clone()).map(drop)
            }));
            match (fault, started) {
                (SchedulerStartFault::Fail, Ok(Err(StorageError::Io(message)))) => {
                    assert!(message.contains("injected"), "{message}");
                }
                (SchedulerStartFault::Panic, Err(payload)) => assert_eq!(
                    payload.downcast_ref::<&str>(),
                    Some(&"injected scheduler start panic")
                ),
                (_, other) => panic!("{fault:?}: {other:?}"),
            }
            assert_eq!(db.governor().in_use(), held, "{fault:?}");
            IndexScheduler::spawn(db.clone())
                .unwrap_or_else(|error| panic!("{fault:?} a second start: {error}"))
                .close();
            assert_eq!(db.governor().in_use(), held, "{fault:?}");
        }
    }

    /// A failure *after* the singleton claim is taken (an injected thread-start failure) releases the
    /// claim and its reservation, so a subsequent normal spawn succeeds — fail-clean unwind.
    #[test]
    fn spawn_failure_after_claim_releases_singleton_claim() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("claim-release").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
                .unwrap();
        let db = owned.handle();

        let failed = IndexScheduler::spawn_failing_after_claim_for_test(db.clone(), fast_config());
        assert!(
            failed.is_err(),
            "the injected post-claim spawn failure must surface"
        );

        // If the claim (or its reservation) had leaked, this would be `SchedulerAlreadyRunning`.
        let s = IndexScheduler::spawn_with_config(db.clone(), fast_config()).unwrap();
        assert_eq!(s.state(), SchedulerState::Running);
        s.close();

        owned.close().unwrap();
    }

    /// An error that is not a resource refusal ends the tick, is returned, and leaves nothing
    /// reserved; a refusal is not mistaken for one.
    #[test]
    fn a_store_error_ends_the_tick() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("tick-store-error").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
                .unwrap();
        let db = owned.handle();
        seed_building_index(db, LabelId(1), PropKeyId(1), 3);
        db.arm_store_begin_write_failure_for_test();
        let shared = SchedulerShared::new();
        let report = run_tick(db, &shared, 4, &mut None);
        assert!(matches!(report, Err(StorageError::Io(_))));
        assert_eq!(db.governor().in_use_by(MemoryOwner::JobStaging), 0);
        assert!(!is_resource_refusal(&StorageError::Cancelled));
    }

    /// A store that keeps one terminal job, with the faults of `plan`.
    fn faulted(tag: &str, plan: &FaultPlan) -> OwnedTemporaryDatabase<Arc<Database>> {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let limits = crate::WriteLimits {
            max_index_job_history: 1,
            ..Default::default()
        };
        OwnedTemporaryDatabase::create(&authority, |path| {
            let memory = crate::MemoryConfig::default();
            Database::create_with_fault_plan_and_config_for_test(path, plan.clone(), limits, memory)
                .map(Arc::new)
        })
        .unwrap()
    }

    /// Runs one tick whose next commit applies and then fails, and asserts that the tick reports
    /// that commit's cause as it is, not a partial completion, with the commit in place.
    fn tick_reports_the_cause(db: &Database, plan: &FaultPlan) {
        let seq = db.commit_seq().unwrap();
        plan.arm_after_commit_failure();
        let report = run_tick(db, &SchedulerShared::new(), 4, &mut None);
        assert!(
            matches!(&report, Err(StorageError::Io(cause)) if cause.contains("after the commit")),
            "{:?}",
            report.map(|_| ())
        );
        assert_eq!(db.commit_seq().unwrap(), seq + 1);
        assert_eq!(db.governor().in_use_by(MemoryOwner::JobStaging), 0);
    }

    /// Runs the build of one node's index to its end, which two segments of this size always reach.
    fn run_to_end(db: &Database, job: IndexJobId) {
        let ended = (0..2)
            .any(|_| db.run_index_job_segment(job, 100).unwrap() != SegmentOutcome::Progressed);
        assert!(ended, "job {job:?} did not end");
    }

    #[test]
    fn a_reclamation_commit_with_an_unknown_outcome_ends_the_tick_with_its_cause() {
        let plan = FaultPlan::new();
        let owned = faulted("tick-reclaim-unknown", &plan);
        let db = owned.handle();
        let props = BTreeMap::from([(PropKeyId(1), Value::Map(Default::default()))]);
        db.create_node(vec![LabelId(1)], props).unwrap();
        let job = db.create_index(LabelId(1), PropKeyId(1)).unwrap();
        run_to_end(db, job);

        tick_reports_the_cause(db, &plan);
    }

    #[test]
    fn a_pruning_commit_with_an_unknown_outcome_ends_the_tick_with_its_cause() {
        let plan = FaultPlan::new();
        let owned = faulted("tick-prune-unknown", &plan);
        let db = owned.handle();
        for label in [LabelId(1), LabelId(2)] {
            let props = BTreeMap::from([(PropKeyId(1), Value::Int(1))]);
            db.create_node(vec![label], props).unwrap();
            let job = db.create_index(label, PropKeyId(1)).unwrap();
            run_to_end(db, job);
        }

        tick_reports_the_cause(db, &plan);
    }

    /// Under a deadline: a lane kept by the work before this fails the test, not hangs it.
    fn lane_is_free(db: &Database) {
        let ten_seconds = grax_core::Deadline::after(Duration::from_secs(10));
        let cancel = CancellationToken::new();
        let free = db.begin_write_controlled(&cancel, Some(ten_seconds));
        free.expect("the lane is held").rollback();
    }

    /// Two records above the bound under a limit of one deletion a chunk: `arm` runs between the
    /// two chunks, and the tick's result is returned with one record deleted and nothing staged.
    fn tick_stopped_at_the_second_chunk(
        tag: &str,
        arm: impl FnOnce(&Database, &FaultPlan) + Send + 'static,
    ) -> Result<TickReport, StorageError> {
        let plan = FaultPlan::new();
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let limits = crate::WriteLimits {
            max_index_job_history: 0,
            max_write_mutations: 1,
            ..Default::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let memory = crate::MemoryConfig::default();
            Database::create_with_fault_plan_and_config_for_test(path, plan.clone(), limits, memory)
        })
        .unwrap();
        let db = owned.handle();
        for id in [1, 2] {
            let record = crate::JobRecord {
                kind: crate::JobKind::Create,
                index_id: crate::IndexId(1),
                generation: crate::Generation(1),
                label: LabelId(1),
                prop: PropKeyId(1),
                status: crate::JobStatus::Removed,
                error: None,
                progress: None,
            };
            let w = db.begin_write().unwrap();
            w.set_index_job(IndexJobId(id), &record).unwrap();
            w.commit().unwrap();
        }
        let armed = plan.clone();
        db.arm_prune_gap_hook_at_for_test(1, move |db| {
            lane_is_free(db);
            arm(db, &armed);
        });

        let report = run_tick(db, &SchedulerShared::new(), 4, &mut None);

        let read = db.snapshot_read().unwrap();
        assert!(read.index_job(1).unwrap().is_none() && read.index_job(2).unwrap().is_some());
        assert_eq!(db.governor().in_use_by(MemoryOwner::JobStaging), 0);
        report
    }

    #[test]
    fn a_refusal_after_a_pruned_chunk_is_a_refused_tick() {
        let report = tick_stopped_at_the_second_chunk("tick-chunk-refused", |db, _| {
            db.refuse_next_maintenance_admission_for_test();
        });
        assert!(report.unwrap().unfinished);
    }

    #[test]
    fn a_failure_after_a_pruned_chunk_ends_the_tick_with_its_cause() {
        let report = tick_stopped_at_the_second_chunk("tick-chunk-fault", |_, plan| {
            plan.arm_next_commit_failure();
        });
        assert!(
            matches!(report, Err(StorageError::Io(_))),
            "{:?}",
            report.map(|_| ())
        );
    }

    /// An index over one node whose value cannot be encoded, built until it fails: its generation
    /// is then there for reclamation, which takes four writes.
    fn failed_backfill(db: &Database, label: u32) -> (u32, u32) {
        let props = BTreeMap::from([(PropKeyId(1), Value::Map(Default::default()))]);
        db.create_node(vec![LabelId(label)], props).unwrap();
        let job = db.create_index(LabelId(label), PropKeyId(1)).unwrap();
        run_to_end(db, job);
        let read = db.snapshot_read().unwrap();
        let (index, generation) = read.index_definition(label, 1).unwrap().unwrap();
        (index.get(), generation.get())
    }

    /// Three failed generations under a limit that admits two to the first chunk of their
    /// reclamation and leaves one for the second. `arm` runs between the two.
    fn two_chunks(
        tag: &str,
        arm: impl FnOnce(&Database, &FaultPlan) + Send + 'static,
    ) -> (OwnedTemporaryDatabase<Arc<Database>>, [(u32, u32); 3]) {
        let plan = FaultPlan::new();
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let limits = crate::WriteLimits {
            max_write_mutations: 11,
            ..Default::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let memory = crate::MemoryConfig::default();
            Database::create_with_fault_plan_and_config_for_test(path, plan.clone(), limits, memory)
                .map(Arc::new)
        })
        .unwrap();
        let generations = [1, 2, 3].map(|label| failed_backfill(owned.handle(), label));
        let armed = plan.clone();
        owned
            .handle()
            .arm_reclaim_gap_hook_at_for_test(1, move |db| {
                lane_is_free(db);
                arm(db, &armed);
            });
        (owned, generations)
    }

    /// What is left of each generation: its row's state and the status of the job the row names,
    /// or nothing once its cleanup removed the row.
    fn left_of(
        db: &Database,
        generations: [(u32, u32); 3],
    ) -> [Option<(IndexState, crate::JobStatus)>; 3] {
        let read = db.snapshot_read().unwrap();
        generations.map(|(index, generation)| {
            let row = read.index_catalog(index, generation).unwrap()?;
            let job = read.index_job(row.job_id.unwrap().get()).unwrap();
            Some((row.state, job.unwrap().status))
        })
    }

    /// The statuses of the cleanup jobs, which follow the three builds' ids.
    fn cleanup_statuses(db: &Database) -> Vec<crate::JobStatus> {
        let read = db.snapshot_read().unwrap();
        (3..=5)
            .filter_map(|id| read.index_job(id).unwrap())
            .map(|job| {
                assert_eq!(job.kind, crate::JobKind::Drop);
                job.status
            })
            .collect()
    }

    const UNTOUCHED: Option<(IndexState, crate::JobStatus)> =
        Some((IndexState::Failed, crate::JobStatus::Failed));
    /// Retired by reclamation, and its cleanup not yet run.
    const RETIRED: Option<(IndexState, crate::JobStatus)> =
        Some((IndexState::Dropping, crate::JobStatus::Dropping));

    #[test]
    fn a_refusal_after_a_reclaimed_chunk_is_a_refused_tick_that_drives_its_cleanups() {
        let (owned, generations) = two_chunks("tick-reclaim-refused", |db, _| {
            db.refuse_next_maintenance_admission_for_test();
        });
        let db = owned.handle();

        let report = run_tick(db, &SchedulerShared::new(), 4, &mut None).unwrap();

        assert!(report.unfinished && report.progressed);
        assert_eq!(left_of(db, generations), [None, None, UNTOUCHED]);
        assert_eq!(cleanup_statuses(db), [crate::JobStatus::Removed; 2]);
        assert_eq!(db.governor().in_use_by(MemoryOwner::JobStaging), 0);
    }

    #[test]
    fn a_failure_after_a_reclaimed_chunk_ends_the_tick_with_its_cause() {
        let (owned, generations) = two_chunks("tick-reclaim-fault", |_, plan| {
            plan.arm_next_commit_failure_with_payload("planted at the second chunk");
        });
        let db = owned.handle();

        let report = run_tick(db, &SchedulerShared::new(), 4, &mut None);

        assert!(
            matches!(&report, Err(StorageError::Io(cause)) if cause.contains("planted at the second chunk")),
            "{:?}",
            report.map(|_| ())
        );
        assert_eq!(left_of(db, generations), [RETIRED, RETIRED, UNTOUCHED]);
        assert_eq!(db.governor().in_use_by(MemoryOwner::JobStaging), 0);
    }

    /// Asks the worker of `shared` to stop, as [`IndexScheduler::begin_shutdown`] does.
    fn request_stop(shared: &SchedulerShared, db: &Database) {
        shared.request_stop(db.scheduler_gate());
    }

    /// The worker loop on a thread of its own, asked to stop on drop if the test has not joined it.
    /// It has thirty seconds from the request to end, after any wait [`Worker::joined`] made for it.
    /// A worker that never ends is left running, and the store's files may then stay behind.
    struct Worker {
        db: Arc<Database>,
        shared: Arc<SchedulerShared>,
        thread: Option<std::thread::JoinHandle<()>>,
    }

    impl Worker {
        fn spawn(
            db: &Arc<Database>,
            shared: Arc<SchedulerShared>,
            config: SchedulerConfig,
        ) -> Self {
            let db_for_stop = db.clone();
            let (db, theirs) = (db.clone(), shared.clone());
            let thread = std::thread::spawn(move || run_loop(&db, &theirs, config));
            Self {
                db: db_for_stop,
                shared,
                thread: Some(thread),
            }
        }

        /// Waits for the worker to end and joins it. It asks for no stop itself: the test, or what
        /// it armed, has. A worker that does not end is left to `drop`.
        fn joined(mut self) {
            if let Err(why) = self.end() {
                panic!("{why}");
            }
        }

        fn end(&mut self) -> Result<(), &'static str> {
            let deadline = Instant::now() + Duration::from_secs(30);
            while self
                .thread
                .as_ref()
                .is_some_and(|thread| !thread.is_finished())
            {
                if Instant::now() >= deadline {
                    return Err("the worker did not end within the bound");
                }
                std::thread::yield_now();
            }
            match self.thread.take().map(std::thread::JoinHandle::join) {
                Some(Err(_)) => Err("the worker panicked"),
                _ => Ok(()),
            }
        }
    }

    impl Drop for Worker {
        fn drop(&mut self) {
            if self.thread.is_none() {
                return;
            }
            request_stop(&self.shared, &self.db);
            if let Err(why) = self.end() {
                // A second panic while unwinding would abort the whole test process.
                if std::thread::panicking() {
                    eprintln!("{why}");
                } else {
                    panic!("{why}");
                }
            }
        }
    }

    const HOUR: Duration = Duration::from_secs(3600);

    #[test]
    fn a_shutdown_between_reclaimed_chunks_ends_the_worker_without_a_failure() {
        let shared = Arc::new(SchedulerShared::new());
        let theirs = shared.clone();
        let (owned, generations) = two_chunks("tick-reclaim-shutdown", move |db, _| {
            request_stop(&theirs, db)
        });
        let db = owned.handle();
        let config = SchedulerConfig {
            batch_size: 4,
            poll_interval: HOUR,
            base_backoff: HOUR,
            max_backoff: HOUR,
        };

        Worker::spawn(db, shared.clone(), config).joined();

        assert_eq!(shared.consecutive_failures.load(Ordering::Acquire), 0);
        assert_eq!(shared.failure_log().report().ended_by, None);
        assert_eq!(left_of(db, generations), [RETIRED, RETIRED, UNTOUCHED]);
        assert_eq!(shared.segments_started.load(Ordering::Acquire), 0);
        assert_eq!(db.governor().in_use_by(MemoryOwner::JobStaging), 0);
    }

    /// A store with one failed generation whose retirement does not fit its write limits.
    fn oversized_failed_generation(tag: &str) -> OwnedTemporaryDatabase<Arc<Database>> {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let limits = crate::WriteLimits {
            max_write_bytes: 4096,
            ..Default::default()
        };
        OwnedTemporaryDatabase::create(&authority, |path| {
            let db = Database::create(path)?;
            let (index, generation) = failed_backfill(&db, 1);
            let mut row = db
                .snapshot_read()?
                .index_catalog(index, generation)?
                .unwrap();
            // Retiring the generation writes this text again, which alone is over the limit.
            row.error = Some("x".repeat(8192));
            let w = db.begin_write()?;
            w.set_index_catalog(crate::IndexId(index), crate::Generation(generation), &row)?;
            w.commit()?;
            drop(db);
            Database::open_with_limits(path, limits).map(Arc::new)
        })
        .unwrap()
    }

    /// A store with a failed generation to reclaim, a build to run and a finished job's record to
    /// prune, keeping no history.
    fn work_for_every_step(tag: &str) -> OwnedTemporaryDatabase<Arc<Database>> {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let limits = crate::WriteLimits {
            max_index_job_history: 0,
            ..Default::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits).map(Arc::new)
        })
        .unwrap();
        let db = owned.handle();
        failed_backfill(db, 1);
        run_to_end(db, pending(db, 2, 1));
        pending(db, 3, 1);
        owned
    }

    /// Every read the maintenance tick makes of the families it passes over damaged rows of is
    /// failed in turn: the tick ends there with that error, commits nothing more and keeps what it
    /// had reported.
    #[test]
    fn a_failed_engine_read_ends_the_sweep_wherever_it_happens() {
        use crate::kv::family::CfId;
        use crate::kv::read_fault;
        let planted: [fn() -> StorageError; 2] = [
            || StorageError::Corrupt("planted read failure".to_owned()),
            || StorageError::Io("planted read failure".to_owned()),
        ];
        let families = [
            CfId::IndexCatalog,
            CfId::IndexJobs,
            CfId::IndexByDefinition,
            CfId::Meta,
        ];
        for (family, error) in families.into_iter().flat_map(|f| planted.map(|e| (f, e))) {
            let mut failed = 0;
            for skip in 0.. {
                let owned = work_for_every_step("tick-read-failure");
                let db = owned.handle();
                let shared = SchedulerShared::new();
                let earlier = job_failure(IndexJobId(999), ErrorCode::Corruption, 1);
                {
                    let mut log = shared.failure_log();
                    log.begin();
                    log.record(earlier.subject, earlier.code);
                    log.end(false, None);
                }
                let committed = std::rc::Rc::new(Cell::new(None));
                let (at_failure, theirs) = (committed.clone(), db.clone());
                read_fault::arm(family, skip, error(), move || {
                    at_failure.set(Some(theirs.commit_seq().unwrap()));
                });

                let result = run_tick(db, &shared, 4, &mut None);

                read_fault::disarm();
                let Some(at_failure) = committed.get() else {
                    result.unwrap();
                    break;
                };
                let at = format!("{family:?} read {skip}: {}", error());
                let returned = result.err().map(|e| e.to_string());
                assert_eq!(returned, Some(error().to_string()), "{at}");
                assert_eq!(db.commit_seq().unwrap(), at_failure, "{at}");
                let report = report_of(&shared);
                assert_eq!(report.entries, [earlier], "{at}");
                assert_eq!(report.ended_by, Some(error().code()), "{at}");
                failed += 1;
            }
            assert!(failed > 0, "{family:?} was never read");
        }
    }

    /// A store with default limits, which keeps finished jobs' records.
    fn plain(tag: &str) -> OwnedTemporaryDatabase<Arc<Database>> {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
            .unwrap()
    }

    /// An engine error ends the tick, but the next one starts after the job whose read failed, so a
    /// read that keeps failing does not keep the job behind it from running.
    #[test]
    fn a_job_whose_reads_keep_failing_does_not_starve_the_job_behind_it() {
        use crate::kv::read_fault;
        let owned = plain("tick-starved");
        let db = owned.handle();
        let built = pending(db, 4, 1);
        run_to_end(db, built);
        // Only a cleanup reads the property index, and this one is ahead of the build in the catalog.
        let cleanup = db.drop_index(LabelId(4), PropKeyId(1)).unwrap();
        let behind = pending(db, 5, 1);
        let planted = || StorageError::Corrupt("planted checksum mismatch".to_owned());
        let shared = SchedulerShared::new();
        let mut position = None;

        for tick in 1..=2 {
            read_fault::arm(CfId::PropIndex, 0, planted(), || {});
            let result = run_tick(db, &shared, 4, &mut position);
            read_fault::disarm();
            let returned = result.err().map(|e| e.to_string());
            assert_eq!(returned, Some(planted().to_string()), "tick {tick}");
        }

        assert_eq!(job_status(db, behind), Some(crate::JobStatus::Online));
        assert_eq!(job_status(db, cleanup), Some(crate::JobStatus::Dropping));
        // The failed job is met again once it can be read.
        run_tick(db, &shared, 4, &mut position).unwrap();
        assert_eq!(job_status(db, cleanup), Some(crate::JobStatus::Removed));
    }

    /// A node read that fails in the engine is the store's error: the build does not fail over it.
    #[test]
    fn an_engine_error_reading_a_node_leaves_the_build_building() {
        use crate::kv::read_fault;
        let owned = plain("tick-node-read");
        let db = owned.handle();
        let job = pending(db, 4, 1);
        let planted: [fn() -> StorageError; 2] = [
            || StorageError::Corrupt("planted checksum mismatch".to_owned()),
            || StorageError::Io("planted read failure".to_owned()),
        ];
        for error in planted {
            read_fault::arm(CfId::Nodes, 0, error(), || {});
            let result = db.run_index_job_segment(job, 4);
            read_fault::disarm();
            let returned = result.err().map(|e| e.to_string());
            assert_eq!(returned, Some(error().to_string()));
            assert_eq!(job_status(db, job), Some(crate::JobStatus::Building));
        }
    }

    #[test]
    fn a_tick_that_holds_pruning_drops_no_earlier_entry() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("tick-prune-held").unwrap(),
        );
        let shared = SchedulerShared::new();
        let mut earlier = None;
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let db = Database::create(path)?;
            let job = pending(&db, 1, 1);
            let record = break_job(&db, job);
            run_tick(&db, &shared, 4, &mut None)?;
            earlier = Some(job_failure(job, ErrorCode::Corruption, 1));
            assert_eq!(report_of(&shared).entries, [earlier.unwrap()]);
            // Repaired and finished outside the scheduler, so that pruning has a record to delete.
            set_record(&db, job, &record);
            run_to_end(&db, job);
            drop(db);
            {
                let options = rocksdb::Options::default();
                let families = rocksdb::DB::list_cf(&options, path).unwrap();
                let raw = rocksdb::DB::open_cf(&options, path, &families).unwrap();
                let catalog = raw.cf_handle("index_catalog").unwrap();
                raw.put_cf(&catalog, [0, 0, 0, 9, 0, 0, 0, 9], [0xff])
                    .unwrap();
            }
            let limits = crate::WriteLimits {
                max_index_job_history: 0,
                ..Default::default()
            };
            Database::open_with_limits(path, limits).map(Arc::new)
        })
        .unwrap();
        let db = owned.handle();

        let report = run_tick(db, &shared, 4, &mut None).unwrap();

        assert!(report.unfinished && !report.complete);
        let row = FailureSubject::CatalogRow(RowKey::of(&[0, 0, 0, 9, 0, 0, 0, 9]));
        let held = failure(row, ErrorCode::CodecError, 1);
        assert_eq!(report_of(&shared).entries, [earlier.unwrap(), held]);
    }

    #[test]
    fn a_reported_generation_stays_while_reclamation_is_refused() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("tick-generation-kept").unwrap(),
        );
        let mut made = (0, 0);
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let db = Database::create(path)?;
            made = failed_backfill(&db, 1);
            drop(db);
            let options = rocksdb::Options::default();
            let families = rocksdb::DB::list_cf(&options, path).unwrap();
            let raw = rocksdb::DB::open_cf(&options, path, &families).unwrap();
            {
                let definitions = raw.cf_handle("index_by_definition").unwrap();
                let key = [1u32.to_be_bytes(), 1u32.to_be_bytes()].concat();
                raw.put_cf(&definitions, key, [1, 2, 3]).unwrap();
            }
            drop(raw);
            Database::open(path).map(Arc::new)
        })
        .unwrap();
        let db = owned.handle();
        let shared = SchedulerShared::new();
        let kept = failure(
            FailureSubject::Generation {
                index: crate::IndexId(made.0),
                generation: crate::Generation(made.1),
            },
            ErrorCode::CodecError,
            1,
        );
        run_tick(db, &shared, 4, &mut None).unwrap();
        assert_eq!(report_of(&shared).entries, [kept]);
        db.refuse_next_maintenance_admission_for_test();

        run_tick(db, &shared, 4, &mut None).unwrap();

        let refused = failure(FailureSubject::Reclamation, ErrorCode::ResourceLimit, 1);
        assert_eq!(report_of(&shared).entries, [kept, refused]);
    }

    #[test]
    fn an_oversized_generation_is_reported_although_a_later_failure_ends_the_call() {
        let plan = FaultPlan::new();
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("tick-oversized-then-fault").unwrap(),
        );
        let limits = crate::WriteLimits {
            max_write_bytes: 4096,
            ..Default::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let memory = crate::MemoryConfig::default();
            Database::create_with_fault_plan_and_config_for_test(path, plan.clone(), limits, memory)
                .map(Arc::new)
        })
        .unwrap();
        let db = owned.handle();
        let (index, generation) = failed_backfill(db, 1);
        failed_backfill(db, 2);
        let mut row = db
            .snapshot_read()
            .unwrap()
            .index_catalog(index, generation)
            .unwrap()
            .unwrap();
        // The longest text the limit admits for the row alone: retiring the generation writes
        // the row again along with other records, which is then over the limit.
        let admitted = (0..4096).rev().any(|length| {
            row.error = Some("x".repeat(length));
            let w = db.begin_write().unwrap();
            let (index, generation) = (crate::IndexId(index), crate::Generation(generation));
            w.set_index_catalog(index, generation, &row).is_ok() && w.commit().is_ok()
        });
        assert!(admitted);
        lane_is_free(db);
        let shared = SchedulerShared::new();
        plan.arm_next_commit_failure_with_payload("planted after the refusal");

        let result = run_tick(db, &shared, 4, &mut None);

        assert!(matches!(result, Err(StorageError::Io(_))));
        let report = report_of(&shared);
        let refused = failure(FailureSubject::Reclamation, ErrorCode::WriteTooLarge, 1);
        assert_eq!(report.entries, [refused]);
        assert_eq!(report.ended_by, Some(ErrorCode::IoError));
    }

    /// The wait grows with each refused tick, up to its maximum, and work made between ticks is
    /// still done.
    #[test]
    fn the_wait_of_refused_ticks_doubles_up_to_its_maximum() {
        let owned = oversized_failed_generation("tick-backoff");
        let db = owned.handle();
        let shared = Arc::new(SchedulerShared::new());
        let config = SchedulerConfig {
            batch_size: 4,
            poll_interval: HOUR,
            base_backoff: HOUR,
            max_backoff: 4 * HOUR,
        };
        let worker = Worker::spawn(db, shared.clone(), config);
        let mut cleanup = None;

        for (refused, base) in [(1, HOUR), (2, 2 * HOUR), (3, 4 * HOUR), (4, 4 * HOUR)] {
            assert!(wait_until(|| {
                shared.consecutive_failures.load(Ordering::Acquire) == refused
                    && shared.wake.waiters.load(Ordering::Acquire) == 1
            }));
            let observed = shared.consecutive_failures.observe();
            assert_eq!(observed.backoff_at_ceiling, base == config.max_backoff);
            let asked = *shared.wake.asked.lock().unwrap();
            assert!(
                base <= asked && asked <= base + base / 4,
                "wait {refused} was {asked:?}"
            );
            match cleanup {
                None => {
                    lane_is_free(db);
                    db.create_index(LabelId(2), PropKeyId(1)).unwrap();
                    lane_is_free(db);
                    cleanup = Some(db.drop_index(LabelId(2), PropKeyId(1)).unwrap());
                }
                Some(job) => {
                    let read = db.snapshot_read().unwrap();
                    let record = read.index_job(job.get()).unwrap().unwrap();
                    assert_eq!(record.status, crate::JobStatus::Removed);
                }
            }
            shared.wake.notify();
        }

        request_stop(&shared, db);
        worker.joined();
    }

    /// The wait after a tick that ends in an error grows the same way as after a refused one.
    #[test]
    fn the_wait_of_failed_ticks_doubles_up_to_its_maximum() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("tick-failed-backoff").unwrap(),
        );
        let plan = FaultPlan::new();
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_fault_plan_for_test(path, plan.clone()).map(Arc::new)
        })
        .unwrap();
        let db = owned.handle();
        let job = pending(db, 1, 3);
        lane_is_free(db);
        let seq = db.commit_seq().unwrap();
        plan.arm_intermittent_commit_failure();
        let shared = Arc::new(SchedulerShared::new());
        let config = SchedulerConfig {
            batch_size: 4,
            poll_interval: HOUR,
            base_backoff: HOUR,
            max_backoff: 4 * HOUR,
        };
        let worker = Worker::spawn(db, shared.clone(), config);

        for (failed, base) in [(1, HOUR), (2, 2 * HOUR), (3, 4 * HOUR), (4, 4 * HOUR)] {
            assert!(wait_until(|| {
                shared.consecutive_failures.load(Ordering::Acquire) == failed
                    && shared.wake.waiters.load(Ordering::Acquire) == 1
            }));
            let observed = shared.consecutive_failures.observe();
            assert_eq!(observed.backoff_at_ceiling, base == config.max_backoff);
            let asked = *shared.wake.asked.lock().unwrap();
            assert!(
                base <= asked && asked <= base + base / 4,
                "wait {failed} was {asked:?}"
            );
            // Each tick started one segment, whose commit the armed fault fails.
            assert_eq!(shared.segments_started.load(Ordering::Acquire), failed);
            if failed < 4 {
                shared.wake.notify();
            }
        }

        request_stop(&shared, db);
        worker.joined();

        assert_eq!(db.commit_seq().unwrap(), seq);
        let read = db.snapshot_read().unwrap();
        let record = read.index_job(job.get()).unwrap().unwrap();
        assert_eq!(record.status, crate::JobStatus::Building);
        let row = read
            .index_catalog(record.index_id.get(), record.generation.get())
            .unwrap()
            .unwrap();
        assert_eq!(row.state, IndexState::Building);
    }

    /// Any number of wakes that arrive while the worker is busy are one pending wake: it sweeps
    /// once more for all of them and then waits.
    #[test]
    fn wakes_during_a_tick_leave_one_pending_wake() {
        let owned = open_store("wake-coalesce");
        let db = owned.handle();
        pending(db, 1, 3);
        db.arm_segment_gate_for_test();
        let shared = Arc::new(SchedulerShared::new());
        let config = SchedulerConfig {
            batch_size: 4,
            poll_interval: HOUR,
            base_backoff: HOUR,
            max_backoff: HOUR,
        };
        let worker = Worker::spawn(db, shared.clone(), config);
        // Declared after the worker, so it opens the barrier first on every exit path.
        let _open = OpenGate(db);
        assert!(wait_until(|| db.segment_gate_arrivals_for_test() >= 1));

        for _ in 0..64 {
            shared.wake.notify();
        }
        db.release_segment_gate_for_test();

        // The worker counts itself a waiter while it holds `pending`, and lets go of the lock only
        // by waiting. So a waiter seen while this thread holds the lock is waiting, and can take
        // no further step until the lock is dropped: the figures read under it cannot move. With a
        // wake still pending the worker would not have begun to wait.
        let mut parked = None;
        assert!(wait_until(|| {
            let pending = shared.wake.pending.lock().unwrap();
            if shared.wake.waiters.load(Ordering::Acquire) == 1 {
                parked = Some((
                    u64::from(*pending),
                    shared.idle_waits.load(Ordering::Acquire),
                    shared.segments_started.load(Ordering::Acquire),
                    shared.consecutive_failures.load(Ordering::Acquire),
                ));
            }
            parked.is_some()
        }));
        // Asserted with the lock dropped: a failure while holding it would poison it for the stop.
        // Of the two idle waits, the first consumed the pending wake at once and the second is the
        // one seen here. No wake is left.
        assert_eq!(
            parked,
            Some((0, 2, 1, 0)),
            "(pending, idle, segments, failures)"
        );

        request_stop(&shared, db);
        worker.joined();
    }

    #[test]
    fn a_pruning_the_write_limit_refuses_is_a_refused_tick() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("tick-prune-limit").unwrap(),
        );
        // No mutation at all, so not even one record can go.
        let limits = crate::WriteLimits {
            max_index_job_history: 0,
            max_write_mutations: 0,
            ..Default::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let db = Database::create(path)?;
            let record = crate::JobRecord {
                kind: crate::JobKind::Create,
                index_id: crate::IndexId(1),
                generation: crate::Generation(1),
                label: LabelId(1),
                prop: PropKeyId(1),
                status: crate::JobStatus::Removed,
                error: None,
                progress: None,
            };
            let w = db.begin_write()?;
            w.set_index_job(IndexJobId(1), &record)?;
            w.commit()?;
            drop(db);
            Database::open_with_limits(path, limits).map(Arc::new)
        })
        .unwrap();
        let db = owned.handle();
        let state = || (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
        let before = state();

        let report = run_tick(db, &SchedulerShared::new(), 4, &mut None).unwrap();

        assert!(report.unfinished && !report.progressed);
        assert!(state() == before, "something was committed");
        assert_eq!(db.governor().in_use_by(MemoryOwner::JobStaging), 0);
    }

    /// The classifier reads the outer variant only. A partial completion is never a refusal to it:
    /// the maintenance calls the scheduler makes return the raw cause.
    #[test]
    fn only_an_unwrapped_resource_or_write_limit_error_is_a_refusal() {
        let resource = || {
            StorageError::Resource(grax_core::ResourceLimit {
                owner: MemoryOwner::JobStaging,
                requested: 4,
                in_use: 4,
                cap: 4,
            })
        };
        let too_large = StorageError::WriteTooLarge {
            reason: "mutations".to_owned(),
        };

        assert!(is_resource_refusal(&resource()));
        assert!(is_resource_refusal(&too_large));
        for other in [
            StorageError::Io("io".to_owned()),
            StorageError::Corrupt("corrupt".to_owned()),
            StorageError::NoSpace,
            StorageError::Cancelled,
            StorageError::PartialCompletion {
                done: crate::MaintenanceProgress::Pruned(1),
                outcome: crate::CommitOutcome::Definite,
                cause: Box::new(resource()),
            },
        ] {
            assert!(!is_resource_refusal(&other), "{other:?}");
        }
    }

    /// A refusal to admit pruning is a tolerated step of an otherwise ordinary tick: the tick returns
    /// `Ok` with the refusal flagged (an error would look the same from outside the loop), changes
    /// nothing, and in the loop is one failed tick that neither idles nor completes the wake it
    /// observed; the next tick prunes, completes that wake and resets the count.
    #[test]
    fn a_refused_pruning_admission_is_one_failed_tick_and_pruning_succeeds_on_retry() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("tick-prune-refused").unwrap(),
        );
        let limits = crate::WriteLimits {
            max_index_job_history: 1,
            ..Default::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits).map(Arc::new)
        })
        .unwrap();
        let db = owned.handle();
        let config = SchedulerConfig {
            batch_size: 4,
            poll_interval: Duration::from_secs(3600),
            base_backoff: Duration::from_secs(3600),
            max_backoff: Duration::from_secs(3600),
        };
        let jobs: Vec<_> = [LabelId(1), LabelId(2)]
            .into_iter()
            .map(|label| {
                db.create_node(vec![label], BTreeMap::from([(PropKeyId(1), Value::Int(1))]))
                    .unwrap();
                let job = db.create_index(label, PropKeyId(1)).unwrap();
                while db.run_index_job_segment(job, 100).unwrap() == SegmentOutcome::Progressed {}
                job
            })
            .collect();
        let present = |job: IndexJobId| {
            let read = db.snapshot_read().unwrap();
            read.index_job(job.get()).unwrap().is_some()
        };
        assert!(present(jobs[0]) && present(jobs[1]));
        let state = || (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
        let before = state();

        // The tick itself: `Ok`, refusal flagged, nothing started, nothing changed.
        db.refuse_next_maintenance_admission_for_test();
        let shared = SchedulerShared::new();
        let report = run_tick(db, &shared, 4, &mut None).unwrap();
        assert!(report.unfinished && !report.progressed);
        assert_eq!(state(), before);
        let refused = failure(FailureSubject::Pruning, ErrorCode::ResourceLimit, 1);
        assert_eq!(report_of(&shared).entries, [refused]);

        // The loop: with nothing else due, the first tick's only step is the refused pruning.
        db.refuse_next_maintenance_admission_for_test();
        let s = IndexScheduler::spawn_with_config(db.clone(), config).unwrap();
        assert!(wait_until(|| s.consecutive_failures() == 1));
        // The base delay is the ceiling here, so the first failed tick is already at it.
        assert!(s.observation().backoff_at_ceiling);
        // A second refused tick, now with a wake noted before it: it must not be completed.
        s.note_post_commit_wake_for_test(7);
        db.refuse_next_maintenance_admission_for_test();
        s.wake();
        assert!(wait_until(|| s.consecutive_failures() == 2));
        assert_eq!((s.idle_waits(), s.completed_post_commit_wake()), (0, 0));
        assert_eq!(s.segments_started(), 0);
        assert_eq!(state(), before);
        assert!(present(jobs[0]) && present(jobs[1]));

        s.wake();
        assert!(wait_until(|| s.completed_post_commit_wake() == 7));
        assert_eq!(s.observation(), SchedulerObservation::default());
        assert!(!present(jobs[0]) && present(jobs[1]));
        s.begin_shutdown();
        s.join().unwrap();
    }

    /// A discovery batch reserves exactly its ids: one id's bytes suffice, one byte fewer is the
    /// governor's typed refusal naming the request, and nothing changes either way.
    #[test]
    fn a_batch_reservation_is_exact_and_a_refusal_changes_nothing() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("batch-boundary").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
                .unwrap();
        let db = owned.handle();
        seed_building_index(db, LabelId(1), PropKeyId(1), 1);
        let gov = db.governor();
        let (rows, seq, start) = (
            db.store_rows_for_test().unwrap(),
            db.commit_seq().unwrap(),
            gov.in_use(),
        );
        let size = size_of::<IndexJobId>();
        for (free, fits) in [(size, true), (size - 1, false)] {
            let squeeze = gov
                .try_reserve(MemoryOwner::Query, gov.cap() - gov.in_use() - free)
                .unwrap();
            let mut resume = None;
            match db.due_job_batch(None, None, 1, &mut resume, None) {
                Ok(batch) => assert!(fits && batch.jobs.len() == 1 && resume.is_none()),
                Err(StorageError::Resource(limit)) => {
                    assert!(!fits);
                    assert_eq!(
                        (limit.owner, limit.requested),
                        (MemoryOwner::JobStaging, size)
                    );
                }
                Err(other) => panic!("{other:?}"),
            }
            drop(squeeze);
            assert_eq!(gov.in_use(), start);
            assert_eq!(
                (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap()),
                (rows.clone(), seq)
            );
        }
    }

    /// A catalog key that is not eight bytes is a typed corruption, not a position to continue from.
    #[test]
    fn a_malformed_catalog_key_is_refused_while_discovering() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("batch-bad-key").unwrap(),
        );
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            drop(Database::create(path)?);
            let row = (crate::CfId::IndexCatalog, vec![1, 2, 3], Vec::new());
            crate::kv::plant_rows_for_test(path, &[row]);
            Database::open(path).map(Arc::new)
        })
        .unwrap();
        let result = owned.handle().due_job_batch(None, None, 4, &mut None, None);
        assert!(matches!(result, Err(StorageError::Corrupt(_))));
        assert_eq!(
            owned.handle().governor().in_use_by(MemoryOwner::JobStaging),
            0
        );
    }

    /// Opens the in-segment barrier when dropped, so a failed assertion never leaves a worker parked.
    struct OpenGate<'a>(&'a Database);

    impl Drop for OpenGate<'_> {
        fn drop(&mut self) {
            self.0.release_segment_gate_for_test();
        }
    }

    fn drive(db: &Database, job: IndexJobId, batch: u64) {
        while db.run_index_job_segment(job, batch).unwrap() == SegmentOutcome::Progressed {}
    }

    /// Where a sweep resumes to attempt `job` again, worked out from its persisted record.
    fn row_of(db: &Database, job: IndexJobId) -> Start {
        let record = db.snapshot_read().unwrap().index_job(job.get()).unwrap();
        let record = record.unwrap();
        Start::At(crate::tables::k_gen(
            record.index_id.get(),
            record.generation.get(),
        ))
    }

    /// Two pending builds, the first (`long`) over long keys that a tight write limit refuses and the
    /// second (`short`) over small ints, seeded under default limits and reopened under `limits`.
    fn long_and_short(
        tag: &str,
        limits: crate::WriteLimits,
    ) -> (OwnedTemporaryDatabase<Arc<Database>>, [IndexJobId; 2]) {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let mut jobs = Vec::new();
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let db = Database::create(path)?;
            for (label, long) in [(1, true), (2, false)] {
                for i in 0..3i64 {
                    let value = if long {
                        Value::Str(format!("{i}{}", "k".repeat(2000)))
                    } else {
                        Value::Int(i)
                    };
                    db.create_node(
                        vec![LabelId(label)],
                        BTreeMap::from([(PropKeyId(1), value)]),
                    )?;
                }
                jobs.push(db.create_index(LabelId(label), PropKeyId(1))?);
            }
            drop(db);
            Database::open_with_limits(path, limits).map(Arc::new)
        })
        .unwrap();
        (owned, jobs.try_into().unwrap())
    }

    /// A sweep stopped inside a job resumes at that job, goes on to rows added meanwhile, then wraps
    /// round to attempt the refused job it began behind; the rows are those of the same work done
    /// without the interruption.
    #[test]
    fn a_stopped_sweep_resumes_at_the_job_in_hand_and_wraps_to_the_refused_job() {
        let tight = || crate::WriteLimits {
            max_write_bytes: 1500,
            ..Default::default()
        };
        let extra = |db: &Database| {
            let props = BTreeMap::from([(PropKeyId(1), Value::Int(0))]);
            db.create_node(vec![LabelId(3)], props).unwrap();
            db.create_index(LabelId(3), PropKeyId(1)).unwrap()
        };
        let (reference, [_, short]) = long_and_short("sweep-ref", tight());
        drive(reference.handle(), short, 1);
        let added = extra(reference.handle());
        drive(reference.handle(), added, 1);

        let (owned, [long, short]) = long_and_short("sweep-early", tight());
        let db = owned.handle();
        db.set_due_batch_capacity_for_test(1);
        db.arm_segment_gate_for_test();
        let (shared, mut position) = (SchedulerShared::new(), None);
        let first = std::thread::scope(|scope| {
            let _open = OpenGate(db);
            let worker = scope.spawn(|| run_tick(db, &shared, 1, &mut position));
            // The first job is refused at the barrier's first arrival; the second is held in a segment.
            assert!(wait_until(|| db.segment_gate_arrivals_for_test() >= 1));
            db.pass_segment_gate_for_test();
            assert!(wait_until(|| db.segment_gate_arrivals_for_test() >= 2));
            shared.stop.store(true, Ordering::Release);
            db.release_segment_gate_for_test();
            worker.join().unwrap().unwrap()
        });
        assert!(first.progressed && first.unfinished && !first.swept);
        assert_eq!(position, Some(row_of(db, short)));

        // Rows added while the position is carried are found ahead of it.
        let added = extra(db);
        shared.stop.store(false, Ordering::Release);
        let second = run_tick(db, &shared, 1, &mut position).unwrap();
        assert!(second.progressed && second.unfinished && second.swept);
        assert_eq!(position, None);
        let status = |job: IndexJobId| {
            let record = db.snapshot_read().unwrap().index_job(job.get()).unwrap();
            record.unwrap().status
        };
        assert_eq!(status(short), crate::JobStatus::Online);
        assert_eq!(status(added), crate::JobStatus::Online);
        assert_eq!(status(long), crate::JobStatus::Building);
        // Two stores differ only in the identity each was created with.
        let rows = |db: &Database| {
            let mut rows = db.store_rows_for_test().unwrap();
            for (_, family) in rows.iter_mut() {
                family.retain(|(key, _)| key != b"uuid");
            }
            rows
        };
        assert_eq!(rows(db), rows(reference.handle()));
    }

    /// When dropped, opens the barrier between discovery batches, first asking the sweep to stop if
    /// the test is failing, so a parked worker that is let go does not run on to the end.
    struct OpenBatchGate<'a>(&'a Database, &'a SchedulerShared);

    impl Drop for OpenBatchGate<'_> {
        fn drop(&mut self) {
            if std::thread::panicking() {
                self.1.stop.store(true, Ordering::Release);
            }
            self.0.release_batch_gate_for_test();
        }
    }

    /// The most batches any sweep in these tests collects.
    const MOST_BATCHES: u64 = 32;

    /// One sweep with the barrier between batches armed: `at(n)` runs while the scheduler is parked
    /// before its n-th batch, holding neither a snapshot nor the write lane, and the scheduler is
    /// then let through that park only. A sweep that has not ended after `MOST_BATCHES` is a failure.
    fn gated_tick(
        db: &Database,
        shared: &SchedulerShared,
        position: &mut Option<Start>,
        mut at: impl FnMut(u64),
    ) -> Result<TickReport, StorageError> {
        db.arm_batch_gate_for_test();
        std::thread::scope(|scope| {
            let _open = OpenBatchGate(db, shared);
            let worker = scope.spawn(|| run_tick(db, shared, 4, position));
            for n in 1..=MOST_BATCHES {
                assert!(wait_until(
                    || db.batch_gate_arrivals_for_test() >= n || worker.is_finished()
                ));
                if worker.is_finished() {
                    break;
                }
                at(n);
                db.pass_batch_gate_for_test();
            }
            assert!(
                worker.is_finished() || wait_until(|| worker.is_finished()),
                "the sweep did not end within {MOST_BATCHES} batches"
            );
            worker.join().unwrap()
        })
    }

    fn open_store(tag: &str) -> OwnedTemporaryDatabase<Arc<Database>> {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
            .unwrap()
    }

    /// A pending build over one small int per node, on a label of its own.
    fn pending(db: &Database, label: u32, nodes: i64) -> IndexJobId {
        for i in 0..nodes {
            let props = BTreeMap::from([(PropKeyId(1), Value::Int(i))]);
            db.create_node(vec![LabelId(label)], props).unwrap();
        }
        db.create_index(LabelId(label), PropKeyId(1)).unwrap()
    }

    fn online(db: &Database, jobs: &[IndexJobId]) -> Vec<usize> {
        let read = db.snapshot_read().unwrap();
        (0..jobs.len())
            .filter(|i| {
                let record = read.index_job(jobs[*i].get()).unwrap();
                record.is_some_and(|r| r.status == crate::JobStatus::Online)
            })
            .collect()
    }

    /// Rows that hold no due job still advance the position: stopped before the third batch of one
    /// row each, it stands after the second row; the resumed sweep reaches the pending build last.
    #[test]
    fn batches_with_no_due_job_advance_the_position() {
        let owned = open_store("sweep-empty");
        let db = owned.handle();
        let mut jobs: Vec<_> = (1..=4).map(|label| pending(db, label, 1)).collect();
        jobs.iter().for_each(|job| drive(db, *job, 4));
        jobs.push(pending(db, 5, 1));
        let rows = db.store_rows_for_test().unwrap();
        let catalog = rows.iter().find(|(family, _)| *family == "index_catalog");
        let keys: Vec<Vec<u8>> = catalog.unwrap().1.iter().map(|(k, _)| k.clone()).collect();
        assert_eq!(keys.len(), 5);
        db.set_due_batch_capacity_for_test(1);
        let (shared, mut position) = (SchedulerShared::new(), None);
        let first = gated_tick(db, &shared, &mut position, |n| {
            if n == 3 {
                shared.stop.store(true, Ordering::Release);
            }
        })
        .unwrap();
        assert!(!first.progressed && !first.swept);
        assert_eq!(
            position,
            Some(Start::After(keys[1].clone().try_into().unwrap()))
        );
        assert_eq!(db.due_batches_for_test(), 2);
        shared.stop.store(false, Ordering::Release);
        let second = run_tick(db, &shared, 4, &mut position).unwrap();
        assert!(second.progressed && second.swept && !second.unfinished);
        assert_eq!((online(db, &jobs).len(), position), (5, None));
    }

    /// A range that cannot hold even one job's id is left for the next sweep, which begins there;
    /// the sweep goes on to the jobs after it and round to the ones before it, and the sweep after
    /// that finishes the abandoned one.
    #[test]
    fn an_abandoned_range_is_where_the_next_sweep_begins() {
        let owned = open_store("sweep-abandon");
        let db = owned.handle();
        let jobs: Vec<_> = (1..=3).map(|label| pending(db, label, 1)).collect();
        db.set_due_batch_capacity_for_test(1);
        let origin = row_of(db, jobs[1]);
        let (shared, mut position) = (SchedulerShared::new(), Some(origin));
        let gov = db.governor();
        let mut held = None;
        let first = gated_tick(db, &shared, &mut position, |n| match n {
            1 => held = Some(gov.try_reserve(MemoryOwner::Query, gov.cap() - gov.in_use() - 3)),
            2 => held = None,
            _ => {}
        })
        .unwrap();
        assert!(first.unfinished && first.progressed && !first.swept);
        assert_eq!(position, Some(origin));
        assert_eq!(online(db, &jobs), [0, 2]);
        let refused = failure(FailureSubject::Discovery, ErrorCode::ResourceLimit, 1);
        assert_eq!(report_of(&shared).entries, [refused]);
        let second = run_tick(db, &shared, 4, &mut position).unwrap();
        assert!(second.swept && !second.unfinished);
        assert_eq!((online(db, &jobs).len(), position), (3, None));
    }

    /// A pause or a stop that cancels a job's wait for the write lane is no fault of the job's: the
    /// next sweep begins at it.
    #[test]
    fn a_cancelled_wait_leaves_the_position_at_the_job_in_hand() {
        let owned = open_store("sweep-cancelled-wait");
        let db = owned.handle();
        let job = pending(db, 1, 1);
        pending(db, 2, 1);
        let held = db.begin_write().unwrap();
        let (shared, mut position) = (SchedulerShared::new(), None);
        let result = std::thread::scope(|scope| {
            let worker = scope.spawn(|| run_tick(db, &shared, 4, &mut position));
            let queued = wait_until(|| db.write_gate_waiters().maintenance);
            // Cancelled whether or not it was seen queued, so that the worker ends.
            shared.token().cancel();
            let result = worker.join().unwrap();
            assert!(queued, "the segment never queued for the lane");
            result
        });
        held.rollback();

        // A cancelled wait ends the tick short and is no error of its own.
        assert!(!result.unwrap().swept);
        assert_eq!(position, Some(row_of(db, job)));
    }

    /// A stop cancels the same wait, and then it is the tick's error: nothing turns a shutdown
    /// into a tick that ended well.
    #[test]
    fn a_wait_cancelled_by_a_stop_stays_cancelled() {
        let owned = open_store("sweep-stopped-wait");
        let db = owned.handle();
        pending(db, 1, 1);
        let held = db.begin_write().unwrap();
        let shared = SchedulerShared::new();
        let result = std::thread::scope(|scope| {
            let worker = scope.spawn(|| run_tick(db, &shared, 4, &mut None));
            let queued = wait_until(|| db.write_gate_waiters().maintenance);
            shared.stop.store(true, Ordering::Release);
            shared.token().cancel();
            let ended = wait_until(|| worker.is_finished());
            // Frees a worker the cancellation did not, so that the failure is an assertion.
            held.rollback();
            let result = worker.join().unwrap();
            assert!(queued, "the segment never queued for the lane");
            assert!(ended, "the cancelled wait never ended");
            result
        });
        assert!(matches!(result, Err(StorageError::Cancelled)));
    }

    /// An error at the second job of a batch of several, after the first finished, leaves the
    /// position just after the second; the next sweep runs the third, comes round to the second, and
    /// does not run the first again.
    #[test]
    fn an_error_inside_a_batch_of_several_passes_over_the_job_that_failed() {
        let owned = open_store("sweep-batch-error");
        let db = owned.handle();
        let jobs: Vec<_> = (1..=3).map(|label| pending(db, label, 3)).collect();
        db.arm_segment_gate_for_test();
        let (shared, mut position) = (SchedulerShared::new(), None);
        let first = std::thread::scope(|scope| {
            let _open = OpenGate(db);
            let worker = scope.spawn(|| run_tick(db, &shared, 4, &mut position));
            assert!(wait_until(|| db.segment_gate_arrivals_for_test() >= 1));
            db.arm_store_begin_write_failure_for_test();
            db.release_segment_gate_for_test();
            worker.join().unwrap()
        });
        assert!(matches!(first, Err(StorageError::Io(_))));
        let Start::At(key) = row_of(db, jobs[1]) else {
            panic!("a job's row is a position to start at");
        };
        // Not at it: a read of its own that keeps failing would then end every tick before the
        // jobs behind it.
        assert_eq!(position, Some(Start::After(key)));
        assert_eq!(online(db, &jobs), [0]);
        let commits = db.commit_seq().unwrap();
        let second = run_tick(db, &shared, 4, &mut position).unwrap();
        assert!(second.swept && !second.unfinished);
        assert_eq!((online(db, &jobs).len(), position), (3, None));
        // Two segments, one for each job still pending: the first was not run again.
        assert_eq!(db.commit_seq().unwrap(), commits + 2);
    }

    /// The order a sweep visits rows in from a position, with the row it names deleted or due, and
    /// from the end of the catalog, observed one row at a time.
    #[test]
    fn a_sweep_visits_the_suffix_then_wraps_for_every_kind_of_position() {
        // `Some` positions: the deleted row, after the deleted row, after a due row, after the last.
        for (case, expected) in [
            (0, [1, 2, 0]),
            (1, [1, 2, 0]),
            (2, [2, 0, 1]),
            (3, [0, 1, 2]),
        ] {
            let owned = open_store("sweep-order");
            let db = owned.handle();
            let w = pending(db, 1, 1);
            let x = pending(db, 2, 1);
            let (y, z) = (pending(db, 3, 1), pending(db, 4, 1));
            let at = |job| row_of(db, job);
            let gone = at(x);
            drive(db, x, 4);
            drive(db, db.drop_index(LabelId(2), PropKeyId(1)).unwrap(), 4);
            let key = |start: Start| match start {
                Start::At(k) | Start::After(k) => k,
            };
            let mut position = Some(match case {
                0 => gone,
                1 => Start::After(key(gone)),
                2 => Start::After(key(at(y))),
                _ => Start::After(key(at(z))),
            });
            db.set_due_batch_capacity_for_test(1);
            let (shared, jobs) = (SchedulerShared::new(), [w, y, z]);
            let mut order: Vec<usize> = Vec::new();
            let mut note = |db: &Database| {
                for i in online(db, &jobs) {
                    if !order.contains(&i) {
                        order.push(i);
                    }
                }
            };
            let report = gated_tick(db, &shared, &mut position, |_| note(db)).unwrap();
            note(db);
            assert!(report.swept && report.progressed && !report.unfinished);
            assert_eq!((order, position), (expected.to_vec(), None), "case {case}");
        }
    }

    /// Generic idle ticks (including an explicit wake with no durable work) cannot advance the
    /// post-commit completion watermark. A real index-registration wake advances it only after the
    /// scheduler drains that work and completes a later no-work scan.
    #[test]
    fn post_commit_wake_completion_ignores_uncorrelated_idle_ticks() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("wake-completion").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
                .unwrap();
        let db = owned.handle();
        let scheduler = IndexScheduler::spawn_with_config(db.clone(), long_poll_config()).unwrap();

        assert!(wait_until(|| scheduler.idle_waits() >= 1));
        let idle_before_manual_wake = scheduler.idle_waits();
        scheduler.wake();
        assert!(wait_until(
            || scheduler.idle_waits() > idle_before_manual_wake
        ));
        assert_eq!(
            scheduler.completed_post_commit_wake(),
            0,
            "an uncorrelated idle tick must not impersonate post-commit completion"
        );

        let before_wakes = db.post_commit_wake_count();
        scheduler.create_index(LabelId(1), PropKeyId(1)).unwrap();
        let index_wake = db.post_commit_wake_count();
        assert_eq!(index_wake, before_wakes + 1);
        assert!(
            wait_until(|| scheduler.completed_post_commit_wake() >= index_wake),
            "the exact index-registration wake must eventually be reported fully drained"
        );

        scheduler.close();
        owned.close().unwrap();
    }

    /// A worker panic is recorded as the terminal state *by the worker itself* (via `ExitGuard`),
    /// visible through `state()` before any `join()` (major 3); `join()` then surfaces it (never
    /// swallowed) and is idempotent; and the completed join releases the claim + reservation so a
    /// fresh scheduler starts on the same live backend — without dropping the panicked handle first
    /// (blocker 2).
    #[test]
    fn worker_panic_is_visible_via_state_join_and_releases_resources() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("panic").unwrap());
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
                .unwrap();
        let db = owned.handle();
        let s = IndexScheduler::spawn_with_config(db.clone(), long_poll_config()).unwrap();

        // Park the worker, then arm its next tick to panic.
        assert!(wait_until(|| s.idle_waits() >= 1));
        s.trigger_worker_panic_for_test();

        // The ExitGuard records `Panicked` as the worker unwinds — observable WITHOUT a join.
        assert!(
            wait_until(|| s.state() == SchedulerState::Panicked),
            "a worker panic must be recorded in state() by the worker itself, before any join()"
        );

        // join() surfaces the panic (not swallowed) and is idempotent.
        assert!(s.join().is_err(), "join must report the worker panic");
        assert_eq!(s.state(), SchedulerState::Panicked);
        assert!(
            s.join().is_err(),
            "join is idempotent and keeps reporting the panic"
        );

        // The completed join already released the claim + reservation, so a fresh scheduler starts on
        // the same live backend even though the panicked `s` is still in scope.
        let s2 = IndexScheduler::spawn_with_config(db.clone(), fast_config()).unwrap();
        assert_eq!(s2.state(), SchedulerState::Running);
        s2.close();

        drop(s); // idempotent: handle already taken; nothing more to release
        owned.close().unwrap();
    }

    /// Seed a `(label, prop)` `Building` index over `n` encodable rows and return its ids. No
    /// scheduler is started, so the generation stays `Building` until a caller drives it.
    fn seed_building_index(db: &Database, label: LabelId, prop: PropKeyId, n: u64) -> (u32, u32) {
        for i in 0..n {
            let mut props = BTreeMap::new();
            props.insert(prop, Value::Int(i as i64));
            db.create_node(vec![label], props).unwrap();
        }
        db.create_index(label, prop).unwrap();
        let (index_id, generation) = db
            .snapshot_read()
            .unwrap()
            .index_definition(label.get(), prop.get())
            .unwrap()
            .unwrap();
        (index_id.get(), generation.get())
    }

    /// `join()` is a true barrier: with the worker provably blocked *inside a real segment* (the
    /// in-segment test gate), many concurrent joiners are fanned out; NONE may return before the worker
    /// has actually terminated (`state() == Stopped`). The rejected non-barrier implementation let
    /// non-first callers return early while the worker was still running — which this catches
    /// deterministically, independent of timing.
    #[test]
    fn concurrent_join_is_a_barrier() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("join-barrier").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
                .unwrap();
        let db = owned.handle();
        let label = LabelId(1);
        let prop = PropKeyId(1);
        seed_building_index(db, label, prop, 8);

        // Block the worker inside a real, resource-holding segment: it is alive and has not exited.
        db.arm_segment_gate_for_test();
        let s =
            Arc::new(IndexScheduler::spawn_with_config(db.clone(), long_poll_config()).unwrap());
        assert!(
            wait_until(|| db.segment_gate_arrivals_for_test() >= 1),
            "the worker must be blocked inside a segment before we join"
        );
        s.begin_shutdown(); // requested while blocked, so the worker cannot exit yet

        let entered = Arc::new(AtomicU64::new(0));
        let returned_while_running = Arc::new(AtomicU64::new(0));
        let mut joiners = Vec::new();
        for _ in 0..8 {
            let s = s.clone();
            let entered = entered.clone();
            let bad = returned_while_running.clone();
            joiners.push(std::thread::spawn(move || {
                entered.fetch_add(1, Ordering::AcqRel);
                let r = s.join();
                // A true barrier only returns once the worker has terminated; the terminal state is
                // published before any joiner is let go.
                if s.state() != SchedulerState::Stopped {
                    bad.fetch_add(1, Ordering::AcqRel);
                }
                r
            }));
        }

        // Every joiner has entered join() (so any early-return is exercised) while the worker is still
        // blocked — only now do we release it.
        assert!(wait_until(|| entered.load(Ordering::Acquire) == 8));
        db.release_segment_gate_for_test();

        for h in joiners {
            assert!(
                h.join().unwrap().is_ok(),
                "every concurrent joiner must see the same clean terminal result"
            );
        }
        assert_eq!(
            returned_while_running.load(Ordering::Acquire),
            0,
            "no join() caller may return before the worker has actually terminated"
        );
        assert_eq!(s.state(), SchedulerState::Stopped);

        let s = Arc::try_unwrap(s)
            .ok()
            .expect("all joiner threads returned, so this is the last handle");
        drop(s);
        owned.close().unwrap();
    }

    /// Shutdown requested while a segment is genuinely in flight (held at the in-segment gate) finishes
    /// exactly that segment and starts no next one: the started-segment count stays 1, the interrupted
    /// generation holds consistent partial progress (1 committed entry, still `Building`), and a fresh
    /// scheduler resumes it to `Online`.
    #[test]
    fn shutdown_during_segment_finishes_it_but_starts_no_next() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("shutdown-mid-segment").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
                .unwrap();
        let db = owned.handle();
        let label = LabelId(1);
        let prop = PropKeyId(1);
        let (index_id, generation) = seed_building_index(db, label, prop, 16);

        // One entry per segment => the backfill needs many segments; a long poll keeps the periodic
        // tick out of the picture. Arm the gate BEFORE the worker starts so segment #1 blocks in flight.
        db.arm_segment_gate_for_test();
        let cfg = SchedulerConfig {
            batch_size: 1,
            poll_interval: Duration::from_secs(3600),
            base_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(200),
        };
        let s = IndexScheduler::spawn_with_config(db.clone(), cfg).unwrap();

        assert!(
            wait_until(|| db.segment_gate_arrivals_for_test() >= 1),
            "the worker must be blocked inside segment #1"
        );
        assert_eq!(s.segments_started(), 1, "exactly one segment is in flight");

        // Request shutdown while that segment is blocked, then release it.
        s.begin_shutdown();
        db.release_segment_gate_for_test();

        // The in-flight segment completes after release; the worker then observes stop and exits
        // without starting a second segment.
        s.join().expect("clean join even mid-backfill");
        assert_eq!(s.state(), SchedulerState::Stopped);
        assert_eq!(
            s.segments_started(),
            1,
            "shutdown mid-segment finishes that one segment but starts no next one"
        );

        // "Completes after release": that one segment durably committed exactly batch_size == 1 entry,
        // and the generation is still Building — consistent partial progress, never torn.
        {
            let view = db.snapshot_read().unwrap();
            assert_eq!(
                view.index_entry_count(index_id, generation).unwrap(),
                1,
                "the interrupted segment committed exactly one entry"
            );
            assert_eq!(
                view.index_catalog(index_id, generation)
                    .unwrap()
                    .unwrap()
                    .state,
                IndexState::Building
            );
        }

        // Resumable: a fresh scheduler (gate now disarmed) finishes the remaining backfill to Online.
        let s2 = IndexScheduler::spawn_with_config(db.clone(), fast_config()).unwrap();
        assert!(wait_until(|| db
            .snapshot_read()
            .unwrap()
            .index_catalog(index_id, generation)
            .unwrap()
            .map(|r| r.state == IndexState::Online)
            .unwrap_or(false)));
        assert_eq!(
            db.snapshot_read()
                .unwrap()
                .index_entry_count(index_id, generation)
                .unwrap(),
            16
        );
        s2.close();

        drop(s);
        owned.close().unwrap();
    }

    /// Slice 20.1 (S2): a maintenance continuation re-enters the shared `WriteGate` at the FIFO tail
    /// behind an already-waiting foreground writer — for BOTH a build and a drop cleanup. With
    /// segment #1 frozen in flight (holding the maintenance permit), a foreground writer queues behind
    /// it; on release the foreground is granted IMMEDIATELY after segment #1 (its grant sequence is
    /// exactly `seg1 + 1` — no barging), and the maintenance continuation (segment #2) re-enters
    /// afterwards. Exactly one bounded segment commits per acquisition. Observed hook-free-in-crate
    /// through the passive `write_gate_turns`/`write_gate_waiters` snapshots.
    #[test]
    fn maintenance_build_and_drop_continuations_reenter_tail_after_one_committed_segment() {
        let cfg = || SchedulerConfig {
            batch_size: 4,
            poll_interval: Duration::from_secs(3600),
            base_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(200),
        };

        // ---- BUILD: 5 rows at batch 4 => two build segments (4 + 1). ----
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("continuation-build").unwrap(),
            );
            let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                Database::create(path).map(Arc::new)
            })
            .unwrap();
            let db = owned.handle();
            let label = LabelId(1);
            let prop = PropKeyId(1);
            let (index_id, generation) = seed_building_index(db, label, prop, 5);

            // Freeze build segment #1 in flight: it has acquired the maintenance permit and blocks.
            db.arm_segment_gate_for_test();
            let s = IndexScheduler::spawn_with_config(db.clone(), cfg()).unwrap();
            assert!(
                wait_until(|| db.segment_gate_arrivals_for_test() >= 1),
                "build segment #1 must be blocked in flight, holding the maintenance permit"
            );
            let t1 = db.write_gate_turns();
            assert_eq!(
                t1.maintenance, 1,
                "exactly one maintenance grant so far (segment #1)"
            );
            let seg1_seq = t1
                .last_maintenance_seq
                .expect("segment #1 recorded a grant");

            // A foreground writer queues behind the held maintenance permit; on grant it PARKS,
            // holding the gate, so we can observe the durable state at exactly the segment boundary.
            let acq = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let rel = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let fg = {
                let db = db.clone();
                let acq = acq.clone();
                let rel = rel.clone();
                std::thread::spawn(move || {
                    let w = db.begin_write().unwrap();
                    acq.store(true, Ordering::Release);
                    while !rel.load(Ordering::Acquire) {
                        std::thread::yield_now();
                    }
                    w.commit().unwrap();
                })
            };
            assert!(
                wait_until(|| db.write_gate_waiters().foreground >= 1),
                "the foreground writer is queued behind the in-flight maintenance segment"
            );

            // Release segment #1: it commits exactly one bounded segment; FIFO grants the foreground
            // next, which parks holding the gate; the continuation segment #2 waits behind it.
            db.release_segment_gate_for_test();
            assert!(
                wait_until(|| acq.load(Ordering::Acquire)),
                "the foreground writer acquires and holds the gate"
            );

            // Durable segment-boundary proof: exactly one bounded segment (batch_size == 4 entries)
            // committed, still Building; the continuation has NOT been granted while the foreground
            // holds the gate.
            {
                let view = db.snapshot_read().unwrap();
                assert_eq!(
                    view.index_entry_count(index_id, generation).unwrap(),
                    4,
                    "exactly one bounded build segment committed (batch_size entries)"
                );
                assert_eq!(
                    view.index_catalog(index_id, generation)
                        .unwrap()
                        .unwrap()
                        .state,
                    IndexState::Building
                );
            }
            let t_mid = db.write_gate_turns();
            assert_eq!(
                t_mid.last_foreground_seq,
                Some(seg1_seq + 1),
                "the foreground writer is granted IMMEDIATELY after segment #1 — no barging"
            );
            assert_eq!(
                t_mid.maintenance, 1,
                "the continuation is not granted while the foreground writer holds the gate"
            );

            // Release the foreground writer: the continuation re-enters at the tail and finishes.
            rel.store(true, Ordering::Release);
            fg.join().unwrap();
            assert!(
                wait_until(|| db
                    .snapshot_read()
                    .unwrap()
                    .index_catalog(index_id, generation)
                    .unwrap()
                    .map(|r| r.state == IndexState::Online)
                    .unwrap_or(false)),
                "the build resumes to Online"
            );
            s.close();

            let t2 = db.write_gate_turns();
            assert!(
                t2.last_maintenance_seq > Some(seg1_seq + 1),
                "the maintenance continuation re-enters at the tail, after the foreground writer"
            );
            assert!(
                t2.maintenance >= 2,
                "at least one continuation segment committed"
            );
            assert_eq!(
                db.snapshot_read()
                    .unwrap()
                    .index_entry_count(index_id, generation)
                    .unwrap(),
                5
            );

            owned.close().unwrap();
        }

        // ---- DROP: build to Online, then a segmented cleanup with the same continuation shape. ----
        {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve("continuation-drop").unwrap(),
            );
            let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                Database::create(path).map(Arc::new)
            })
            .unwrap();
            let db = owned.handle();
            let label = LabelId(2);
            let prop = PropKeyId(2);
            let (index_id, generation) = seed_building_index(db, label, prop, 5);

            // Build to Online first.
            let s0 = IndexScheduler::spawn_with_config(db.clone(), cfg()).unwrap();
            assert!(
                wait_until(|| db
                    .snapshot_read()
                    .unwrap()
                    .index_catalog(index_id, generation)
                    .unwrap()
                    .map(|r| r.state == IndexState::Online)
                    .unwrap_or(false)),
                "the index builds to Online before we drop it"
            );
            s0.close();

            // Register the drop; its segmented cleanup will run maintenance segments.
            db.drop_index(label, prop).unwrap();
            let base = db.write_gate_turns();

            // Freeze drop segment #1 in flight.
            db.arm_segment_gate_for_test();
            let s = IndexScheduler::spawn_with_config(db.clone(), cfg()).unwrap();
            assert!(
                wait_until(|| db.segment_gate_arrivals_for_test() >= 1),
                "drop segment #1 must be blocked in flight, holding the maintenance permit"
            );
            let t1 = db.write_gate_turns();
            assert_eq!(
                t1.maintenance,
                base.maintenance + 1,
                "exactly one drop maintenance grant so far (segment #1)"
            );
            let seg1_seq = t1
                .last_maintenance_seq
                .expect("drop segment #1 recorded a grant");

            let dbf = db.clone();
            let acq = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let rel = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let fg = {
                let acq = acq.clone();
                let rel = rel.clone();
                std::thread::spawn(move || {
                    let w = dbf.begin_write().unwrap();
                    acq.store(true, Ordering::Release);
                    while !rel.load(Ordering::Acquire) {
                        std::thread::yield_now();
                    }
                    w.commit().unwrap();
                })
            };
            assert!(
                wait_until(|| db.write_gate_waiters().foreground >= 1),
                "the foreground writer is queued behind the in-flight drop segment"
            );

            db.release_segment_gate_for_test();
            assert!(
                wait_until(|| acq.load(Ordering::Acquire)),
                "the foreground writer acquires and holds the gate"
            );

            // Durable segment-boundary proof: exactly one bounded drop segment committed (4 of 5
            // entries removed), still Dropping; the continuation has NOT been granted while the
            // foreground holds the gate.
            {
                let view = db.snapshot_read().unwrap();
                assert_eq!(
                    view.index_entry_count(index_id, generation).unwrap(),
                    1,
                    "exactly one bounded drop segment committed (batch_size entries removed)"
                );
                assert_eq!(
                    view.index_catalog(index_id, generation)
                        .unwrap()
                        .unwrap()
                        .state,
                    IndexState::Dropping
                );
            }
            let t_mid = db.write_gate_turns();
            assert_eq!(
                t_mid.last_foreground_seq,
                Some(seg1_seq + 1),
                "the foreground writer is granted IMMEDIATELY after drop segment #1 — no barging"
            );
            assert_eq!(
                t_mid.maintenance,
                base.maintenance + 1,
                "the continuation is not granted while the foreground writer holds the gate"
            );

            rel.store(true, Ordering::Release);
            fg.join().unwrap();
            assert!(
                wait_until(|| db
                    .snapshot_read()
                    .unwrap()
                    .index_entry_count(index_id, generation)
                    .unwrap()
                    == 0),
                "the drop cleanup removes every physical entry"
            );
            s.close();

            let t2 = db.write_gate_turns();
            assert!(
                t2.last_maintenance_seq > Some(seg1_seq + 1),
                "the drop continuation re-enters at the tail, after the foreground writer"
            );

            owned.close().unwrap();
        }
    }

    fn set_record(db: &Database, job: IndexJobId, record: &crate::JobRecord) {
        let deadline = Some(grax_core::Deadline::after(Duration::from_secs(10)));
        let w = db.begin_write_controlled(&CancellationToken::new(), deadline);
        let w = w.expect("the lane is held");
        w.set_index_job(job, record).unwrap();
        w.commit().unwrap();
    }

    /// Points the job's record at a generation with no catalog row, so that every segment of it
    /// fails on its own data and writes nothing. Returns the record as it was.
    fn break_job(db: &Database, job: IndexJobId) -> crate::JobRecord {
        let read = db.snapshot_read().unwrap();
        let record = read.index_job(job.get()).unwrap().unwrap();
        drop(read);
        let mut broken = record.clone();
        broken.index_id = crate::IndexId(999);
        set_record(db, job, &broken);
        record
    }

    fn job_status(db: &Database, job: IndexJobId) -> Option<crate::JobStatus> {
        let read = db.snapshot_read().unwrap();
        read.index_job(job.get())
            .unwrap()
            .map(|record| record.status)
    }

    fn failure(subject: FailureSubject, code: ErrorCode, consecutive: u32) -> SchedulerFailure {
        SchedulerFailure {
            subject,
            code,
            consecutive,
        }
    }

    fn job_failure(job: IndexJobId, code: ErrorCode, consecutive: u32) -> SchedulerFailure {
        failure(FailureSubject::Job(job), code, consecutive)
    }

    fn report_of(shared: &SchedulerShared) -> SchedulerFailures {
        shared.failure_log().report()
    }

    /// A store with the faults of `plan` that keeps no terminal job once pruning runs.
    fn faulted_without_history(
        tag: &str,
        plan: &FaultPlan,
    ) -> OwnedTemporaryDatabase<Arc<Database>> {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let limits = crate::WriteLimits {
            max_index_job_history: 0,
            ..Default::default()
        };
        OwnedTemporaryDatabase::create(&authority, |path| {
            let memory = crate::MemoryConfig::default();
            Database::create_with_fault_plan_and_config_for_test(path, plan.clone(), limits, memory)
                .map(Arc::new)
        })
        .unwrap()
    }

    #[test]
    fn an_engine_failure_ends_the_sweep_and_keeps_what_was_reported() {
        use crate::FaultStatusKind::{Corruption, Incomplete, Io};
        let faults = [
            (
                Corruption,
                "Corruption: block checksum mismatch",
                ErrorCode::Corruption,
            ),
            (Io, "IO error: No space left on device", ErrorCode::IoError),
            (
                Incomplete,
                "Result incomplete: IO error: No space left on device",
                ErrorCode::IoError,
            ),
        ];
        for (kind, message, code) in faults {
            let plan = FaultPlan::new();
            let owned = faulted_without_history("tick-engine-failure", &plan);
            let db = owned.handle();
            let shared = SchedulerShared::new();
            let damaged = pending(db, 1, 1);
            let record = break_job(db, damaged);
            run_tick(db, &shared, 4, &mut None).unwrap();
            let earlier = [job_failure(damaged, ErrorCode::Corruption, 1)];
            assert_eq!(report_of(&shared).entries, earlier);
            // Finished outside the scheduler: a record pruning would now delete.
            set_record(db, damaged, &record);
            run_to_end(db, damaged);
            let (hit, behind) = (pending(db, 2, 1), pending(db, 3, 1));
            let started = shared.segments_started.load(Ordering::Acquire);
            plan.arm_next_commit_failure_with_status(kind, message);

            let result = run_tick(db, &shared, 4, &mut None);

            let error = result.err().expect("the tick did not end in the failure");
            assert!(!is_job_error(&error), "{error:?}");
            assert_eq!(error.code(), code, "{error:?}");
            let report = report_of(&shared);
            assert_eq!(report.entries, earlier, "{message}");
            assert_eq!(report.ended_by, Some(code));
            assert_eq!(shared.segments_started.load(Ordering::Acquire), started + 1);
            assert_eq!(job_status(db, hit), Some(crate::JobStatus::Building));
            assert_eq!(job_status(db, behind), Some(crate::JobStatus::Building));
            assert_eq!(job_status(db, damaged), Some(crate::JobStatus::Online));
        }
    }

    #[test]
    fn a_store_failure_in_a_segment_admitted_before_shutdown_is_still_reported() {
        let plan = FaultPlan::new();
        let owned = faulted_without_history("tick-failure-at-shutdown", &plan);
        let db = owned.handle();
        let job = pending(db, 1, 1);
        db.arm_segment_gate_for_test();
        let shared = Arc::new(SchedulerShared::new());
        let worker = Worker::spawn(db, shared.clone(), fast_config());
        // Declared after the worker, so that a failing assertion opens the gate before the join.
        let _open = OpenGate(db);
        assert!(wait_until(|| db.segment_gate_arrivals_for_test() >= 1));
        request_stop(&shared, db);
        plan.arm_next_commit_failure_with_status(
            crate::FaultStatusKind::Corruption,
            "Corruption: planted",
        );
        db.release_segment_gate_for_test();
        worker.joined();

        let report = report_of(&shared);
        assert_eq!(report.ended_by, Some(ErrorCode::Corruption));
        assert_eq!(report.entries, []);
        assert_eq!(shared.consecutive_failures.load(Ordering::Acquire), 0);
        assert_eq!(job_status(db, job), Some(crate::JobStatus::Building));
    }

    /// A tick cut short drops nothing, so a full report of repaired subjects must still take a new
    /// failure.
    #[test]
    fn a_new_failure_displaces_a_stale_entry_when_ticks_are_cut_short() {
        let plan = FaultPlan::new();
        let owned = faulted_without_history("tick-report-stale", &plan);
        let db = owned.handle();
        let shared = SchedulerShared::new();
        let broken: Vec<_> = (1..=16)
            .map(|label| {
                let job = pending(db, label, 1);
                (job, break_job(db, job))
            })
            .collect();
        run_tick(db, &shared, 4, &mut None).unwrap();
        let report = report_of(&shared);
        assert_eq!(report.entries.len(), 16);
        assert!(!report.truncated);
        for (job, record) in &broken {
            set_record(db, *job, record);
            run_to_end(db, *job);
        }
        let new = pending(db, 17, 1);
        break_job(db, new);
        pending(db, 18, 1);
        plan.arm_next_commit_failure_with_status(crate::FaultStatusKind::Io, "IO error: planted");

        assert!(run_tick(db, &shared, 4, &mut None).is_err());

        let report = report_of(&shared);
        let expected = job_failure(new, ErrorCode::Corruption, 1);
        assert!(report.entries.contains(&expected), "{report:?}");
        assert_eq!(report.entries.len(), 16);
        assert!(report.truncated);
        assert_eq!(report.ended_by, Some(ErrorCode::IoError));
    }

    #[test]
    fn the_report_drops_evicts_and_clears_only_as_far_as_a_tick_has_looked() {
        let job = |id| FailureSubject::Job(IndexJobId(id));
        let code = ErrorCode::CodecError;
        let subjects = |log: &FailureLog| {
            let mut ids: Vec<u32> = log
                .report()
                .entries
                .iter()
                .map(|f| match f.subject {
                    FailureSubject::Job(id) => id.get(),
                    other => panic!("{other:?}"),
                })
                .collect();
            ids.sort_unstable();
            ids
        };
        let mut log = FailureLog::default();
        log.begin();
        (0..16).for_each(|id| log.record(job(id), code));
        log.end(false, None);

        // All but job 7 are met again, so job 7 is the one met longest ago.
        log.begin();
        (0..16)
            .filter(|id| *id != 7)
            .for_each(|id| log.record(job(id), code));
        log.end(false, None);
        assert!(!log.report().truncated);

        // Jobs 0 to 2 are met; 100 takes the place of the oldest entry.
        log.begin();
        (0..3).for_each(|id| log.record(job(id), code));
        log.record(job(100), code);
        log.end(false, None);
        let kept: Vec<u32> = (0..16).filter(|id| *id != 7).chain([100]).collect();
        assert_eq!(subjects(&log), kept);
        assert!(log.report().truncated);

        // A complete tick drops what it did not meet, but it evicted none, so it clears the flag.
        log.begin();
        log.record(job(0), code);
        log.record(job(0), ErrorCode::Corruption);
        log.end(true, None);
        assert_eq!(
            log.report().entries,
            [failure(job(0), ErrorCode::Corruption, 4)]
        );
        assert!(!log.report().truncated);

        // Sixteen met this tick leave no place, and the complete tick that says so keeps the flag.
        log.begin();
        (0..17).for_each(|id| log.record(job(id), code));
        log.end(true, None);
        assert_eq!(subjects(&log), (0..16).collect::<Vec<_>>());
        assert!(log.report().truncated);
    }

    /// While reclamation is refused no tick is complete, so a repaired job's entry stays.
    #[test]
    fn a_refused_operation_is_reported_and_keeps_the_entries_it_did_not_meet() {
        let owned = oversized_failed_generation("tick-report-refused");
        let db = owned.handle();
        let shared = SchedulerShared::new();
        let damaged = pending(db, 2, 1);
        let record = break_job(db, damaged);
        let reclamation = |n| failure(FailureSubject::Reclamation, ErrorCode::WriteTooLarge, n);

        let first = run_tick(db, &shared, 4, &mut None).unwrap();
        set_record(db, damaged, &record);
        let second = run_tick(db, &shared, 4, &mut None).unwrap();

        assert!(first.unfinished && !first.complete);
        assert!(second.unfinished && !second.complete);
        assert_eq!(
            report_of(&shared).entries,
            [
                reclamation(2),
                job_failure(damaged, ErrorCode::Corruption, 1)
            ]
        );
    }

    /// The catalog row is read again inside the segment, after the walk has listed its job.
    #[test]
    fn a_catalog_row_that_cannot_be_read_in_a_segment_is_one_jobs_error() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("tick-revalidate").unwrap(),
        );
        let mut jobs = None;
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let db = Database::create(path)?;
            let (damaged, healthy) = (pending(&db, 1, 1), pending(&db, 2, 1));
            let record = db.snapshot_read()?.index_job(damaged.get())?.unwrap();
            let key = crate::tables::k_gen(record.index_id.get(), record.generation.get());
            jobs = Some([damaged, healthy]);
            drop(db);
            let row = (CfId::IndexCatalog, key.to_vec(), vec![0xff]);
            crate::kv::plant_rows_for_test(path, &[row]);
            Database::open(path).map(Arc::new)
        })
        .unwrap();
        let [damaged, healthy] = jobs.unwrap();
        let db = owned.handle();
        let shared = SchedulerShared::new();
        let mut report = TickReport {
            progressed: false,
            unfinished: false,
            complete: false,
            swept: false,
        };

        let jobs = [damaged, healthy];
        let drove = drive_jobs(db, &shared, 4, &jobs, false, &mut 0, &mut report).unwrap();

        assert!(drove == Drove::Done && report.unfinished);
        assert_eq!(
            report_of(&shared).entries,
            [job_failure(damaged, ErrorCode::CodecError, 1)]
        );
        assert_eq!(job_status(db, healthy), Some(crate::JobStatus::Online));
    }

    #[test]
    fn a_failing_job_backs_off_and_completes_once_repaired() {
        let owned = open_store("tick-job-backoff");
        let db = owned.handle();
        let job = pending(db, 1, 3);
        let record = break_job(db, job);
        let shared = Arc::new(SchedulerShared::new());
        shared.notified_post_commit_wake.store(7, Ordering::Release);
        let config = SchedulerConfig {
            batch_size: 4,
            poll_interval: HOUR,
            base_backoff: HOUR,
            max_backoff: 4 * HOUR,
        };
        let worker = Worker::spawn(db, shared.clone(), config);
        let parked_after = |failed: u64, idle: u64| {
            assert!(wait_until(|| {
                shared.consecutive_failures.load(Ordering::Acquire) == failed
                    && shared.idle_waits.load(Ordering::Acquire) == idle
                    && shared.wake.waiters.load(Ordering::Acquire) == 1
            }));
        };

        for (failed, base) in [(1, HOUR), (2, 2 * HOUR), (3, 4 * HOUR), (4, 4 * HOUR)] {
            parked_after(failed, 0);
            let asked = *shared.wake.asked.lock().unwrap();
            assert!(
                base <= asked && asked <= base + base / 4,
                "wait {failed} was {asked:?}"
            );
            assert_eq!(shared.completed_post_commit_wake.load(Ordering::Acquire), 0);
            let expected = job_failure(job, ErrorCode::Corruption, failed as u32);
            assert_eq!(report_of(&shared).entries, [expected]);
            if failed < 4 {
                shared.wake.notify();
            }
        }
        set_record(db, job, &record);
        shared.wake.notify();

        parked_after(0, 1);
        assert_eq!(shared.completed_post_commit_wake.load(Ordering::Acquire), 7);
        assert_eq!(report_of(&shared).entries, []);
        assert_eq!(job_status(db, job), Some(crate::JobStatus::Online));
        request_stop(&shared, db);
        worker.joined();
    }
}
