//! Backend-neutral fault-injection vocabulary. A `FaultPlan` is a live, `Clone`-able handle: a test
//! arms it after construction, and the selected implementation consumes it at its own create steps
//! (before the leaf is reserved, after it is reserved, after the engine has created the store, and
//! after the initialization commit is durable), around its commit, and at five points of a
//! maintenance run (once its write lane is held, once reads are closed, inside the run, between a
//! family's flush and its compaction, and just after its write lane is released), where a
//! maintenance report reads its figures, and at the result of each flush and compaction step.
//! Inactive by default. Its capabilities include a one-shot failure or process abort at a step of
//! the create (an abort publishes a marker file beside the target first, and is for a child process
//! only), a one-shot commit failure (with a caller-supplied payload, or with an engine-shaped
//! status the backend classifies as it would a real one), a one-shot failure reported after the
//! engine applied a write session's commit (not a partial sync, which is not modeled), a persistent
//! semantic no-space byte budget, a persistent intermittent commit failure, a persistent
//! blocked-commit barrier with both counter-poll and blocking-wait observation, a one-shot
//! named-thread commit panic, and a one-shot durability-stage panic, a one-shot hold of a
//! maintenance run at one of five points, a one-shot hold of a backup once it has the write lane,
//! a one-shot hold of a checkpoint just before the engine takes it, and persistent answers for
//! the figures of a maintenance report (a value, no value, or a failed reading), and a one-shot
//! failure of the Nth maintenance step of a kind, a one-shot panic of a step, and a one-shot stop
//! of a run right after the Nth step of a kind passed its check (by its token, or without one by
//! its limit), and a one-shot failure of the Nth listing of the live table files. Each capability landed alongside its own first real caller -- no unused
//! capability was ever added ahead of its consumer.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

/// The default injected error text when no caller-supplied payload is given.
const DEFAULT_COMMIT_FAILURE_PAYLOAD: &str =
    "injected commit-time write failure (neutral fault plan)";

/// The neutral statuses a test can inject at a commit. They name a kind of engine refusal and carry
/// no engine type; the backend decides what each becomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultStatusKind {
    Io,
    Corruption,
    Busy,
    TryAgain,
    Incomplete,
    /// A wait that ran out of time.
    TimedOut,
}

/// The neutral places of an engine call a test can report a status at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultSite {
    Commit,
    Write,
    Read,
    Measure,
    Checkpoint,
    LogSync,
    Flush,
    Compaction,
}

/// Where a close can be made to panic: just before its log sync, its flush request, or its wait
/// for background work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseFaultPoint {
    SyncLog,
    FlushMemtables,
    WaitBackground,
}

/// A point inside the create of a store where a plan can inject a failure or end the process, in
/// the order the create reaches them: before the leaf directory is reserved, once it is reserved
/// and before the engine is asked to create the store, once the engine has created the store and
/// before it is initialised, and once the initialization commit is durable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateStep {
    BeforeReservation,
    AfterReservation,
    AfterEngineCreate,
    AfterInitCommit,
}

/// A point inside the record an open writes before it returns the store: before its synced commit,
/// between that commit and the flush, and once the flush is done.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenRecordStep {
    BeforeWrite,
    BeforeFlush,
    AfterFlush,
}

/// Where a maintenance run can be held for a test, in the order a run reaches them: with the lane
/// just won and reads still admitted, with reads just closed and the open reads counted but not yet
/// judged, inside the run with the lane held and new reads refused, between a family's flush and
/// its compaction, or just after the lane is released, before the maintenance claim ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MaintenancePoint {
    LaneHeld,
    ReadsClosed,
    InRun,
    BetweenSteps,
    AfterLaneRelease,
}

impl MaintenancePoint {
    fn slot(self) -> usize {
        match self {
            Self::InRun => 0,
            Self::AfterLaneRelease => 1,
            Self::LaneHeld => 2,
            Self::ReadsClosed => 3,
            Self::BetweenSteps => 4,
        }
    }
}

/// The two kinds of step a maintenance pass is made of, for each family in turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MaintenanceStep {
    /// Writing one family's pending data to a table file.
    Flush,
    /// Compacting one family's whole range and retrieving the status of the compaction.
    Compaction,
}

/// One live table file of a store: the family it belongs to, its name, its level and the smallest
/// and largest key it holds (`None` where the engine reports none). Test surface.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveTableFile {
    pub family: String,
    pub name: String,
    pub level: i32,
    pub start_key: Option<Vec<u8>>,
    pub end_key: Option<Vec<u8>>,
}

/// A figure read from the engine that a test can answer in the engine's place: the byte totals of a
/// maintenance report, summed over every family, and the store's work and backpressure figures. A
/// figure that covers the whole engine is armed as family zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FigureProperty {
    /// The bytes of the table files.
    TableFiles,
    /// The engine's estimate of live data.
    LiveData,
    /// The engine's estimate of bytes awaiting compaction.
    PendingCompaction,
    /// The bytes of the current version's table files.
    LiveTableBytes,
    /// The engine's estimate of the keys held.
    EstimatedEntries,
    /// The bytes of the memtables.
    MemtableBytes,
    /// The bytes of the write-ahead-log files. The free space beside them is armed by
    /// [`FaultPlan::arm_headroom_answer`].
    WalBytes,
    /// The bytes of the files under the store directory.
    PhysicalBytes,
    /// The number of live table files.
    LiveTableFiles,
    /// The compactions running.
    RunningCompactions,
    /// The flushes running.
    RunningFlushes,
    /// A family's flushes.
    KeyspaceFlushes,
    /// A family's write delays.
    StallDelays,
    /// A family's write stops.
    StallStops,
    /// Whether writes are stopped.
    WriteStopped,
    /// The rate writes are delayed to.
    DelayedWriteRate,
    /// A family's table files, at every level.
    LevelFiles,
    /// The snapshots held.
    SnapshotCount,
    /// When the oldest snapshot was taken.
    OldestSnapshotTime,
}

/// What an armed reading answers instead of the engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FigureAnswer {
    /// This value, in whatever the figure counts: bytes for a byte total; a count, a rate or a time
    /// for the store's other figures; zero for no and anything else for yes where it is a flag.
    Bytes(u64),
    /// The engine has no value.
    Missing,
    /// The reading fails.
    Failed,
}

impl FigureAnswer {
    /// The reading the answer stands for: a value, no value, or the error.
    pub(crate) fn reading(self) -> Result<Option<u64>, crate::StorageError> {
        match self {
            Self::Bytes(bytes) => Ok(Some(bytes)),
            Self::Missing => Ok(None),
            Self::Failed => Err(crate::StorageError::Io(
                "injected figure reading failure (neutral fault plan)".to_owned(),
            )),
        }
    }
}

/// One arm of a hold: the run that consumes it parks here until it is released.
#[derive(Debug, Default)]
struct Rendezvous {
    // (arrived, released)
    state: Mutex<(bool, bool)>,
    changed: std::sync::Condvar,
}

impl Rendezvous {
    /// Says that the run arrived and waits until it is released.
    fn park(&self) {
        let mut state = self.state.lock().unwrap();
        if state.1 {
            return;
        }
        state.0 = true;
        self.changed.notify_all();
        while !state.1 {
            state = self.changed.wait(state).unwrap();
        }
    }
}

/// The controller of one armed hold. Dropping it releases the hold, so a test that fails before
/// its explicit release never leaves a run parked.
#[derive(Debug)]
pub struct MaintenancePause {
    rendezvous: Arc<Rendezvous>,
}

impl MaintenancePause {
    /// Waits up to `within` for the run that consumed this arm to park; `false` if none did.
    pub fn wait_until_paused(&self, within: Duration) -> bool {
        let state = self.rendezvous.state.lock().unwrap();
        let (state, _) = self
            .rendezvous
            .changed
            .wait_timeout_while(state, within, |state| !state.0)
            .unwrap();
        state.0
    }

    /// Lets the run parked on this arm go on; a run that reaches it later passes at once.
    pub fn release(&self) {
        self.rendezvous.state.lock().unwrap().1 = true;
        self.rendezvous.changed.notify_all();
    }
}

impl Drop for MaintenancePause {
    fn drop(&mut self) {
        self.release();
    }
}

/// What an armed create step does when the create reaches it.
#[derive(Debug)]
pub(crate) enum CreateAction {
    Fail,
    /// Publishes the marker beside the target, then ends the process.
    Abort(std::path::PathBuf),
    /// Plants a directory named `LOCK` inside the store directory, so the engine's own create
    /// refuses it.
    PlantUnusableLock(std::path::PathBuf),
}

/// What an armed open-record step does when the open reaches it.
#[derive(Debug)]
pub(crate) enum OpenRecordAction {
    Fail,
    /// Publishes the marker beside the target, then ends the process.
    Abort(std::path::PathBuf),
}

/// The one-shot commit failure that is armed: a payload returned verbatim, or a status the backend
/// classifies. The two forms share one slot, so arming either replaces whichever was armed.
#[derive(Debug)]
pub(crate) enum CommitFailure {
    Payload(String),
    Status {
        kind: FaultStatusKind,
        message: String,
    },
}

/// Test-only; re-exported at the crate root, doc-hidden there. Portable -- contains no engine type.
#[derive(Debug, Default, Clone)]
pub struct FaultPlan {
    state: Arc<FaultState>,
}

#[derive(Debug, Default)]
struct FaultState {
    commit_failure: Mutex<Option<CommitFailure>>,
    after_commit_failure: std::sync::atomic::AtomicBool,
    after_commit_panic: std::sync::atomic::AtomicBool,
    create_step: Mutex<Option<(CreateStep, CreateAction)>>,
    open_record: Mutex<Option<(OpenRecordStep, OpenRecordAction)>>,
    no_space_remaining_bytes: Mutex<Option<u64>>,
    intermittent_commit_failure_armed: std::sync::atomic::AtomicBool,
    blocked_commit: Mutex<BlockedCommitState>,
    blocked_commit_cv: std::sync::Condvar,
    commit_panic: Mutex<Option<CommitPanicConfig>>,
    commit_panic_armed: std::sync::atomic::AtomicBool,
    commit_panic_fired: std::sync::atomic::AtomicBool,
    durability_stage_panic_payload: Mutex<Option<String>>,
    durability_stage_panic_armed: std::sync::atomic::AtomicBool,
    maintenance_pauses: Mutex<[Option<Arc<Rendezvous>>; 5]>,
    backup_pause: Mutex<Option<Arc<Rendezvous>>>,
    checkpoint_pause: Mutex<Option<Arc<Rendezvous>>>,
    figure_answers: Mutex<std::collections::HashMap<(FigureProperty, usize), FigureAnswer>>,
    headroom_answer: Mutex<Option<FigureAnswer>>,
    step_failure: Mutex<Option<StepFailure>>,
    step_panic: Mutex<Option<MaintenanceStep>>,
    run_expiry: Mutex<Option<(MaintenanceStep, u64)>>,
    table_listing_failure: Mutex<Option<u64>>,
    close_faults: Mutex<CloseFaults>,
    status_retrievals: std::sync::atomic::AtomicU64,
}

/// What is armed for the next close; each fault is one-shot.
#[derive(Debug, Default)]
struct CloseFaults {
    sync_failure: bool,
    flush_failure: bool,
    wait_status: Option<FaultStatusKind>,
    expiry: Option<crate::shutdown::CloseStep>,
    panic_at: Option<CloseFaultPoint>,
}

/// The armed failure of one maintenance step: how many steps of its kind are still to pass first.
#[derive(Debug)]
struct StepFailure {
    step: MaintenanceStep,
    skip: u64,
    kind: FaultStatusKind,
    message: String,
}

#[derive(Debug, Default)]
struct BlockedCommitState {
    armed: bool,
    arrivals: u64,
}

/// Configuration for the named-thread commit panic, set via
/// [`FaultPlan::configure_panic_on_commit_for_named_thread`] -- a repeated call replaces the prior
/// configuration, like every other capability's own configure/arm method. `Sender<T>` implements
/// `Debug` unconditionally, so this derive needs no manual impl.
#[derive(Debug)]
struct CommitPanicConfig {
    thread_name: String,
    payload: String,
    notify: std::sync::mpsc::Sender<()>,
}

impl FaultPlan {
    /// A fresh, inactive plan.
    pub fn new() -> Self {
        Self::default()
    }

    /// Arm exactly one future create to fail at `step`. One-shot: the create that reaches the step
    /// consumes it, so a later create on the same plan is unaffected. A later call replaces it.
    pub fn arm_create_step_failure(&self, step: CreateStep) {
        *self.state.create_step.lock().unwrap() = Some((step, CreateAction::Fail));
    }

    /// Arm exactly one future create to end its process at `step`, after publishing a marker file
    /// at `marker` (beside the target, never inside it). For a child process only: the abort ends
    /// the process that reaches the step. One-shot, and it replaces any earlier arm.
    pub fn arm_create_step_abort(&self, step: CreateStep, marker: impl Into<std::path::PathBuf>) {
        *self.state.create_step.lock().unwrap() = Some((step, CreateAction::Abort(marker.into())));
    }

    /// Arm exactly one future create to make the engine's own create fail: at `step` (use
    /// `AfterReservation`, which runs once the store directory exists and before the engine is
    /// asked to create the store) a directory named `LOCK` is planted inside `store`, which the
    /// engine cannot use as its lock file. One-shot, and it replaces any earlier arm.
    pub fn arm_create_step_unusable_lock(
        &self,
        step: CreateStep,
        store: impl Into<std::path::PathBuf>,
    ) {
        *self.state.create_step.lock().unwrap() =
            Some((step, CreateAction::PlantUnusableLock(store.into())));
    }

    /// Arm exactly one future open to fail at `step` of the record it writes. One-shot, and it
    /// replaces any earlier open-record arm.
    pub fn arm_open_record_failure(&self, step: OpenRecordStep) {
        *self.state.open_record.lock().unwrap() = Some((step, OpenRecordAction::Fail));
    }

    /// Arm exactly one future open to end its process at `step` of the record it writes, after
    /// publishing a marker file at `marker` (beside the target). For a child process only.
    pub fn arm_open_record_abort(
        &self,
        step: OpenRecordStep,
        marker: impl Into<std::path::PathBuf>,
    ) {
        *self.state.open_record.lock().unwrap() =
            Some((step, OpenRecordAction::Abort(marker.into())));
    }

    /// Consumed at each open-record step: the armed action when it is for `step`.
    pub(crate) fn take_open_record(&self, step: OpenRecordStep) -> Option<OpenRecordAction> {
        let mut armed = self.state.open_record.lock().unwrap();
        match armed.take() {
            Some((at, action)) if at == step => Some(action),
            other => {
                *armed = other;
                None
            }
        }
    }

    /// Consumed by the selected implementation at each create step: the armed action when it is for
    /// `step`. A different armed step stays armed.
    pub(crate) fn take_create_step(&self, step: CreateStep) -> Option<CreateAction> {
        let mut armed = self.state.create_step.lock().unwrap();
        match armed.take() {
            Some((armed_step, action)) if armed_step == step => Some(action),
            other => {
                *armed = other;
                None
            }
        }
    }

    /// Arm exactly one future commit to fail with the default neutral I/O classification. One-shot:
    /// firing clears the arm, so an unrelated later commit on the same handle is unaffected.
    pub fn arm_next_commit_failure(&self) {
        self.arm_next_commit_failure_with_payload(DEFAULT_COMMIT_FAILURE_PAYLOAD);
    }

    /// Arm exactly one future commit to fail with a caller-supplied payload -- the same one-shot
    /// commit-failure mode as [`Self::arm_next_commit_failure`], with the message a test needs to
    /// scan for in its own redaction proof instead of the generic default.
    pub fn arm_next_commit_failure_with_payload(&self, payload: impl Into<String>) {
        *self.state.commit_failure.lock().unwrap() = Some(CommitFailure::Payload(payload.into()));
    }

    /// Arm exactly one future commit to fail with an engine-shaped status. The backend classifies it
    /// as it would a real status of that kind with that message, so a test sees the stable outcome
    /// and not the text. One-shot, and sharing its slot with
    /// [`Self::arm_next_commit_failure_with_payload`]: the later arm replaces the earlier.
    pub fn arm_next_commit_failure_with_status(
        &self,
        kind: FaultStatusKind,
        message: impl Into<String>,
    ) {
        *self.state.commit_failure.lock().unwrap() = Some(CommitFailure::Status {
            kind,
            message: message.into(),
        });
    }

    /// Arm exactly one future write-session commit to fail **after** the engine applied it, so the
    /// writes are durable and the caller is told the commit failed. One-shot.
    pub fn arm_after_commit_failure(&self) {
        self.state
            .after_commit_failure
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Arm exactly one future write-session commit to panic **after** the engine applied it, so the
    /// writes are durable and no result is returned. One-shot.
    pub fn arm_after_commit_panic(&self) {
        self.state
            .after_commit_panic
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn take_after_commit_panic(&self) -> bool {
        self.state
            .after_commit_panic
            .swap(false, std::sync::atomic::Ordering::AcqRel)
    }

    pub(crate) fn take_after_commit_failure(&self) -> bool {
        self.state
            .after_commit_failure
            .swap(false, std::sync::atomic::Ordering::AcqRel)
    }

    /// Consumed by the selected implementation at its commit boundary: `Some(failure)` at most once
    /// per arm, `None` when inactive. `pub(crate)` -- never called from outside `grax-storage`.
    pub(crate) fn take_commit_failure(&self) -> Option<CommitFailure> {
        self.state.commit_failure.lock().unwrap().take()
    }

    /// Arm a persistent semantic no-space budget: every subsequent write whose length exceeds the
    /// current remaining budget is rejected with a neutral no-space classification; a write within
    /// budget passes this check and spends that many bytes from it. Unlike the one-shot
    /// commit-failure mode, this stays active (it does not self-clear on first use) until the
    /// plan/backend is dropped -- a real disk-full condition does not un-happen after one failed
    /// write. Accounting is by *attempted* write, at this check's own point in the decorator's
    /// composition -- a write that passes this check but is rejected by a later-checked mode (or
    /// never reaches the real file for any other reason) still spends its bytes from the budget; no
    /// current caller arms more than one mode at once, so this composition detail has no observable
    /// effect today, but it is deliberate, not accidental.
    pub fn arm_no_space_after_bytes(&self, remaining_bytes: u64) {
        *self.state.no_space_remaining_bytes.lock().unwrap() = Some(remaining_bytes);
    }

    /// Consumed by the selected implementation on every write attempt, after the one-shot
    /// commit-failure check has already passed: `true` rejects this write (the byte budget is
    /// insufficient) without spending any of it; `false` either means the budget is inactive, or the
    /// write passed this check and the budget was decremented by `len` (regardless of what a later
    /// check or the real file write itself then does with it). `pub(crate)` -- never called from
    /// outside `grax-storage`.
    pub(crate) fn check_no_space_budget(&self, len: u64) -> bool {
        let mut guard = self.state.no_space_remaining_bytes.lock().unwrap();
        match *guard {
            None => false,
            Some(remaining) if len <= remaining => {
                *guard = Some(remaining - len);
                false
            }
            Some(_) => true,
        }
    }

    /// Arm a persistent intermittent commit failure: every subsequent write fails with the existing
    /// neutral transient I/O classification until the plan/backend is dropped. Unlike the one-shot
    /// commit-failure mode, this never self-clears; recovery is exclusively via reopening with a
    /// fresh, unarmed plan (mirroring the semantic no-space budget's own recovery contract) -- no
    /// explicit clear operation exists because no consumer needs one (RD-009: no unused capability
    /// ahead of its consumer).
    pub fn arm_intermittent_commit_failure(&self) {
        self.state
            .intermittent_commit_failure_armed
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Consumed by the selected implementation on every write attempt, after the one-shot
    /// commit-failure and no-space checks have already passed: `true` once armed, forever, until this
    /// plan is dropped. `pub(crate)` -- never called from outside `grax-storage`.
    pub(crate) fn check_intermittent_failure(&self) -> bool {
        self.state
            .intermittent_commit_failure_armed
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Arm a persistent commit barrier: the next write to reach it blocks until
    /// [`Self::release_blocked_commit`] is called, recording its arrival first. Unlike the one-shot
    /// commit-failure mode, arming is not consumed by one blocked write -- every write that arrives
    /// while still armed blocks, and release wakes all of them at once.
    pub fn arm_blocked_commit(&self) {
        self.state.blocked_commit.lock().unwrap().armed = true;
    }

    /// Release every write currently or later blocked at the barrier. Idempotent: releasing an
    /// already-inactive barrier is a no-op.
    pub fn release_blocked_commit(&self) {
        let mut s = self.state.blocked_commit.lock().unwrap();
        s.armed = false;
        self.state.blocked_commit_cv.notify_all();
    }

    /// The number of writes that have reached the barrier while armed, since this plan was
    /// constructed. Monotonic; never decreases. A caller polls this (e.g. via a `wait_until`-style
    /// busy-wait already used elsewhere in the test suite) to observe "the commit is in flight"
    /// without depending on physical write timing.
    pub fn blocked_commit_arrivals(&self) -> u64 {
        self.state.blocked_commit.lock().unwrap().arrivals
    }

    /// Block the caller until the barrier has recorded at least one arrival -- a genuine
    /// synchronized wait, never a polling loop. Unlike [`Self::blocked_commit_arrivals`] (an
    /// immediate, non-blocking read), this parks on the same underlying condition variable
    /// [`Self::wait_if_blocked`] itself waits on, so it wakes as soon as (and no later than) the
    /// first arrival is recorded -- the arrival that also wakes any blocked write once released.
    pub fn wait_until_blocked_commit_arrived(&self) {
        let mut s = self.state.blocked_commit.lock().unwrap();
        while s.arrivals == 0 {
            s = self.state.blocked_commit_cv.wait(s).unwrap();
        }
    }

    /// Consumed by the selected implementation immediately before it would otherwise perform the
    /// real write: blocks the caller iff the barrier is currently armed, recording arrival first so
    /// a concurrent observer (polling or blocking) sees it immediately. A no-op when inactive, so
    /// unrelated writes never block. `pub(crate)` -- never called from outside `grax-storage`.
    pub(crate) fn wait_if_blocked(&self) {
        let mut s = self.state.blocked_commit.lock().unwrap();
        if s.armed {
            s.arrivals += 1;
            self.state.blocked_commit_cv.notify_all();
            while s.armed {
                s = self.state.blocked_commit_cv.wait(s).unwrap();
            }
        }
    }

    /// Configure a named-thread commit panic; does not itself arm it -- [`Self::arm_commit_panic`]
    /// is the separate, explicit activation point. Once armed, the FIRST commit whose calling thread
    /// is named exactly `thread_name` sends on `notify` (a disconnected receiver does not suppress
    /// the panic) then panics with `payload`, verbatim. One-shot: firing consumes the arm
    /// permanently for this plan; a commit on any other thread name never consumes it. A repeated
    /// call replaces the prior configuration; calling this after arming (rather than before, the
    /// intended order) is the caller's own responsibility to avoid.
    pub fn configure_panic_on_commit_for_named_thread(
        &self,
        thread_name: impl Into<String>,
        payload: impl Into<String>,
        notify: std::sync::mpsc::Sender<()>,
    ) {
        *self.state.commit_panic.lock().unwrap() = Some(CommitPanicConfig {
            thread_name: thread_name.into(),
            payload: payload.into(),
            notify,
        });
    }

    /// Activate a named-thread commit panic previously configured via
    /// [`Self::configure_panic_on_commit_for_named_thread`]. Arming before configuring is harmless
    /// (the check simply stays inactive until a configuration exists) but achieves nothing; calling
    /// this in the intended configure-then-arm order is the caller's own responsibility.
    pub fn arm_commit_panic(&self) {
        self.state
            .commit_panic_armed
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Consumed by the selected implementation immediately before it would otherwise perform the
    /// real commit write: panics in place (never returns) on the first matching-thread commit once
    /// armed; a no-op otherwise (inactive, already fired, or a nonmatching thread). `pub(crate)` --
    /// never called from outside `grax-storage`.
    pub(crate) fn check_commit_panic(&self) {
        if !self
            .state
            .commit_panic_armed
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return;
        }
        if self
            .state
            .commit_panic_fired
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return;
        }
        let guard = self.state.commit_panic.lock().unwrap();
        let Some(cfg) = guard.as_ref() else {
            return;
        };
        let is_matching_thread = std::thread::current()
            .name()
            .map(|name| name == cfg.thread_name)
            .unwrap_or(false);
        if !is_matching_thread {
            return;
        }
        if self
            .state
            .commit_panic_fired
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        let _ = cfg.notify.send(());
        let payload = cfg.payload.clone();
        drop(guard);
        panic!("{payload}");
    }

    /// Configure a durability-stage panic; does not itself arm it -- [`Self::arm_panic_at_
    /// durability_stage`] is the separate, explicit activation point. Once armed, the FIRST
    /// subsequent durability operation panics with `payload`, verbatim, then clears the arm
    /// (one-shot). "Durability stage" names the semantic proof this capability makes -- it does not
    /// promise every future selected backend exposes a literal `sync_data` method. A repeated call
    /// replaces the prior configuration.
    pub fn configure_panic_at_durability_stage(&self, payload: impl Into<String>) {
        *self.state.durability_stage_panic_payload.lock().unwrap() = Some(payload.into());
    }

    /// Activate a durability-stage panic previously configured via
    /// [`Self::configure_panic_at_durability_stage`]. Arming before configuring is harmless (the
    /// next durability operation consumes the arm but does not panic, since no payload exists) but
    /// achieves nothing; calling this in the intended configure-then-arm order is the caller's own
    /// responsibility.
    pub fn arm_panic_at_durability_stage(&self) {
        self.state
            .durability_stage_panic_armed
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Consumed by the selected implementation immediately before it would otherwise perform the
    /// real durability operation: panics in place (never returns) if armed and a payload is
    /// configured; otherwise a no-op (inactive, or armed without a configured payload, in which case
    /// the arm is still consumed harmlessly). `pub(crate)` -- never called from outside
    /// `grax-storage`.
    pub(crate) fn check_panic_at_durability_stage(&self) {
        if !self
            .state
            .durability_stage_panic_armed
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        let guard = self.state.durability_stage_panic_payload.lock().unwrap();
        let Some(payload) = guard.as_ref() else {
            return;
        };
        let payload = payload.clone();
        drop(guard);
        panic!("{payload}");
    }

    /// Arm a hold at `point`: exactly one future maintenance run to reach it, on any database
    /// sharing this plan, parks there until the returned controller releases it (or is dropped).
    /// The consult takes the arm, so a second run passes while the first is parked, and arming
    /// again never recaptures a run already released.
    pub fn arm_maintenance_pause(&self, point: MaintenancePoint) -> MaintenancePause {
        let rendezvous = Arc::new(Rendezvous::default());
        self.state.maintenance_pauses.lock().unwrap()[point.slot()] = Some(rendezvous.clone());
        MaintenancePause { rendezvous }
    }

    /// Arm a one-shot hold of a backup: the next backup of a database sharing this plan parks
    /// once it has the write lane, until the returned controller releases it (or is dropped).
    pub fn arm_backup_pause(&self) -> MaintenancePause {
        let rendezvous = Arc::new(Rendezvous::default());
        *self.state.backup_pause.lock().unwrap() = Some(rendezvous.clone());
        MaintenancePause { rendezvous }
    }

    /// Arm a one-shot hold of a checkpoint: the next one of a database sharing this plan parks
    /// just before the engine is asked to take it, until the returned controller releases it (or
    /// is dropped). Nothing is checked between there and the engine's return, so it stands for a
    /// call that cannot be interrupted.
    pub fn arm_checkpoint_pause(&self) -> MaintenancePause {
        let rendezvous = Arc::new(Rendezvous::default());
        *self.state.checkpoint_pause.lock().unwrap() = Some(rendezvous.clone());
        MaintenancePause { rendezvous }
    }

    /// Arm a persistent answer for one family's reading of `property`, in place of the engine's.
    /// `family` counts from zero in the order of the store's families. Every reading of it by any
    /// database sharing this plan gets the answer until a later call replaces it. A reading with
    /// no answer is the engine's.
    pub fn arm_figure_answer(&self, property: FigureProperty, family: usize, answer: FigureAnswer) {
        self.state
            .figure_answers
            .lock()
            .unwrap()
            .insert((property, family), answer);
    }

    /// Arm a persistent answer for the disk headroom of a maintenance report, in place of the
    /// file system's. A later call replaces it.
    pub fn arm_headroom_answer(&self, answer: FigureAnswer) {
        *self.state.headroom_answer.lock().unwrap() = Some(answer);
    }

    /// The armed answer for one family's reading of `property`, if any. `pub(crate)`.
    pub(crate) fn figure_answer(
        &self,
        property: FigureProperty,
        family: usize,
    ) -> Option<FigureAnswer> {
        self.state
            .figure_answers
            .lock()
            .unwrap()
            .get(&(property, family))
            .copied()
    }

    /// The armed answer for the disk headroom, if any. `pub(crate)`.
    pub(crate) fn headroom_answer(&self) -> Option<FigureAnswer> {
        *self.state.headroom_answer.lock().unwrap()
    }

    /// Arm one failure of a maintenance step: the engine's result for the `skip + 1`th step of
    /// kind `step`, counted from now across every run on any database sharing this plan, is
    /// replaced by a status of `kind` with `message`, which the backend classifies as it would a
    /// real one. The step itself still runs first. One-shot: it is consumed when it fires, and a
    /// later call replaces one not yet fired.
    pub fn arm_maintenance_step_failure(
        &self,
        step: MaintenanceStep,
        skip: u64,
        kind: FaultStatusKind,
        message: &str,
    ) {
        *self.state.step_failure.lock().unwrap() = Some(StepFailure {
            step,
            skip,
            kind,
            message: message.to_owned(),
        });
    }

    /// Arm a one-shot panic of the next maintenance step of kind `step` on any database sharing
    /// this plan, raised once the step itself has run.
    pub fn arm_maintenance_step_panic(&self, step: MaintenanceStep) {
        *self.state.step_panic.lock().unwrap() = Some(step);
    }

    /// Arm a run to stop right after the `skip + 1`th step of kind `step`, counted from now across
    /// every run sharing this plan, has passed its check: that step still runs, the next check
    /// stops the run. A run with a cancellation token has its token cancelled; any other has its
    /// limit run out. No clock is involved. One-shot; a later call replaces one not yet fired.
    pub fn arm_run_expiry_after_admission(&self, step: MaintenanceStep, skip: u64) {
        *self.state.run_expiry.lock().unwrap() = Some((step, skip));
    }

    /// Consumed by the selected implementation once per step that passed its check: counts the
    /// step against the armed expiry and returns whether the run is to stop now, by its token or,
    /// without one, by its limit. `pub(crate)`.
    pub(crate) fn take_run_expiry(&self, step: MaintenanceStep) -> bool {
        let mut armed = self.state.run_expiry.lock().unwrap();
        match armed.as_mut().filter(|(armed_step, _)| *armed_step == step) {
            Some((_, skip)) if *skip > 0 => {
                *skip -= 1;
                false
            }
            Some(_) => armed.take().is_some(),
            None => false,
        }
    }

    /// Arm one failure of the listing of the store's live table files: the `skip + 1`th listing a
    /// maintenance run makes, counted from now across every run sharing this plan, fails with an
    /// I/O error. One-shot; a later call replaces one not yet fired.
    pub fn arm_table_listing_failure(&self, skip: u64) {
        *self.state.table_listing_failure.lock().unwrap() = Some(skip);
    }

    /// Consumed by the selected implementation once per listing: counts it against the armed
    /// failure and returns whether this listing fails. `pub(crate)`.
    pub(crate) fn take_table_listing_failure(&self) -> bool {
        let mut armed = self.state.table_listing_failure.lock().unwrap();
        match armed.as_mut() {
            Some(skip) if *skip > 0 => {
                *skip -= 1;
                false
            }
            Some(_) => armed.take().is_some(),
            None => false,
        }
    }

    /// Arm one failure of the log sync of the next close. One-shot.
    pub fn arm_close_sync_failure(&self) {
        self.state.close_faults.lock().unwrap().sync_failure = true;
    }

    /// Arm one failure of the flush request of the next close. One-shot.
    pub fn arm_close_flush_failure(&self) {
        self.state.close_faults.lock().unwrap().flush_failure = true;
    }

    /// Arm the wait for background work of the next close to end with an engine-shaped status of
    /// `kind`, which the backend maps as it maps a real one. One-shot; a later call replaces it.
    pub fn arm_close_wait_status(&self, kind: FaultStatusKind) {
        self.state.close_faults.lock().unwrap().wait_status = Some(kind);
    }

    /// Arm the time limit of the next close to be spent at its check before `step`, whatever the
    /// clock says. One-shot; a check for another step leaves it armed.
    pub fn arm_close_expiry_before(&self, step: crate::shutdown::CloseStep) {
        self.state.close_faults.lock().unwrap().expiry = Some(step);
    }

    /// Arm the next close to panic at `point`. One-shot.
    pub fn arm_close_panic(&self, point: CloseFaultPoint) {
        self.state.close_faults.lock().unwrap().panic_at = Some(point);
    }

    /// Consumed by the close's log sync: whether it fails now. `pub(crate)`.
    pub(crate) fn take_close_sync_failure(&self) -> bool {
        std::mem::take(&mut self.state.close_faults.lock().unwrap().sync_failure)
    }

    /// Consumed by the close's flush request: whether it fails now. `pub(crate)`.
    pub(crate) fn take_close_flush_failure(&self) -> bool {
        std::mem::take(&mut self.state.close_faults.lock().unwrap().flush_failure)
    }

    /// Consumed by the close's wait: the armed status, once. `pub(crate)`.
    pub(crate) fn take_close_wait_status(&self) -> Option<FaultStatusKind> {
        self.state.close_faults.lock().unwrap().wait_status.take()
    }

    /// Consumed by each limit check of a close: whether the limit is spent at `step`. `pub(crate)`.
    pub(crate) fn take_close_expiry(&self, step: crate::shutdown::CloseStep) -> bool {
        let mut faults = self.state.close_faults.lock().unwrap();
        faults.expiry.take_if(|armed| *armed == step).is_some()
    }

    /// Consumed at each point a close can panic: whether it panics now. `pub(crate)`.
    pub(crate) fn take_close_panic(&self, point: CloseFaultPoint) -> bool {
        let mut faults = self.state.close_faults.lock().unwrap();
        faults.panic_at.take_if(|armed| *armed == point).is_some()
    }

    /// How many times a compaction step has asked, after retrieving its engine status, whether a
    /// failure is armed for it: the number of compaction steps that got as far as the status.
    pub fn maintenance_status_retrievals(&self) -> u64 {
        self.state
            .status_retrievals
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn take_step_panic(&self, step: MaintenanceStep) -> bool {
        let mut armed = self.state.step_panic.lock().unwrap();
        let fires = *armed == Some(step);
        if fires {
            *armed = None;
        }
        fires
    }

    /// Consumed by the selected implementation once per step it has run: counts the step against
    /// the armed failure and returns the injected status when this is the step that fails.
    /// `pub(crate)`.
    pub(crate) fn take_step_failure(
        &self,
        step: MaintenanceStep,
    ) -> Option<(FaultStatusKind, String)> {
        if step == MaintenanceStep::Compaction {
            self.state
                .status_retrievals
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        let mut armed = self.state.step_failure.lock().unwrap();
        let failure = armed.as_mut().filter(|failure| failure.step == step)?;
        if failure.skip > 0 {
            failure.skip -= 1;
            return None;
        }
        armed.take().map(|failure| (failure.kind, failure.message))
    }

    /// Consumed by the selected implementation where a run reaches `point`: takes the armed hold,
    /// if any, records the arrival and parks the caller until it is released. `pub(crate)` --
    /// never called from outside `grax-storage`.
    pub(crate) fn pause_maintenance_at(&self, point: MaintenancePoint) {
        let armed = self.state.maintenance_pauses.lock().unwrap()[point.slot()].take();
        if let Some(rendezvous) = armed {
            rendezvous.park();
        }
    }

    pub(crate) fn pause_checkpoint(&self) {
        let armed = self.state.checkpoint_pause.lock().unwrap().take();
        if let Some(rendezvous) = armed {
            rendezvous.park();
        }
    }

    pub(crate) fn pause_backup(&self) {
        let armed = self.state.backup_pause.lock().unwrap().take();
        if let Some(rendezvous) = armed {
            rendezvous.park();
        }
    }
}
