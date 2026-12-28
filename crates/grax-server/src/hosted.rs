//! What a service run by a host process adds for a bounded, reported shutdown: its options, the
//! durable work to finish before anything is closed, and the release of the database at the end.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use grax::{Database, DatabaseCloseError};
use grax_core::ErrorCode;
use grax_storage::{CloseCause, CloseError, CloseLimits, CloseStep};

use crate::host_log::{HostedLogs, LogOutcomes};
#[cfg(test)]
use crate::lifecycle::DurableOp;
use crate::lifecycle::{
    dispose_payload, isolate, FailureCause, Lifecycle, ShutdownActionError, ShutdownStep,
    StepOutcome, WorkClass,
};
use crate::metrics::Sampler;
use crate::operator::{OperationAtShutdown, Operator};
use crate::panic_hook::{take_stashed_location, ExecutionUnitPanicGuard};
use crate::read_executor::{ActiveServiceGuardCell, DatabaseCell};
use crate::readiness::Poller;
use crate::writer::{WriteRecord, WriterLane, WritesAtShutdown};

const MIN_DEADLINE: Duration = Duration::from_millis(1);
const MAX_DEADLINE: Duration = Duration::from_secs(60 * 60);

const REASON_READER_DRAIN: &str = "the reader drain deadline must be between 1 ms and 1 h";
const REASON_TRANSPORT_JOIN: &str = "the transport join deadline must be between 1 ms and 1 h";
const REASON_LOG_JOIN: &str = "the log join deadline must be between 1 ms and 1 h";

/// How long a hosted shutdown waits for each thing it may give up on. Each must be between 1 ms and
/// 1 h.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ShutdownDeadlines {
    /// The wait for in-flight reads to let go of the database. It also bounds the wait for a
    /// readiness poll or a metrics sample still in the engine, counted from when admission closed.
    /// Default 30 s.
    pub reader_drain: Duration,
    /// The wait for the listeners to stop. Default 30 s.
    pub transport_join: Duration,
    /// The wait for the host log's writer to finish. Default 5 s.
    pub log_join: Duration,
}

impl Default for ShutdownDeadlines {
    fn default() -> Self {
        Self {
            reader_drain: Duration::from_secs(30),
            transport_join: Duration::from_secs(30),
            log_join: Duration::from_secs(5),
        }
    }
}

impl ShutdownDeadlines {
    pub(crate) fn validate(&self) -> grax::Result<()> {
        for (deadline, reason) in [
            (self.reader_drain, REASON_READER_DRAIN),
            (self.transport_join, REASON_TRANSPORT_JOIN),
            (self.log_join, REASON_LOG_JOIN),
        ] {
            if !(MIN_DEADLINE..=MAX_DEADLINE).contains(&deadline) {
                return Err(grax::Error::InvalidServerConfig(reason));
            }
        }
        Ok(())
    }
}

/// What [`ExecutionService::start_hosted`](crate::ExecutionService::start_hosted) takes besides the
/// server configuration.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct HostedOptions {
    pub deadlines: ShutdownDeadlines,
    /// The limits of the database close at the end of shutdown.
    pub close_limits: CloseLimits,
}

/// What a hosted shutdown must finish before it closes anything: admission sealed, commits
/// drained, the scheduler joined and the writer joined. Each operation first runs the one before it,
/// if that is still missing, and is safe to call again.
pub(crate) struct DurableWork {
    lifecycle: Lifecycle,
    /// The service's cells. No database is held here, so none outlives the release.
    db: DatabaseCell,
    guard: ActiveServiceGuardCell,
    writer: WriterLane,
    record: Arc<WriteRecord>,
    operator: Arc<Operator>,
    /// The fan-out over registered work has completed. Never before the seal and the record.
    cancelled: AtomicBool,
    commits_drained: AtomicBool,
    scheduler_joined: AtomicBool,
    writer_joined: AtomicBool,
    finishing: Mutex<()>,
}

impl DurableWork {
    pub(crate) fn new(
        lifecycle: Lifecycle,
        db: DatabaseCell,
        guard: ActiveServiceGuardCell,
        writer: WriterLane,
        record: Arc<WriteRecord>,
        operator: Arc<Operator>,
    ) -> Arc<Self> {
        let work = Arc::new(DurableWork {
            lifecycle,
            db,
            guard,
            writer,
            record,
            operator,
            cancelled: AtomicBool::new(false),
            commits_drained: AtomicBool::new(false),
            scheduler_joined: AtomicBool::new(false),
            writer_joined: AtomicBool::new(false),
            finishing: Mutex::new(()),
        });
        // Weak: the lifecycle can outlive the service and must not keep its database open.
        let weak = Arc::downgrade(&work);
        work.lifecycle.on_first_seal(move || {
            if let Some(work) = weak.upgrade() {
                work.seal_storage();
            }
        });
        work
    }

    /// Seal the database, so that no scheduler tick, compaction or backup starts on it any more.
    /// Only a hosted service does: an embedded caller goes on using its database.
    fn seal_storage(&self) {
        // Empty only once the database is released, when there is nothing left to seal.
        if let Some((db, _share)) = self.db.acquire(&self.guard) {
            db.seal_for_shutdown();
        }
    }

    /// Seal admission, turn the write record on and cancel registered work, each if still
    /// missing. Nothing is cancelled unless the first two are done. False if the storage seal or a
    /// token panicked.
    pub(crate) fn seal(&self) -> bool {
        let mut sealed = true;
        if !self.lifecycle.admission_sealed() {
            sealed = self.lifecycle.seal_admission();
        }
        self.record.turn_on_if_sealed(&self.lifecycle);
        if self.cancelled.load(Ordering::SeqCst) {
            return sealed;
        }
        #[cfg(test)]
        self.lifecycle.durable_fault_point(DurableOp::Cancel);
        self.operator.note_cancellation();
        let clean = self.lifecycle.cancel_registered_work();
        #[cfg(test)]
        self.lifecycle.durable_ran(DurableOp::Cancel);
        self.cancelled.store(true, Ordering::SeqCst);
        clean && sealed
    }

    /// The operation that was running when its cancellation was due, if one was.
    pub(crate) fn operation_at_shutdown(&self) -> Option<OperationAtShutdown> {
        self.operator.at_shutdown()
    }

    /// Whether the work `step` is there to do has been done, or `None` if it has none of this kind.
    pub(crate) fn done(&self, step: ShutdownStep) -> Option<bool> {
        let flag = match step {
            ShutdownStep::CloseAdmission => return Some(self.lifecycle.admission_sealed()),
            ShutdownStep::CancelWork => &self.cancelled,
            ShutdownStep::FinishCommits => &self.commits_drained,
            ShutdownStep::StopScheduler => &self.scheduler_joined,
            ShutdownStep::JoinWriter => &self.writer_joined,
            _ => return None,
        };
        Some(flag.load(Ordering::SeqCst))
    }

    /// Wait for every accepted write and for the running operation. Never bounded.
    pub(crate) fn drain_commits(&self) {
        self.seal();
        if !self.commits_drained.load(Ordering::SeqCst) {
            #[cfg(test)]
            self.lifecycle.durable_fault_point(DurableOp::Commits);
            self.lifecycle.wait_for_class_drained(WorkClass::Writer);
            // Cancelled above; writes queued behind it have finished or been cancelled.
            self.operator.join();
            // The join covers one thread. A refused request, one about to be refused and a thread
            // already replaced may still hold a registration, and shutdown must not end with one.
            self.lifecycle.wait_for_class_drained(WorkClass::Operator);
            #[cfg(test)]
            self.lifecycle.durable_ran(DurableOp::Commits);
            self.commits_drained.store(true, Ordering::SeqCst);
        }
    }

    /// Stop and join the scheduler. A worker that panicked has still exited, so an error here is
    /// a completed join.
    pub(crate) fn join_scheduler(&self) -> Result<(), String> {
        self.drain_commits();
        if self.scheduler_joined.load(Ordering::SeqCst) {
            return Ok(());
        }
        #[cfg(test)]
        self.lifecycle.durable_fault_point(DurableOp::Scheduler);
        let (db, _share) = self
            .db
            .acquire(&self.guard)
            .expect("the cells are released only once the scheduler is joined");
        db.begin_shutdown();
        let joined = db.join().map_err(|error| error.to_string());
        #[cfg(test)]
        self.lifecycle.durable_ran(DurableOp::Scheduler);
        self.scheduler_joined.store(true, Ordering::SeqCst);
        joined
    }

    /// Close the writer lane and join its thread, a panicked one included.
    pub(crate) fn join_writer(&self) -> Result<(), String> {
        // A scheduler failure belongs to the step that stops it.
        let _ = self.join_scheduler();
        if self.writer_joined.load(Ordering::SeqCst) {
            return Ok(());
        }
        #[cfg(test)]
        self.lifecycle.durable_fault_point(DurableOp::Writer);
        let joined = self.writer.close().map_err(|error| error.to_string());
        #[cfg(test)]
        self.lifecycle.durable_ran(DurableOp::Writer);
        self.writer_joined.store(true, Ordering::SeqCst);
        joined
    }

    pub(crate) fn settled(&self) -> bool {
        self.lifecycle.admission_sealed()
            && self.commits_drained.load(Ordering::SeqCst)
            && self.scheduler_joined.load(Ordering::SeqCst)
            && self.writer_joined.load(Ordering::SeqCst)
    }

    /// Run what is missing, one caller at a time, and say whether everything is done.
    pub(crate) fn finish(&self) -> bool {
        let _one = self
            .finishing
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| self.join_writer())) {
            // Its destructor may panic too.
            if let Err(second) = catch_unwind(AssertUnwindSafe(move || drop(payload))) {
                std::mem::forget(second);
            }
        }
        self.settled()
    }
}

/// What became of the database at the end of a hosted shutdown.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ReleaseStatus {
    /// The database closed. `overran` if that took longer than its time limit.
    Released { overran: bool },
    /// Something else still held the database, so it was not closed. Nothing is invalidated:
    /// reads opened from the database keep working, and the path stays claimed while anything
    /// still holds it, the service included.
    Refused,
    /// The close was not attempted or did not complete.
    NotCompleted,
}

/// Why a database did not close.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum CloseDetail {
    /// Another handle of the database facade, or a read opened through it, exists.
    FacadeHeld,
    /// Storage found itself still in use. Each field says one way in which it was, and more than
    /// one can be true.
    StorageRefused {
        /// Something besides the handle being closed shared the storage: another handle, or a
        /// read pin.
        shared_handle: bool,
        /// A lease or an unfinished cursor retained a read pin.
        open_reads: bool,
        /// A write transaction was registered.
        writer_active: bool,
        /// An index scheduler was registered.
        scheduler_registered: bool,
    },
    /// Reads of the service, or a readiness poll, had not let go of the database, so no close was
    /// tried.
    ReadersOutstanding,
    /// The close's time limit was spent at or before `step`.
    LimitSpent { step: CloseStep },
    /// Storage failed at `step`.
    StorageFailed { step: CloseStep, code: ErrorCode },
    /// The close panicked. Nothing is claimed about the path.
    Panicked,
    /// A reason this server does not know.
    Unrecognised,
}

/// A database that is still to be closed, or that a close did not give up. A handle kept by a
/// service is taken with
/// [`ExecutionService::take_retained_database`](crate::ExecutionService::take_retained_database).
#[non_exhaustive]
pub enum RetainedDatabase {
    /// The database facade.
    Facade(Database),
    /// The storage handle, where there is no facade or the facade is already gone.
    Storage(grax_storage::Database),
}

impl std::fmt::Debug for RetainedDatabase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Facade(_) => "RetainedDatabase::Facade",
            Self::Storage(_) => "RetainedDatabase::Storage",
        })
    }
}

pub(crate) struct Closed {
    pub(crate) status: ReleaseStatus,
    /// `None` exactly when the database is released.
    pub(crate) detail: Option<CloseDetail>,
    pub(crate) retained: Option<RetainedDatabase>,
    /// A refusal of a kind not known here. It owns whatever it did not give up.
    #[allow(dead_code)] // never read: kept for the ownership it holds
    pub(crate) unrecognised: Option<DatabaseCloseError>,
}

impl Closed {
    /// A close that succeeded, having taken `elapsed` of its `limit`.
    pub(crate) fn released(elapsed: Duration, limit: Duration) -> Closed {
        Closed {
            status: ReleaseStatus::Released {
                overran: elapsed > limit,
            },
            detail: None,
            retained: None,
            unrecognised: None,
        }
    }

    fn kept(
        status: ReleaseStatus,
        detail: CloseDetail,
        retained: Option<RetainedDatabase>,
    ) -> Closed {
        Closed {
            status,
            detail: Some(detail),
            retained,
            unrecognised: None,
        }
    }

    fn storage(error: CloseError) -> Closed {
        let (cause, database) = error.into_parts();
        let (status, detail) = match cause {
            CloseCause::Refused(alive) => (
                ReleaseStatus::Refused,
                CloseDetail::StorageRefused {
                    shared_handle: alive.shared_core
                        || alive.other_holders.is_some_and(|holders| holders > 0),
                    open_reads: alive.open_reads > 0,
                    writer_active: alive.writer_active,
                    scheduler_registered: alive.scheduler_registered,
                },
            ),
            CloseCause::LimitSpent(step) => (
                ReleaseStatus::NotCompleted,
                CloseDetail::LimitSpent { step },
            ),
            CloseCause::Storage { step, error } => (
                ReleaseStatus::NotCompleted,
                CloseDetail::StorageFailed {
                    step,
                    code: grax::Error::Storage(error).code(),
                },
            ),
            _ => (ReleaseStatus::NotCompleted, CloseDetail::Unrecognised),
        };
        Closed::kept(status, detail, Some(RetainedDatabase::Storage(database)))
    }
}

/// Close `database` and say what became of it. It takes nothing of a service's, so it serves as
/// well where there is none. A scheduler to be settled first is the caller's to settle. A close
/// that panics is caught and reported, with nothing kept.
pub(crate) fn close_database(database: RetainedDatabase, limits: CloseLimits) -> Closed {
    match catch_unwind(AssertUnwindSafe(|| close_and_classify(database, limits))) {
        Ok(closed) => closed,
        Err(payload) => {
            #[cfg(test)]
            CAUGHT_CLOSE_PANIC.set(payload.downcast_ref::<&str>().copied());
            dispose_payload(payload);
            Closed::kept(ReleaseStatus::NotCompleted, CloseDetail::Panicked, None)
        }
    }
}

fn close_and_classify(database: RetainedDatabase, limits: CloseLimits) -> Closed {
    let result = match database {
        RetainedDatabase::Facade(db) => match db.close_with(limits) {
            Ok(report) => Ok(report),
            Err(DatabaseCloseError::Storage(error)) => Err(error),
            // The holder counts may read zero by now, so nothing is made of them.
            Err(DatabaseCloseError::Held { database, .. }) => {
                return Closed::kept(
                    ReleaseStatus::Refused,
                    CloseDetail::FacadeHeld,
                    Some(RetainedDatabase::Facade(database)),
                );
            }
            Err(other) => {
                return Closed {
                    unrecognised: Some(other),
                    ..Closed::kept(ReleaseStatus::NotCompleted, CloseDetail::Unrecognised, None)
                };
            }
        },
        RetainedDatabase::Storage(storage) => storage.close_with(limits),
    };
    match result {
        Ok(report) => Closed::released(report.elapsed, report.limit),
        Err(error) => Closed::storage(error),
    }
}

#[cfg(test)]
thread_local! {
    /// The message of the last close panic caught on this thread.
    static CAUGHT_CLOSE_PANIC: std::cell::Cell<Option<&'static str>> =
        const { std::cell::Cell::new(None) };
}

/// The release step of a hosted shutdown. What it cannot give up it keeps, for as long as the
/// coordinator, and so the service, lives.
pub(crate) struct Release {
    durable: Arc<DurableWork>,
    read_db: DatabaseCell,
    read_guard: ActiveServiceGuardCell,
    limits: CloseLimits,
    /// Ended before the database is taken, so that no poll is under way during the close.
    poller: Arc<Poller>,
    sampler: Arc<Sampler>,
    outcome: Mutex<Closed>,
}

/// Releases the serving claim's shares when dropped, so that they go last, an unwind included.
struct GuardsLast<'a>([&'a ActiveServiceGuardCell; 2]);

impl Drop for GuardsLast<'_> {
    fn drop(&mut self) {
        self.0.iter().for_each(|guard| guard.release());
    }
}

impl Release {
    pub(crate) fn new(
        durable: Arc<DurableWork>,
        read_db: DatabaseCell,
        read_guard: ActiveServiceGuardCell,
        limits: CloseLimits,
        poller: Arc<Poller>,
        sampler: Arc<Sampler>,
    ) -> Self {
        Release {
            durable,
            read_db,
            read_guard,
            limits,
            poller,
            sampler,
            outcome: Mutex::new(Closed {
                status: ReleaseStatus::NotCompleted,
                detail: None,
                retained: None,
                unrecognised: None,
            }),
        }
    }

    pub(crate) fn status(&self) -> ReleaseStatus {
        self.outcome
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .status
    }

    fn detail(&self) -> Option<CloseDetail> {
        self.outcome
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .detail
    }

    /// The handle a close did not give up, once.
    pub(crate) fn take_retained(&self) -> Option<RetainedDatabase> {
        self.outcome
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retained
            .take()
    }

    /// Close the database if the durable work is done and no reader still holds it. The error says
    /// why it is still held.
    pub(crate) fn run(&self) -> Result<(), ShutdownActionError> {
        if !self.durable.settled() {
            return Err(ShutdownActionError::new("durable work is unfinished"));
        }
        self.poller.join();
        // A read still out is counted below as a reader.
        self.sampler.join();
        let _guards = GuardsLast([&self.read_guard, &self.durable.guard]);
        let (read_db, read_readers) = self.read_db.take();
        // The close needs the only handle.
        drop(read_db);
        let (db, readers) = self.durable.db.take();
        let db = db.ok_or_else(|| ShutdownActionError::new("the database was already released"))?;
        let database = RetainedDatabase::Facade(db);
        let closed = if read_readers + readers > 0 {
            Closed::kept(
                ReleaseStatus::NotCompleted,
                CloseDetail::ReadersOutstanding,
                Some(database),
            )
        } else {
            close_database(database, self.limits)
        };
        let detail = closed.detail;
        *self.outcome.lock().unwrap_or_else(PoisonError::into_inner) = closed;
        #[cfg(test)]
        self.durable.lifecycle.durable_fault_point(DurableOp::Close);
        detail.map_or(Ok(()), |detail| Err(ShutdownActionError::close(detail)))?;
        if self.poller.panicked() {
            return Err(ShutdownActionError::new("a readiness thread panicked"));
        }
        Ok(())
    }
}

/// The wait of a hosted shutdown for its readers. It remembers that the wait was started, so that a
/// later close does not wait a second time.
pub(crate) struct ReaderDrain {
    lifecycle: Lifecycle,
    limit: Duration,
    started: AtomicBool,
}

impl ReaderDrain {
    pub(crate) fn new(lifecycle: Lifecycle, limit: Duration) -> Self {
        ReaderDrain {
            lifecycle,
            limit,
            started: AtomicBool::new(false),
        }
    }

    pub(crate) fn run(&self) -> Result<(), ShutdownActionError> {
        #[cfg(test)]
        self.lifecycle
            .emit_event(crate::lifecycle::TestEvent::ReaderDrainBounded(self.limit));
        let deadline = Instant::now() + self.limit;
        self.started.store(true, Ordering::SeqCst);
        if self
            .lifecycle
            .wait_for_class_drained_until(WorkClass::Reader, deadline)
        {
            Ok(())
        } else {
            Err(ShutdownActionError::timed_out())
        }
    }
}

/// What [`ExecutionService::close_after_settlement`](crate::ExecutionService::close_after_settlement)
/// found.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum LateCloseStatus {
    /// There is nothing for it to close: the service was started with
    /// [`ExecutionService::start`](crate::ExecutionService::start), its shutdown has not published
    /// a result, or that result already had the durable work finished.
    NotDue,
    /// The durable work is still unfinished, and nothing was closed. Call again later.
    Unsettled,
    /// The close ran, in this call or an earlier one.
    Ran(LateClose),
}

/// What closing a hosted database after its shutdown came to.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct LateClose {
    reader_drain: Option<StepOutcome>,
    log_outcomes: Option<LogOutcomes>,
    release_status: ReleaseStatus,
    close_detail: Option<CloseDetail>,
    writes: Option<WritesAtShutdown>,
    readiness_panicked: bool,
}

impl LateClose {
    /// How the wait for readers ended, or `None` if the shutdown's own had already been started.
    pub fn reader_drain(&self) -> Option<StepOutcome> {
        self.reader_drain
    }

    /// How the log closed. `None` means it is not known, never that it closed.
    pub fn log_outcomes(&self) -> Option<LogOutcomes> {
        self.log_outcomes
    }

    /// What became of the database.
    pub fn release_status(&self) -> ReleaseStatus {
        self.release_status
    }

    /// Why the database did not close, or `None` if it did.
    pub fn close_detail(&self) -> Option<CloseDetail> {
        self.close_detail
    }

    /// Whether a thread that watched the store's readiness had panicked.
    pub fn readiness_panicked(&self) -> bool {
        self.readiness_panicked
    }

    /// The writes the shutdown waited for, read again once the work had finished, or `None` if
    /// they were not being recorded.
    pub fn writes(&self) -> Option<&WritesAtShutdown> {
        self.writes.as_ref()
    }
}

/// Closes what a hosted shutdown left open because its durable work was unfinished.
pub(crate) struct LateCloser {
    durable: Arc<DurableWork>,
    drain: Arc<ReaderDrain>,
    logs: Arc<HostedLogs>,
    release: Arc<Release>,
    record: Arc<WriteRecord>,
    done: Mutex<Option<LateClose>>,
}

impl LateCloser {
    pub(crate) fn new(
        durable: Arc<DurableWork>,
        drain: Arc<ReaderDrain>,
        logs: Arc<HostedLogs>,
        release: Arc<Release>,
        record: Arc<WriteRecord>,
    ) -> Self {
        LateCloser {
            durable,
            drain,
            logs,
            release,
            record,
            done: Mutex::new(None),
        }
    }

    /// Once the durable work is done, wait for the readers if that never began, close the log and
    /// then the database. One caller at a time, and only the first does anything: a step that
    /// unwinds is not run again.
    pub(crate) fn run(&self) -> LateCloseStatus {
        let mut done = self.done.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(late) = &*done {
            return LateCloseStatus::Ran(late.clone());
        }
        if !self.durable.finish() {
            return LateCloseStatus::Unsettled;
        }
        let reader_drain = (!self.drain.started.load(Ordering::SeqCst)).then(|| {
            let mut outcome = StepOutcome::Failed(FailureCause::Panicked);
            contained_step(|| {
                #[cfg(test)]
                self.durable
                    .lifecycle
                    .durable_fault_point(DurableOp::LateDrain);
                outcome = match self.drain.run() {
                    Ok(()) => StepOutcome::Completed,
                    Err(_) => StepOutcome::TimedOut,
                };
            });
            outcome
        });
        let mut log_outcomes = None;
        contained_step(|| {
            #[cfg(test)]
            self.durable
                .lifecycle
                .durable_fault_point(DurableOp::LateLogs);
            log_outcomes = self.logs.close();
            #[cfg(test)]
            self.durable.lifecycle.durable_ran(DurableOp::LateLogs);
        });
        // The step's error is the outcome kept in `release`.
        let ran = contained_step(|| {
            #[cfg(test)]
            self.durable
                .lifecycle
                .durable_fault_point(DurableOp::LateRelease);
            drop(self.release.run());
        });
        let release_status = self.release.status();
        let mut close_detail = self.release.detail();
        if !ran && !matches!(release_status, ReleaseStatus::Released { .. }) {
            close_detail = close_detail.or(Some(CloseDetail::Panicked));
        }
        let mut writes = None;
        contained_step(|| writes = self.record.snapshot().map(|(writes, _)| writes));
        let late = LateClose {
            reader_drain,
            log_outcomes,
            release_status,
            close_detail,
            writes,
            readiness_panicked: self.release.poller.panicked(),
        };
        *done = Some(late.clone());
        LateCloseStatus::Ran(late)
    }
}

/// Run `step`, containing an unwind and keeping its message off standard error. False if it
/// unwound.
fn contained_step(step: impl FnOnce()) -> bool {
    let _guard = ExecutionUnitPanicGuard::new();
    let clean = isolate(step);
    // Not left for a later panic on this thread to be reported with.
    let _ = take_stashed_location();
    clean
}

#[cfg(any(test, feature = "host-selectors"))]
thread_local! {
    static PANIC_IN_START: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Make the next hosted start on this thread panic once its helpers exist.
#[cfg(any(test, feature = "host-selectors"))]
pub(crate) fn arm_start_panic() {
    PANIC_IN_START.set(true);
}

#[cfg(any(test, feature = "host-selectors"))]
pub(crate) fn start_panic_point() {
    if PANIC_IN_START.replace(false) {
        panic!("injected hosted start panic");
    }
}

/// Run `scenario` on its own thread, so a step that never returns fails the test instead of hanging
/// it.
#[cfg(test)]
pub(crate) fn bounded(scenario: impl FnOnce() + Send + 'static) {
    use std::sync::mpsc;

    let (done_tx, done) = mpsc::channel::<()>();
    let runner = std::thread::spawn(move || {
        let _done = done_tx;
        scenario();
    });
    assert_eq!(
        done.recv_timeout(Duration::from_secs(60)),
        Err(mpsc::RecvTimeoutError::Disconnected),
        "scenario did not finish"
    );
    if let Err(payload) = runner.join() {
        std::panic::resume_unwind(payload);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycle::{
        DurableOp, FailureCause, FaultPoint, Lifecycle, ShutdownReport, ShutdownResult,
        ShutdownStatus, ShutdownStep, StepOutcome, TestEvent, TestGate, WorkClass, WorkKind,
    };
    use crate::panic_hook::tests::{in_child, MARKER};
    use crate::read_executor::phase5_tests::quiesced_scheduler_config;
    use crate::read_executor::TestHook;
    use crate::readiness::{plant_poll_hook, Reason};
    use crate::service::ExecutionControl;
    use crate::writer::{Latch, WriterHook};
    use crate::{BackupError, CompactionError, ExecutionService, QueryMode, ServerConfig};
    use crate::{HostLog, HostLogWriter, LogCloser};
    use crate::{LogOutcome, LogOutcomes};
    use crate::{OperationAtShutdown, OperationKind, OperationOutcome};
    use crate::{ServerWriteError, WriteStatus};
    use grax::log::{LogConfig, LogSink};
    use grax::StorageHealthState;
    use grax::{Database, MaintenanceCause, MaintenanceEnd, MaintenanceError};
    use grax::{MaintenanceLimits, MaintenanceReport};
    use grax_core::{ActiveServiceClaim, CancellationToken, Deadline, MemoryGovernor, MemoryOwner};
    use grax_storage::{path_is_claimed_for_test, CloseFaultPoint, IndexScheduler, StorageError};
    use grax_storage::{MaintenancePause, MaintenancePoint, Observed};
    use grax_storage::{StoreReadCheck, StoreWriteCheck};
    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
    use std::collections::HashMap;
    use std::fmt::Debug;
    use std::future::Future;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::path::PathBuf;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc::{self, Receiver};
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};
    use std::time::Instant;

    const BOUND: Duration = Duration::from_secs(10);
    /// Short, for a drain that is meant to give up.
    const DEADLINE: Duration = Duration::from_millis(200);

    /// Removes the database on drop, so it is declared before whatever still uses it.
    struct Scratch(TemporaryCleanupAuthority);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let removed = self.0.checked_cleanup();
            if !std::thread::panicking() {
                removed.expect("clean up temporary database");
            }
        }
    }

    fn reader_drain(limit: Duration) -> HostedOptions {
        with(|d| d.reader_drain = limit)
    }

    /// A hosted service with test hooks, over a new database.
    fn hooked(
        tag: &str,
        read_hook: TestHook,
        lifecycle: Lifecycle,
        limit: Duration,
    ) -> (Scratch, Arc<ExecutionService>) {
        let cleanup = temporary(tag);
        let db = Database::create(cleanup.path().expect("reserved path")).expect("create database");
        let service = ExecutionService::start_hooked(
            db,
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
            lifecycle,
            Some(reader_drain(limit)),
        )
        .expect("hosted start");
        (Scratch(cleanup), service)
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("runtime")
    }

    fn poll_once<F: Future + ?Sized>(future: &mut Pin<Box<F>>) -> Poll<F::Output> {
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    }

    /// Shut down on another thread, so that a failing test still drops what holds the drain.
    fn shut_down(service: &Arc<ExecutionService>) -> Receiver<ShutdownReport> {
        let service = Arc::clone(service);
        let (report_tx, report) = mpsc::channel();
        std::thread::spawn(move || {
            service.shutdown();
            let report = service.shutdown_coordinator().project_shutdown_report();
            // Gone before the report is out, so that the test's handle is the last one.
            drop(service);
            report_tx.send(report)
        });
        report
    }

    fn wait_until_parked(events: &Receiver<TestEvent>, class: WorkClass) {
        while events.recv_timeout(BOUND).expect("the drain parks")
            != TestEvent::ClassWaitParked(class)
        {}
    }

    /// All nine steps completed, but for the reader drain ending as `drain`.
    fn outcomes(drain: StepOutcome) -> Vec<(ShutdownStep, StepOutcome)> {
        ShutdownStep::ALL
            .iter()
            .map(|&step| match step {
                ShutdownStep::DrainReaders => (step, drain),
                _ => (step, StepOutcome::Completed),
            })
            .collect()
    }

    fn assert_drain_timed_out(report: &ShutdownReport) {
        assert_eq!(report.status(), ShutdownStatus::Failed);
        assert_eq!(report.failed_step(), Some(ShutdownStep::DrainReaders));
        assert_eq!(report.step_outcomes(), outcomes(StepOutcome::TimedOut));
    }

    #[test]
    fn a_parked_read_times_out_the_drain_and_later_steps_run() {
        bounded(|| {
            for taken in [false, true] {
                parked_read(taken);
            }
        });
    }

    fn parked_read(taken: bool) {
        let cleanup = temporary("parked-read");
        let path = cleanup.path().expect("reserved path");
        let db = Database::create(&path).expect("create database");
        let _scratch = Scratch(cleanup);
        let service =
            ExecutionService::start_hosted(db, ServerConfig::default(), reader_drain(DEADLINE))
                .expect("hosted start");
        let runtime = runtime();
        let hold = service.hold_reads_until_dropped();
        let _context = runtime.enter();
        let mut read = Box::pin(service.execute_read("RETURN 1".to_owned(), HashMap::new()));
        assert!(poll_once(&mut read).is_pending());
        while hold.parked() != 1 {
            std::thread::yield_now();
        }

        let started = Instant::now();
        let report = shut_down(&service)
            .recv_timeout(BOUND)
            .expect("shutdown returns over a parked read");

        assert!(started.elapsed() >= DEADLINE);
        assert_eq!(report.failed_step(), Some(ShutdownStep::DrainReaders));
        assert_eq!(
            report.step_outcomes(),
            steps_except(&[
                (ShutdownStep::DrainReaders, StepOutcome::TimedOut),
                unreleased(CloseDetail::ReadersOutstanding)
            ])
        );
        assert_eq!(report.release_status(), Some(ReleaseStatus::NotCompleted));
        assert_eq!(hold.parked(), 1, "the read was not interrupted");
        drop(hold);
        drop(runtime.block_on(read));
        drop(_context);
        drop(runtime);

        // With no reader left the path is still held: the service kept the database.
        assert!(
            matches!(Database::open(&path), Err(error) if error.code() == ErrorCode::DatabaseBusy)
        );
        while Arc::strong_count(&service) != 1 {
            std::thread::yield_now();
        }
        if taken {
            let handle = service.take_retained_database().expect("kept");
            assert!(matches!(handle, RetainedDatabase::Facade(_)));
            assert!(service.take_retained_database().is_none(), "given once");
            let closed = close_database(handle, CloseLimits::default());
            assert_eq!(closed.status, RELEASED);
            drop(Database::open(&path).expect("the taken handle closed it"));
        }
        drop(service);
        drop(Database::open(&path).expect("dropping the service releases it"));
    }

    #[test]
    fn a_retained_stream_times_out_the_drain_and_keeps_its_rows() {
        bounded(|| {
            let (done_tx, done) = mpsc::channel();
            let mut read_hook = TestHook::default();
            read_hook.completed = Some(done_tx);
            let (_scratch, service) =
                hooked("retained-stream", read_hook, Lifecycle::new(), DEADLINE);
            let runtime = runtime();
            runtime
                .block_on(service.execute_write("CREATE (:L)".to_owned(), HashMap::new()))
                .expect("write");
            let mut handle = runtime
                .block_on(service.execute_read("MATCH (n) RETURN n".to_owned(), HashMap::new()))
                .expect("read");
            done.recv_timeout(BOUND).expect("the producer exits");

            let report = shut_down(&service)
                .recv_timeout(BOUND)
                .expect("shutdown returns over a retained stream");

            assert_drain_timed_out(&report);
            let lifecycle = service.shutdown_coordinator().lifecycle();
            assert_eq!(lifecycle.registered_work_count(WorkClass::Reader), 1);
            let batch = runtime
                .block_on(handle.next_batch())
                .expect("the buffered batch is readable")
                .expect("one batch was buffered");
            assert_eq!(batch.rows().len(), 1);
            assert_eq!(report.release_status(), Some(RELEASED));
        });
    }

    #[test]
    fn a_held_commit_is_waited_for_past_the_reader_deadline() {
        bounded(|| {
            struct Release(grax_storage::FaultPlan);
            impl Drop for Release {
                fn drop(&mut self) {
                    self.0.release_blocked_commit();
                }
            }

            let cleanup = temporary("held-commit");
            let plan = grax_storage::FaultPlan::new();
            let storage = grax_storage::Database::create_with_fault_plan_for_test(
                cleanup.path().expect("reserved path"),
                plan.clone(),
            )
            .expect("create gated storage");
            let db = Database::from_storage_for_test(storage).expect("wrap gated database");
            let _scratch = Scratch(cleanup);
            let (events_tx, events) = mpsc::channel();
            let service = ExecutionService::start_hooked(
                db,
                ServerConfig::default(),
                TestHook::default(),
                WriterHook::default(),
                Lifecycle::new_with_test_event_sender(events_tx),
                Some(reader_drain(DEADLINE)),
            )
            .expect("hosted start");
            let _release = Release(plan.clone());

            plan.arm_blocked_commit();
            let mut write =
                Box::pin(service.execute_write("CREATE (:L)".to_owned(), HashMap::new()));
            assert!(poll_once(&mut write).is_pending());
            plan.wait_until_blocked_commit_arrived();
            let shutdown = shut_down(&service);
            wait_until_parked(&events, WorkClass::Writer);

            assert!(
                shutdown.recv_timeout(DEADLINE * 3).is_err(),
                "shutdown gave up on a commit"
            );
            assert_eq!(service.shutdown_coordinator().barriers().len(), 3);
            plan.release_blocked_commit();
            runtime().block_on(write).expect("the commit's own outcome");
            let report = shutdown.recv_timeout(BOUND).expect("shutdown returns");
            assert_eq!(report.status(), ShutdownStatus::Stopped);
            assert_eq!(report.step_outcomes(), outcomes(StepOutcome::Completed));
        });
    }

    #[test]
    fn a_read_that_ends_in_time_completes_the_drain() {
        bounded(|| {
            let (events_tx, events) = mpsc::channel();
            let lifecycle = Lifecycle::new_with_test_event_sender(events_tx);
            // The longest deadline: a wait that sleeps it out cannot pass.
            let (_scratch, service) = hooked(
                "read-in-time",
                TestHook::default(),
                lifecycle,
                Duration::from_secs(3600),
            );
            let runtime = runtime();
            let hold = service.hold_reads_until_dropped();
            let _context = runtime.enter();
            let mut read = Box::pin(service.execute_read("RETURN 1".to_owned(), HashMap::new()));
            assert!(poll_once(&mut read).is_pending());
            while hold.parked() != 1 {
                std::thread::yield_now();
            }

            let shutdown = shut_down(&service);
            wait_until_parked(&events, WorkClass::Reader);
            drop(hold);
            // The read lets go once its result has been taken and dropped.
            drop(runtime.block_on(read));
            let report = shutdown.recv_timeout(BOUND).expect("the drain wakes");

            assert_eq!(report.status(), ShutdownStatus::Stopped);
            assert_eq!(report.step_outcomes(), outcomes(StepOutcome::Completed));
        });
    }

    fn temporary(tag: &str) -> TemporaryCleanupAuthority {
        TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("hosted-{tag}"))
                .expect("reserve temporary database"),
        )
    }

    fn with(set: impl FnOnce(&mut ShutdownDeadlines)) -> HostedOptions {
        let mut options = HostedOptions::default();
        set(&mut options.deadlines);
        options
    }

    #[test]
    fn each_deadline_is_accepted_at_both_bounds_and_refused_outside() {
        type Field = fn(&mut ShutdownDeadlines) -> &mut Duration;
        let fields: [(Field, &str); 3] = [
            (|d| &mut d.reader_drain, REASON_READER_DRAIN),
            (|d| &mut d.transport_join, REASON_TRANSPORT_JOIN),
            (|d| &mut d.log_join, REASON_LOG_JOIN),
        ];
        let nanosecond = Duration::from_nanos(1);
        for (field, reason) in fields {
            for value in [Duration::from_millis(1), Duration::from_secs(3600)] {
                let options = with(|d| *field(d) = value);
                assert!(options.deadlines.validate().is_ok(), "{reason}: {value:?}");
            }
            for value in [
                Duration::ZERO,
                Duration::from_millis(1) - nanosecond,
                Duration::from_secs(3600) + nanosecond,
            ] {
                let options = with(|d| *field(d) = value);
                assert!(
                    matches!(
                        options.deadlines.validate(),
                        Err(grax::Error::InvalidServerConfig(got)) if got == reason
                    ),
                    "{reason}: {value:?}"
                );
            }
        }
    }

    #[test]
    fn a_refused_hosted_start_leaves_the_caller_the_only_owner() {
        bounded(|| {
            let cleanup = temporary("refused-start");
            let path = cleanup.path().expect("reserved path");
            let db = Database::create(&path).expect("create database");

            let config = ServerConfig {
                max_read_concurrency: 0,
                ..ServerConfig::default()
            };
            let refused =
                ExecutionService::start_hosted(db.clone(), config, HostedOptions::default());
            assert!(matches!(refused, Err(grax::Error::InvalidServerConfig(_))));
            assert!(!db.is_serving());

            let options = with(|d| d.log_join = Duration::ZERO);
            let refused =
                ExecutionService::start_hosted(db.clone(), ServerConfig::default(), options);
            assert!(matches!(
                refused,
                Err(grax::Error::InvalidServerConfig(REASON_LOG_JOIN))
            ));
            assert!(!db.is_serving());

            drop(db);
            drop(Database::open(&path).expect("no other owner is left"));
            cleanup.checked_cleanup().expect("clean up");
        });
    }

    #[test]
    fn a_panicking_hosted_start_leaves_the_caller_the_only_owner() {
        bounded(|| {
            let cleanup = temporary("panicking-start");
            let path = cleanup.path().expect("reserved path");
            let db = Database::create(&path).expect("create database");

            arm_start_panic();
            let started = catch_unwind(AssertUnwindSafe(|| {
                ExecutionService::start_hosted(
                    db.clone(),
                    ServerConfig::default(),
                    HostedOptions::default(),
                )
            }));
            let Err(payload) = started else {
                panic!("the armed panic did not fire");
            };
            assert_eq!(
                payload.downcast_ref::<&str>(),
                Some(&"injected hosted start panic")
            );
            assert!(!db.is_serving(), "every share of the claim is gone");

            drop(db);
            drop(Database::open(&path).expect("no other owner is left"));
            cleanup.checked_cleanup().expect("clean up");
        });
    }

    #[test]
    fn hosted_and_embedded_services_stop_cleanly() {
        bounded(|| {
            let cleanup = temporary("ordinary");
            let path = cleanup.path().expect("reserved path");
            let db = Database::create(&path).expect("create database");

            let options = with(|d| d.reader_drain = Duration::from_secs(7));
            let hosted = ExecutionService::start_hosted(db, ServerConfig::default(), options)
                .expect("hosted start");
            assert_eq!(hosted.hosted_options(), Some(options));
            assert_eq!(hosted.shutdown(), ShutdownResult::Stopped);
            let report = hosted.shutdown_coordinator().project_shutdown_report();
            assert_eq!(report.durable_work_settled(), Some(true));
            assert_eq!(report.steps_finished_late(), Some(&[][..]));
            assert_eq!(report.release_status(), Some(RELEASED));
            assert!(hosted.finish_durable_work());
            drop(hosted);

            let db = Database::open(&path).expect("reopen");
            let embedded = ExecutionService::start(db.clone(), ServerConfig::default())
                .expect("embedded start");
            assert_eq!(embedded.hosted_options(), None);
            assert_eq!(embedded.shutdown(), ShutdownResult::Stopped);
            let report = embedded.shutdown_coordinator().project_shutdown_report();
            assert_eq!(report.durable_work_settled(), None);
            assert_eq!(report.steps_finished_late(), None);
            assert_eq!(report.release_status(), None);
            assert!(!embedded.finish_durable_work());
            drop((embedded, db));
            cleanup.checked_cleanup().expect("clean up");
        });
    }

    /// A log output that notes when the sink's writer lets go of it, which is when the log closed.
    struct LogOutput(Arc<AtomicBool>);

    impl std::io::Write for LogOutput {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Drop for LogOutput {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    /// Lets a held commit and every armed hold go, before the service is dropped.
    struct Release(grax_storage::FaultPlan, Vec<Arc<TestGate>>);

    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release_blocked_commit();
            self.1.iter().for_each(|gate| gate.open());
        }
    }

    /// A hosted service over a gated database, with every seam the durable-work tests use. Fields
    /// drop in this order.
    struct Run {
        release: Release,
        service: Arc<ExecutionService>,
        claim: ActiveServiceClaim,
        path: PathBuf,
        events: Receiver<TestEvent>,
        /// Set once the host log this run adopted has closed; `None` if it adopted none.
        log_closed: Option<Arc<AtomicBool>>,
        _scratch: Scratch,
    }

    type Write = Pin<Box<dyn Future<Output = Result<(), ServerWriteError>>>>;

    impl Run {
        fn start(tag: &str, writer_hook: WriterHook, plan: grax_storage::FaultPlan) -> Run {
            Run::start_with(tag, writer_hook, plan, HostedOptions::default())
        }

        fn start_with(
            tag: &str,
            writer_hook: WriterHook,
            plan: grax_storage::FaultPlan,
            options: HostedOptions,
        ) -> Run {
            let scheduler = grax::SchedulerConfig::default();
            Run::start_scheduled(tag, writer_hook, plan, options, scheduler)
        }

        fn start_scheduled(
            tag: &str,
            writer_hook: WriterHook,
            plan: grax_storage::FaultPlan,
            options: HostedOptions,
            scheduler: grax::SchedulerConfig,
        ) -> Run {
            let mut run = Run::start_unlogged(tag, writer_hook, plan, options, scheduler);
            run.adopt_log();
            run
        }

        /// A run with no host log, for a test that adopts its own.
        fn unlogged(tag: &str) -> Run {
            Run::start_unlogged(
                tag,
                WriterHook::default(),
                grax_storage::FaultPlan::new(),
                HostedOptions::default(),
                grax::SchedulerConfig::default(),
            )
        }

        fn adopt_log(&mut self) {
            let closed = Arc::new(AtomicBool::new(false));
            let governor = self.service.db_cell().clone_db().governor().clone();
            let closer = LogCloser::start().expect("closer");
            let (writer, monitor) = HostLogWriter::new(LogOutput(Arc::clone(&closed)));
            let sink = LogSink::with_writer(&governor, LogConfig::default(), writer).expect("sink");
            self.service
                .adopt_host_log(closer.attach(sink, monitor).expect("attach"))
                .expect("adopted");
            self.log_closed = Some(closed);
        }

        fn log_closed(&self) -> Option<bool> {
            let closed = self.log_closed.as_ref()?;
            Some(closed.load(Ordering::SeqCst))
        }

        fn start_unlogged(
            tag: &str,
            writer_hook: WriterHook,
            plan: grax_storage::FaultPlan,
            options: HostedOptions,
            scheduler: grax::SchedulerConfig,
        ) -> Run {
            let cleanup = temporary(tag);
            let path = cleanup.path().expect("reserved path");
            let storage =
                grax_storage::Database::create_with_fault_plan_for_test(&path, plan.clone())
                    .expect("create gated storage");
            let db = Database::from_storage_with_scheduler_config_for_test(storage, scheduler)
                .expect("wrap gated database");
            let claim = db.storage().serving_claim().clone();
            let (events_tx, events) = mpsc::channel();
            let service = ExecutionService::start_hooked(
                db,
                ServerConfig::default(),
                TestHook::default(),
                writer_hook,
                Lifecycle::new_with_test_event_sender(events_tx),
                Some(options),
            )
            .expect("hosted start");
            Run {
                release: Release(plan, Vec::new()),
                service,
                claim,
                path,
                events,
                log_closed: None,
                _scratch: Scratch(cleanup),
            }
        }

        fn new(tag: &str) -> Run {
            Run::start(tag, WriterHook::default(), grax_storage::FaultPlan::new())
        }

        fn lifecycle(&self) -> Lifecycle {
            self.service.shutdown_coordinator().lifecycle()
        }

        fn fail(&self, op: DurableOp) {
            self.lifecycle().arm_durable_fault(op, None, true);
        }

        fn hold(&mut self, op: DurableOp, then_fail: bool) -> Arc<TestGate> {
            let gate = TestGate::new();
            self.release.1.push(Arc::clone(&gate));
            self.lifecycle()
                .arm_durable_fault(op, Some(Arc::clone(&gate)), then_fail);
            gate
        }

        /// Register and enqueue one write.
        fn write(&self) -> Write {
            let service = Arc::clone(&self.service);
            let mut write: Write = Box::pin(async move {
                service
                    .execute_write("CREATE (:L)".to_owned(), HashMap::new())
                    .await
                    .map(drop)
            });
            assert!(poll_once(&mut write).is_pending());
            write
        }

        /// One write, to its end. It may finish at its first poll, so nothing is asserted there.
        fn commit(&self, runtime: &tokio::runtime::Runtime) {
            runtime
                .block_on(
                    self.service
                        .execute_write("CREATE (:L)".to_owned(), HashMap::new()),
                )
                .expect("write");
        }

        /// A write that has passed the point of no return and is held there.
        fn held_commit(&self) -> Write {
            self.release.0.arm_blocked_commit();
            let write = self.write();
            self.release.0.wait_until_blocked_commit_arrived();
            write
        }

        /// Shut down, expecting only the release step to fail, on `detail`, and the claim to go.
        fn shut_down_unreleased(&self, status: ReleaseStatus, detail: CloseDetail) {
            let report = shut_down(&self.service)
                .recv_timeout(BOUND)
                .expect("shutdown returns");
            self.assert_unreleased(&report, status, detail);
        }

        fn assert_unreleased(
            &self,
            report: &ShutdownReport,
            status: ReleaseStatus,
            detail: CloseDetail,
        ) {
            assert_eq!(report.failed_step(), Some(ShutdownStep::ReleaseBackend));
            assert_eq!(report.step_outcomes(), steps_except(&[unreleased(detail)]));
            assert_eq!(report.release_status(), Some(status));
            assert!(!self.claim.is_active(), "the claim is held");
        }

        /// Take the storage handle a close gave back, see that it reads, and close it.
        fn close_retained_storage(&self) {
            assert!(path_is_claimed_for_test(&self.path).expect("resolve"));
            let Some(RetainedDatabase::Storage(storage)) = self.service.take_retained_database()
            else {
                panic!("the storage handle was not kept");
            };
            assert!(
                self.service.take_retained_database().is_none(),
                "given once"
            );
            drop(storage.begin_read().expect("the kept handle still reads"));
            let database = RetainedDatabase::Storage(storage);
            let closed = close_database(database, CloseLimits::default());
            assert_eq!(closed.status, RELEASED);
            assert!(!path_is_claimed_for_test(&self.path).expect("resolve"));
        }

        /// Through a handle that is gone again when this returns.
        fn scheduler_state(&self) -> grax::SchedulerState {
            self.service.db_cell().clone_db().scheduler_state()
        }

        fn report(&self) -> ShutdownReport {
            self.service
                .shutdown_coordinator()
                .project_shutdown_report()
        }

        /// The log open and the database still the service's.
        fn assert_left_open(&self) {
            assert_ne!(self.log_closed(), Some(true), "log closed");
            assert!(!self.service.db_cell().is_released());
            assert!(!self.service.read_executor_db_cell().is_released());
            assert!(self.claim.is_active());
        }

        fn assert_released(&self) {
            assert_ne!(self.log_closed(), Some(false), "log open");
            assert!(self.service.db_cell().is_released());
            assert!(self.service.read_executor_db_cell().is_released());
            assert_eq!(self.report().release_status(), Some(RELEASED));
            assert!(!self.claim.is_active(), "the claim is held");
            drop(Database::open(&self.path).expect("the database is closed"));
        }
    }

    /// All nine steps, completed except for `others`.
    fn steps_except(others: &[(ShutdownStep, StepOutcome)]) -> Vec<(ShutdownStep, StepOutcome)> {
        ShutdownStep::ALL
            .iter()
            .map(|&step| {
                let other = others.iter().find(|other| other.0 == step);
                (step, other.map_or(StepOutcome::Completed, |other| other.1))
            })
            .collect()
    }

    const RELEASED: ReleaseStatus = ReleaseStatus::Released { overran: false };
    const PANICKED: StepOutcome = StepOutcome::Failed(FailureCause::Panicked);
    const SHARED: CloseDetail = CloseDetail::StorageRefused {
        shared_handle: true,
        open_reads: false,
        writer_active: false,
        scheduler_registered: false,
    };
    const fn unreleased(detail: CloseDetail) -> (ShutdownStep, StepOutcome) {
        let cause = FailureCause::Close(detail);
        (ShutdownStep::ReleaseBackend, StepOutcome::Failed(cause))
    }
    const UNRELEASED: (ShutdownStep, StepOutcome) = (
        ShutdownStep::ReleaseBackend,
        StepOutcome::Failed(FailureCause::ActionFailed),
    );
    const ALL_OPERATIONS: [DurableOp; 5] = [
        DurableOp::Seal,
        DurableOp::Cancel,
        DurableOp::Commits,
        DurableOp::Scheduler,
        DurableOp::Writer,
    ];

    #[test]
    fn unfinished_commits_hold_back_every_later_step() {
        bounded(|| {
            let session = crate::querylog_capture::begin_session();
            let run = Run::new("unfinished-commits");
            run.fail(DurableOp::Commits);
            let write = run.held_commit();

            let shutdown = shut_down(&run.service);
            wait_until_parked(&run.events, WorkClass::Writer);

            assert_eq!(run.service.shutdown_coordinator().barriers().len(), 4);
            assert_eq!(run.scheduler_state(), grax::SchedulerState::Running);
            assert_eq!(run.lifecycle().durable_runs(), ALL_OPERATIONS[..2]);
            run.assert_left_open();
            run.release.0.release_blocked_commit();
            runtime().block_on(write).expect("the commit's own outcome");
            let report = shutdown.recv_timeout(BOUND).expect("shutdown returns");

            assert_eq!(
                report.step_outcomes(),
                steps_except(&[(ShutdownStep::FinishCommits, PANICKED)])
            );
            assert_eq!(report.failed_step(), Some(ShutdownStep::FinishCommits));
            let late = [ShutdownStep::FinishCommits];
            assert_eq!(report.steps_finished_late(), Some(&late[..]));
            assert_eq!(report.durable_work_settled(), Some(true));
            assert_eq!(run.lifecycle().durable_runs(), ALL_OPERATIONS);
            let writes = report.writes_at_shutdown().expect("recorded");
            assert_eq!(writes.entries().len(), 1);
            assert_eq!(writes.entries()[0].status(), WriteStatus::Committed);
            let logged = session.events().into_iter().filter(|event| {
                event
                    .get(crate::querylog_capture::TARGET_KEY)
                    .map(String::as_str)
                    == Some(crate::querylog_capture::TARGET_WRITE_OUTCOME)
            });
            assert_eq!(logged.count(), 1);
            run.assert_released();
        });
    }

    #[test]
    fn a_failed_join_is_run_by_the_next_step_first() {
        bounded(|| {
            let run = Run::new("failed-join");
            run.fail(DurableOp::Scheduler);
            run.fail(DurableOp::Writer);
            let runtime = runtime();
            let hold = run.service.hold_reads_until_dropped();
            let _context = runtime.enter();
            let mut read = Box::pin(
                run.service
                    .execute_read("RETURN 1".to_owned(), HashMap::new()),
            );
            assert!(poll_once(&mut read).is_pending());

            let shutdown = shut_down(&run.service);
            wait_until_parked(&run.events, WorkClass::Reader);

            // The drain has started, so the scheduler was joined before it.
            assert_ne!(run.scheduler_state(), grax::SchedulerState::Running);
            assert_eq!(run.lifecycle().durable_runs(), ALL_OPERATIONS[..4]);
            drop(hold);
            drop(runtime.block_on(read));
            let report = shutdown.recv_timeout(BOUND).expect("shutdown returns");

            assert_eq!(
                report.step_outcomes(),
                steps_except(&[
                    (ShutdownStep::StopScheduler, PANICKED),
                    (ShutdownStep::JoinWriter, PANICKED),
                ])
            );
            let late = [ShutdownStep::StopScheduler, ShutdownStep::JoinWriter];
            assert_eq!(report.steps_finished_late(), Some(&late[..]));
            assert_eq!(report.durable_work_settled(), Some(true));
            assert_eq!(run.lifecycle().durable_runs(), ALL_OPERATIONS);
            run.assert_released();
        });
    }

    #[test]
    fn a_failure_after_the_real_work_leaves_it_done() {
        bounded(|| {
            let run = Run::new("failure-after-work");
            run.service
                .shutdown_coordinator()
                .arm_fault_for_test(FaultPoint::ActionReturned(ShutdownStep::JoinWriter));

            let report = shut_down(&run.service)
                .recv_timeout(BOUND)
                .expect("shutdown returns");

            assert_eq!(
                report.step_outcomes(),
                steps_except(&[(ShutdownStep::JoinWriter, PANICKED)])
            );
            assert_eq!(report.steps_finished_late(), Some(&[][..]));
            assert_eq!(report.durable_work_settled(), Some(true));
            assert_eq!(run.lifecycle().durable_runs(), ALL_OPERATIONS);
            run.assert_released();
        });
    }

    /// A host log with nothing to write, its sink reserved from `governor`.
    fn host_log(governor: &MemoryGovernor) -> HostLog {
        let closer = LogCloser::start().expect("closer");
        let (writer, monitor) = HostLogWriter::new(std::io::sink());
        let sink = LogSink::with_writer(governor, LogConfig::default(), writer).expect("sink");
        closer.attach(sink, monitor).expect("attach")
    }

    #[test]
    fn a_scrape_shows_what_an_adopted_log_s_sink_had_dropped() {
        struct Held(std::sync::mpsc::Receiver<()>);
        impl std::io::Write for Held {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                let _ = self.0.recv();
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        bounded(|| {
            let run = Run::unlogged("log-drops");
            let sinks = MemoryGovernor::new(256 << 20);
            let closer = LogCloser::start().expect("closer");
            let (release, held) = std::sync::mpsc::channel();
            let (writer, monitor) = HostLogWriter::new(Held(held));
            let config = LogConfig {
                channel_capacity: 1,
                max_log_event_bytes: 64,
            };
            let sink = LogSink::with_writer(&sinks, config, writer).expect("sink");
            let mut records = sink.writer();
            for _ in 0..10 {
                std::io::Write::write_all(&mut records, b"event").expect("enqueue");
            }
            drop((records, release));
            let dropped = sink.dropped();
            assert!(dropped >= 8);

            run.service
                .adopt_host_log(closer.attach(sink, monitor).expect("attach"))
                .expect("adopted");

            let scrape = run.service.sampler().render(std::time::Instant::now());
            let wanted = format!("store_log_records_dropped_total {dropped}");
            assert!(scrape.lines().any(|line| line == wanted), "{wanted}");

            shut_down(&run.service)
                .recv_timeout(BOUND)
                .expect("shutdown returns");
            run.assert_released();
        });
    }

    #[test]
    fn an_operation_that_keeps_failing_leaves_logs_open_and_cells_full() {
        bounded(|| {
            let run = Run::unlogged("keeps-failing");
            // `JoinWriter`, then `JoinLog` running it first.
            run.fail(DurableOp::Writer);
            run.fail(DurableOp::Writer);
            let sinks = MemoryGovernor::new(256 << 20);
            run.service
                .adopt_host_log(host_log(&sinks))
                .expect("adopted");
            let held = sinks.in_use_by(MemoryOwner::Logging);
            assert!(held > 0);

            let report = shut_down(&run.service)
                .recv_timeout(BOUND)
                .expect("shutdown returns");

            assert_eq!(report.status(), ShutdownStatus::Failed);
            assert_eq!(
                report.step_outcomes(),
                steps_except(&[
                    (ShutdownStep::JoinWriter, PANICKED),
                    (ShutdownStep::JoinLog, PANICKED),
                    UNRELEASED,
                ])
            );
            assert_eq!(report.log_outcomes(), None);
            assert_eq!(sinks.in_use_by(MemoryOwner::Logging), held);
            assert_eq!(report.durable_work_settled(), Some(false));
            assert_eq!(report.release_status(), Some(ReleaseStatus::NotCompleted));
            run.assert_left_open();

            run.fail(DurableOp::Writer);
            assert!(!run.service.finish_durable_work(), "the retry unwound");
            run.assert_left_open();
            assert!(run.service.finish_durable_work());
            assert_eq!(sinks.in_use_by(MemoryOwner::Logging), held);
            assert_eq!(run.report(), report, "the report is as published");
            run.assert_left_open();

            // Nothing was closed, so there is nothing to take, and only the service lets go.
            assert!(run.service.take_retained_database().is_none());
            drop(report);
            run.assert_left_open();
            let Run {
                service,
                claim,
                path,
                ..
            } = run;
            while Arc::strong_count(&service) != 1 {
                std::thread::yield_now();
            }
            assert!(path_is_claimed_for_test(&path).expect("resolve"));
            drop(service);
            assert!(!claim.is_active(), "the claim outlived the service");
            assert!(!path_is_claimed_for_test(&path).expect("resolve"));
        });
    }

    #[test]
    fn a_late_seal_records_before_it_cancels() {
        bounded(|| {
            use ShutdownStep::{CancelWork, CloseAdmission};
            let cases: [(&[DurableOp], &[ShutdownStep]); 3] = [
                (&[DurableOp::Seal], &[CloseAdmission]),
                // `CancelWork` cannot seal either, so `FinishCommits` is first to.
                (
                    &[DurableOp::Seal, DurableOp::Seal],
                    &[CloseAdmission, CancelWork],
                ),
                // Sealed, with the cancellation itself skipped.
                (&[DurableOp::Cancel], &[CancelWork]),
            ];
            for (faults, failed) in cases {
                let run = Run::new("late-seal");
                faults.iter().for_each(|&op| run.fail(op));
                let held = run.held_commit();
                let queued = run.write();

                let shutdown = shut_down(&run.service);
                let queued = runtime().block_on(queued);
                assert!(
                    matches!(queued, Err(ServerWriteError::Cancelled)),
                    "cancelled with the commit still held: {queued:?}"
                );
                run.release.0.release_blocked_commit();
                runtime().block_on(held).expect("the commit's own outcome");
                let report = shutdown.recv_timeout(BOUND).expect("shutdown returns");

                let panicked: Vec<_> = failed.iter().map(|&step| (step, PANICKED)).collect();
                assert_eq!(report.step_outcomes(), steps_except(&panicked));
                assert_eq!(report.steps_finished_late(), Some(failed));
                assert_eq!(report.durable_work_settled(), Some(true));
                let writes = report.writes_at_shutdown().expect("recorded");
                let mut statuses: Vec<_> = writes.entries().iter().map(|e| e.status()).collect();
                statuses.sort_by_key(|status| *status == WriteStatus::Committed);
                assert_eq!(statuses, [WriteStatus::Failed, WriteStatus::Committed]);
                assert_eq!(writes.unpublished(), 0);
            }
        });
    }

    /// A handle of its own to the service's storage. Drop it before the release.
    fn storage_of(run: &Run) -> grax_storage::Database {
        run.service.db_cell().clone_db().storage().clone()
    }

    fn assert_sealed(storage: &grax_storage::Database) {
        let refused = storage.maintain();
        assert!(
            matches!(refused, Err(StorageError::Cancelled)),
            "not sealed"
        );
    }

    #[test]
    fn a_hosted_shutdown_seals_the_storage_and_an_accepted_index_build_still_commits() {
        bounded(|| {
            let mut run = Run::new("sealed-ticks");
            let runtime = runtime();
            let held = run.held_commit();
            let service = Arc::clone(&run.service);
            let mut index: Pin<Box<dyn Future<Output = Result<(), String>>>> =
                Box::pin(async move {
                    let mut lane = None;
                    service
                        .execute_query(
                            QueryMode::Write,
                            "CREATE INDEX ON :L(name)".to_owned(),
                            HashMap::new(),
                            None,
                            &mut lane,
                        )
                        .await
                        .map(drop)
                        .map_err(|error| format!("{error:?}"))
                });
            assert!(poll_once(&mut index).is_pending());
            // After the seal and before anything is cancelled.
            let cancel = run.hold(DurableOp::Cancel, false);

            let shutdown = shut_down(&run.service);
            cancel.wait_until_arrived();
            let storage = storage_of(&run);
            assert_sealed(&storage);
            run.release.0.release_blocked_commit();
            runtime.block_on(held).expect("the held commit");
            // It commits with no tick able to start: no accepted write waits for one.
            runtime.block_on(index).expect("the queued index");

            // The seal binds every scheduler of the database. A second can only be spawned once
            // the service's own, the one a database allows, is gone.
            let db = run.service.db_cell().clone_db();
            db.begin_shutdown();
            db.join().expect("the service's scheduler");
            drop(db);
            // Work that is due, whatever the service's scheduler left.
            storage.create_index_named("L", "other").expect("a new job");
            let second = IndexScheduler::spawn(Arc::new(storage.clone())).expect("spawn");
            let watchdog = Instant::now() + BOUND;
            while second.parks() == 0 && second.segments_started() == 0 {
                assert!(Instant::now() < watchdog, "the worker did nothing");
                std::thread::yield_now();
            }
            assert_eq!(second.segments_started(), 0, "a tick started");
            second.begin_shutdown();
            second.join().expect("the second scheduler");
            drop(second);
            drop(storage);
            cancel.open();

            let report = shutdown.recv_timeout(BOUND).expect("shutdown returns");
            assert_eq!(report.step_outcomes(), steps_except(&[]));
            assert_eq!(report.release_status(), Some(RELEASED));
        });
    }

    #[test]
    fn a_seal_that_fails_first_is_made_on_the_recovery_route() {
        bounded(|| {
            let mut run = Run::new("sealed-late");
            run.fail(DurableOp::Seal);
            let commits = run.hold(DurableOp::Commits, false);

            let shutdown = shut_down(&run.service);
            commits.wait_until_arrived();
            let storage = storage_of(&run);
            assert_sealed(&storage);
            drop(storage);
            commits.open();

            let report = shutdown.recv_timeout(BOUND).expect("shutdown returns");
            assert_eq!(
                report.step_outcomes(),
                steps_except(&[(ShutdownStep::CloseAdmission, PANICKED)])
            );
            assert_eq!(report.release_status(), Some(RELEASED));
        });
    }

    #[test]
    fn an_embedded_shutdown_leaves_the_database_unsealed() {
        bounded(|| {
            let cleanup = temporary("unsealed");
            let db = Database::create(cleanup.path().expect("reserved path")).expect("create");
            let service =
                ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");

            shut_down(&service)
                .recv_timeout(BOUND)
                .expect("shutdown returns");

            db.storage().maintain().expect("still compacts");
            drop(db);
            drop(service);
            drop(Scratch(cleanup));
        });
    }

    type Compaction = Pin<Box<dyn Future<Output = Result<MaintenanceReport, CompactionError>>>>;

    fn compaction(service: &Arc<ExecutionService>) -> Compaction {
        let service = Arc::clone(service);
        Box::pin(async move { service.compact().await })
    }

    /// A compaction started and held in the engine until the pause is released or dropped.
    fn held_compaction(run: &Run) -> (MaintenancePause, Compaction) {
        let pause = run.release.0.arm_maintenance_pause(MaintenancePoint::InRun);
        let mut running = compaction(&run.service);
        assert!(poll_once(&mut running).is_pending());
        assert!(pause.wait_until_paused(BOUND), "the run did not arrive");
        (pause, running)
    }

    /// The caller's report of a run that shutdown cancelled in the engine.
    fn assert_stopped(running: Compaction) {
        let report = runtime().block_on(running).expect("a report");
        assert!(
            matches!(report.end, MaintenanceEnd::Stopped { .. }),
            "{:?}",
            report.end
        );
    }

    /// Every step completed but those in `panicked`, and the database closed.
    fn assert_shut_down(
        report: Receiver<ShutdownReport>,
        panicked: &[ShutdownStep],
    ) -> ShutdownReport {
        let report = report.recv_timeout(BOUND).expect("shutdown returns");
        let panicked: Vec<_> = panicked.iter().map(|&step| (step, PANICKED)).collect();
        assert_eq!(report.step_outcomes(), steps_except(&panicked));
        assert_eq!(report.release_status(), Some(RELEASED));
        if panicked.is_empty() {
            assert_eq!(report.status(), ShutdownStatus::Stopped);
        }
        report
    }

    #[test]
    fn a_hosted_service_compacts_and_admits_the_next_compaction() {
        bounded(|| {
            let run = Run::new("compact");
            run.commit(&runtime());
            for _ in 0..2 {
                let report = runtime().block_on(run.service.compact()).expect("a report");
                assert!(matches!(report.end, MaintenanceEnd::Completed(_)));
            }
            assert_shut_down(shut_down(&run.service), &[]);
            run.assert_released();
        });
    }

    #[test]
    fn a_service_not_started_hosted_refuses_to_compact() {
        bounded(|| {
            let cleanup = temporary("unhosted-compaction");
            let db = Database::create(cleanup.path().expect("reserved path")).expect("create");
            let service = ExecutionService::start(db, ServerConfig::default()).expect("start");

            let refused = runtime().block_on(service.compact());

            assert!(
                matches!(refused, Err(CompactionError::NotHosted)),
                "{refused:?}"
            );
            drop(service);
            drop(Scratch(cleanup));
        });
    }

    #[test]
    fn a_second_compaction_is_refused_while_one_runs() {
        bounded(|| {
            let run = Run::new("one-at-a-time");
            let (pause, running) = held_compaction(&run);

            let second = runtime().block_on(run.service.compact());

            assert!(
                matches!(second, Err(CompactionError::AlreadyRunning)),
                "{second:?}"
            );
            pause.release();
            runtime().block_on(running).expect("the first runs on");
        });
    }

    #[test]
    fn a_compaction_that_won_its_submission_is_joined_by_shutdown() {
        bounded(|| {
            let mut run = Run::new("submitted-compaction");
            let submitted = TestGate::new();
            run.release.1.push(Arc::clone(&submitted));
            let gate = Arc::clone(&submitted);
            *run.service.operator().before_spawn.lock().unwrap() =
                Some(Box::new(move || gate.enter()));
            let service = Arc::clone(&run.service);
            let (result_tx, result) = mpsc::channel();
            std::thread::spawn(move || {
                let result = runtime().block_on(service.compact());
                drop(result_tx.send(result));
            });
            submitted.wait_until_arrived();

            let shutdown = shut_down(&run.service);
            while run.events.recv_timeout(BOUND).expect("the seal waits")
                != TestEvent::HandoffSealWaitParked(1)
            {}
            submitted.open();

            // Spawned after the storage was sealed, so it is turned away there.
            let result = result.recv_timeout(BOUND).expect("a result");
            assert!(
                matches!(
                    result,
                    Err(CompactionError::Refused(MaintenanceError::Storage(
                        StorageError::Cancelled
                    )))
                ),
                "{result:?}"
            );
            assert_shut_down(shutdown, &[]);
            let after = runtime().block_on(run.service.compact());
            assert!(
                matches!(after, Err(CompactionError::ShuttingDown)),
                "{after:?}"
            );
        });
    }

    #[test]
    fn shutdown_waits_for_the_registration_of_a_request_with_no_thread() {
        bounded(|| {
            let run = Run::new("registered-only");
            let registration = run
                .lifecycle()
                .register_work(WorkKind::Compaction, CancellationToken::new())
                .expect("registered");

            let shutdown = shut_down(&run.service);
            assert!(
                shutdown.recv_timeout(DEADLINE).is_err(),
                "shutdown did not wait"
            );
            drop(registration);

            assert_shut_down(shutdown, &[]);
        });
    }

    #[test]
    fn shutdown_waits_for_the_thread_of_a_finished_compaction() {
        bounded(|| {
            let mut run = Run::new("unended-thread");
            let ending = TestGate::new();
            run.release.1.push(Arc::clone(&ending));
            let gate = Arc::clone(&ending);
            *run.service.operator().before_end.lock().unwrap() =
                Some(Box::new(move || gate.enter()));
            runtime().block_on(run.service.compact()).expect("a report");
            ending.wait_until_arrived();

            let shutdown = shut_down(&run.service);
            assert!(
                shutdown.recv_timeout(DEADLINE).is_err(),
                "shutdown did not wait"
            );
            ending.open();

            assert_shut_down(shutdown, &[]);
        });
    }

    #[test]
    fn a_dropped_wait_does_not_stop_the_compaction() {
        bounded(|| {
            let run = Run::new("dropped-wait");
            run.commit(&runtime());
            let (pause, running) = held_compaction(&run);
            drop(running);
            // A cancelled run would take no further step.
            let next_step = run
                .release
                .0
                .arm_maintenance_pause(MaintenancePoint::BetweenSteps);
            pause.release();
            assert!(next_step.wait_until_paused(BOUND), "the run stopped");
            next_step.release();

            let report = loop {
                match runtime().block_on(run.service.compact()) {
                    Err(CompactionError::AlreadyRunning) => std::thread::yield_now(),
                    admitted => break admitted,
                }
            };
            report.expect("the next compaction");
            run.commit(&runtime());
        });
    }

    #[test]
    fn shutdown_waits_for_a_compaction_held_in_the_engine() {
        bounded(|| {
            let mut run = Run::new("held-compaction");
            run.commit(&runtime());
            let (pause, running) = held_compaction(&run);
            // Reached once the run's token is cancelled.
            let commits = run.hold(DurableOp::Commits, false);

            let shutdown = shut_down(&run.service);
            commits.wait_until_arrived();
            commits.open();
            assert!(
                shutdown.recv_timeout(DEADLINE).is_err(),
                "shutdown did not wait"
            );
            run.assert_left_open();
            pause.release();

            assert_stopped(running);
            assert_shut_down(shutdown, &[]);
            run.assert_released();
        });
    }

    #[test]
    fn writes_queued_behind_a_compaction_are_cancelled_and_do_not_hold_shutdown() {
        bounded(|| {
            let mut run = Run::new("queued-behind");
            let commits = run.hold(DurableOp::Commits, false);
            let (pause, running) = held_compaction(&run);
            let write = run.write();
            let service = Arc::clone(&run.service);
            let mut index: Pin<Box<dyn Future<Output = Result<(), String>>>> =
                Box::pin(async move {
                    let mut lane = None;
                    service
                        .execute_query(
                            QueryMode::Write,
                            "CREATE INDEX ON :L(name)".to_owned(),
                            HashMap::new(),
                            None,
                            &mut lane,
                        )
                        .await
                        .map(drop)
                        .map_err(|error| format!("{error:?}"))
                });
            assert!(poll_once(&mut index).is_pending());

            let shutdown = shut_down(&run.service);
            // Both end while the run still holds the lane.
            let write = runtime().block_on(write);
            assert!(
                matches!(write, Err(ServerWriteError::Cancelled)),
                "{write:?}"
            );
            let index = runtime().block_on(index).expect_err("cancelled");
            assert!(index.contains("Cancelled"), "{index}");
            // The run's own cancellation is the last made; the step after it shows it was.
            commits.wait_until_arrived();
            pause.release();
            commits.open();

            assert_stopped(running);
            assert_shut_down(shutdown, &[]);
        });
    }

    type Statement = Pin<Box<dyn Future<Output = Result<(), String>>>>;

    /// `src` sent through the service, under `deadline` if there is one.
    fn statement(
        service: &Arc<ExecutionService>,
        src: &str,
        deadline: Option<Duration>,
    ) -> Statement {
        let service = Arc::clone(service);
        let src = src.to_owned();
        Box::pin(async move {
            let deadline = deadline.map(Deadline::after);
            let control = ExecutionControl::new(CancellationToken::new(), deadline);
            let mut lane = None;
            service
                .execute_query_controlled(
                    QueryMode::Write,
                    src,
                    HashMap::new(),
                    None,
                    &mut lane,
                    control,
                )
                .await
                .map(drop)
                .map_err(|error| format!("{error:?}"))
        })
    }

    /// The indexed properties.
    fn indexed(run: &Run) -> Vec<String> {
        let db = run.service.db_cell().clone_db();
        let indexes = db.indexes().expect("the indexes");
        indexes.value().iter().map(|i| i.property.clone()).collect()
    }

    #[test]
    fn index_statements_and_profiled_writes_wait_for_a_compaction() {
        bounded(|| {
            let run = Run::new("statements-wait");
            run.commit(&runtime());
            for (src, after) in [
                ("CREATE INDEX ON :L(name)", &["name"][..]),
                ("DROP INDEX ON :L(name)", &[]),
                ("PROFILE CREATE (:L)", &[]),
            ] {
                let (pause, running) = held_compaction(&run);
                let mut sent = statement(&run.service, src, None);
                assert!(poll_once(&mut sent).is_pending(), "{src}");
                // Not refused: it reaches the queue for the lane, which the run holds.
                wait_for_the_lane(&run);
                assert!(poll_once(&mut sent).is_pending(), "{src}");

                pause.release();
                runtime().block_on(running).expect("a report");
                runtime().block_on(sent).expect(src);
                assert_eq!(indexed(&run), after, "{src}");
            }
            assert_shut_down(shut_down(&run.service), &[]);
            run.assert_released();
        });
    }

    #[test]
    fn an_index_statement_that_expires_behind_a_compaction_stores_nothing() {
        bounded(|| {
            let run = Run::new("statements-expire");
            run.commit(&runtime());
            let kept = statement(&run.service, "CREATE INDEX ON :L(kept)", None);
            runtime().block_on(kept).expect("an index to drop");
            let (pause, running) = held_compaction(&run);
            // Long enough for the writer to take the job up before it expires.
            let deadline = Duration::from_secs(2);
            for src in ["CREATE INDEX ON :L(name)", "DROP INDEX ON :L(kept)"] {
                let sent = statement(&run.service, src, Some(deadline));
                let refused = runtime().block_on(sent).expect_err(src);
                assert!(refused.contains("DeadlineExceeded"), "{src}: {refused}");
            }
            pause.release();
            runtime().block_on(running).expect("a report");
            assert_eq!(indexed(&run), ["kept"]);
            assert_shut_down(shut_down(&run.service), &[]);
            run.assert_released();
        });
    }

    #[test]
    fn a_shutdown_refuses_an_index_statement_waiting_for_the_lane() {
        bounded(|| {
            for src in ["CREATE INDEX ON :L(name)", "DROP INDEX ON :L(name)"] {
                let mut run = Run::new("statements-shutdown");
                let commits = run.hold(DurableOp::Commits, false);
                run.commit(&runtime());
                let (pause, running) = held_compaction(&run);
                let mut sent = statement(&run.service, src, None);
                assert!(poll_once(&mut sent).is_pending(), "{src}");
                wait_for_the_lane(&run);

                let shutdown = shut_down(&run.service);
                // It ends while the run still holds the lane, so it cannot have stored anything.
                let refused = runtime().block_on(sent).expect_err(src);
                assert!(refused.contains("Cancelled"), "{src}: {refused}");
                // The run's own cancellation is the last made.
                commits.wait_until_arrived();
                pause.release();
                commits.open();
                assert_stopped(running);
                assert_shut_down(shutdown, &[]);
            }
        });
    }

    #[test]
    fn a_cancellation_skipped_at_its_step_is_made_before_the_wait() {
        bounded(|| {
            let mut run = Run::new("late-cancel");
            run.commit(&runtime());
            run.fail(DurableOp::Cancel);
            let commits = run.hold(DurableOp::Commits, false);
            let (pause, running) = held_compaction(&run);

            let shutdown = shut_down(&run.service);
            commits.wait_until_arrived();
            pause.release();
            commits.open();

            assert_stopped(running);
            let report = assert_shut_down(shutdown, &[ShutdownStep::CancelWork]);
            let operation = report.operation_at_shutdown().expect("an operation");
            assert_eq!(operation.outcome, OperationOutcome::Stopped);
        });
    }

    #[test]
    fn a_wait_that_unwound_is_made_by_the_next_step() {
        bounded(|| {
            let run = Run::new("unwound-wait");
            run.commit(&runtime());
            run.fail(DurableOp::Commits);
            let (pause, running) = held_compaction(&run);

            let shutdown = shut_down(&run.service);
            assert!(
                shutdown.recv_timeout(DEADLINE).is_err(),
                "shutdown did not wait"
            );
            run.assert_left_open();
            pause.release();

            assert_stopped(running);
            assert_shut_down(shutdown, &[ShutdownStep::FinishCommits]);
        });
    }

    #[test]
    fn a_late_close_waits_for_the_compaction() {
        bounded(|| {
            let run = Run::new("late-compaction");
            run.commit(&runtime());
            let (pause, running) = held_compaction(&run);
            // One for each step that would make the wait.
            run.shut_down_unfinished(DurableOp::Commits, 5);
            run.assert_left_open();

            let service = Arc::clone(&run.service);
            let (late_tx, late) = mpsc::channel();
            std::thread::spawn(move || late_tx.send(service.close_after_settlement()));
            assert!(late.recv_timeout(DEADLINE).is_err(), "it did not wait");
            run.assert_left_open();
            pause.release();

            let late = late.recv_timeout(BOUND).expect("the late close returns");
            let LateCloseStatus::Ran(late) = late else {
                panic!("{late:?}");
            };
            assert_eq!(late.release_status(), RELEASED);
            assert_stopped(running);
            run.assert_closed_late();
        });
    }

    #[test]
    fn a_panicking_compaction_is_reported_and_the_next_is_admitted() {
        bounded(|| {
            let run = Run::new("panicked-compaction");
            *run.service.operator().before_run.lock().unwrap() =
                Some(Box::new(|| panic!("injected operation panic")));

            let result = runtime().block_on(run.service.compact());

            assert!(
                matches!(result, Err(CompactionError::Panicked)),
                "{result:?}"
            );
            runtime()
                .block_on(run.service.compact())
                .expect("the next compaction");
            assert_shut_down(shut_down(&run.service), &[]);
        });
    }

    /// The lines of the operation events of this process, from every thread.
    static OPERATION_EVENTS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

    /// Makes the subscriber panic on each of them.
    static OPERATION_EVENTS_PANIC: AtomicBool = AtomicBool::new(false);

    struct OperationEvents;

    impl tracing::Subscriber for OperationEvents {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            metadata.target() == "grax_server::operation"
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Line(String);
            impl tracing::field::Visit for Line {
                fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn Debug) {
                    self.0.push_str(&format!("{}={value:?} ", field.name()));
                }
            }
            let mut line = Line(String::new());
            event.record(&mut line);
            OPERATION_EVENTS.lock().unwrap().push(line.0);
            assert!(!OPERATION_EVENTS_PANIC.load(Ordering::SeqCst), "{MARKER}");
        }
    }

    fn panicked_compaction_with_events() {
        tracing::subscriber::set_global_default(OperationEvents).expect("the only subscriber");
        let run = Run::new("logged-panic");
        *run.service.operator().before_run.lock().unwrap() = Some(Box::new(|| panic!("{MARKER}")));

        let result = runtime().block_on(run.service.compact());

        assert!(
            matches!(result, Err(CompactionError::Panicked)),
            "{result:?}"
        );
        run.service.operator().join();
        let lines = OPERATION_EVENTS.lock().unwrap().clone();
        // The panic's warning, then the line every end has.
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(
            lines[0].contains("operation_panicked")
                && lines[0].contains("hosted.rs:")
                && !lines[0].contains(MARKER),
            "{lines:?}"
        );
    }

    #[test]
    fn a_panicked_compaction_is_logged_once_and_the_hook_says_nothing() {
        if let Some(lines) = in_child(
            "hosted::tests::a_panicked_compaction_is_logged_once_and_the_hook_says_nothing",
            panicked_compaction_with_events,
        ) {
            assert_eq!(lines, Vec::<String>::new());
        }
    }

    fn panicked_compaction_with_a_panicking_subscriber() {
        OPERATION_EVENTS_PANIC.store(true, Ordering::SeqCst);
        tracing::subscriber::set_global_default(OperationEvents).expect("the only subscriber");
        let run = Run::new("panicking-subscriber");
        *run.service.operator().before_run.lock().unwrap() = Some(Box::new(|| panic!("{MARKER}")));

        let result = runtime().block_on(run.service.compact());

        assert!(
            matches!(result, Err(CompactionError::Panicked)),
            "{result:?}"
        );
        run.service.operator().join();
        assert_eq!(OPERATION_EVENTS.lock().unwrap().len(), 2);
        runtime()
            .block_on(run.service.compact())
            .expect("the next compaction");
        assert_shut_down(shut_down(&run.service), &[]);
    }

    #[test]
    fn a_subscriber_that_panics_on_the_operation_event_harms_nothing() {
        if let Some(lines) = in_child(
            "hosted::tests::a_subscriber_that_panics_on_the_operation_event_harms_nothing",
            panicked_compaction_with_a_panicking_subscriber,
        ) {
            assert_eq!(lines, Vec::<String>::new());
        }
    }

    /// The generation and the reasons of the answer now.
    fn answer(service: &ExecutionService) -> (u64, Vec<Reason>) {
        let snapshot = service.readiness();
        (snapshot.generation, snapshot.evaluation.assessment.reasons)
    }

    /// The answer once the first poll is part of it, which is ready.
    fn ready(service: &ExecutionService) -> u64 {
        runtime().block_on(service.first_observation());
        let (generation, reasons) = answer(service);
        assert_eq!(reasons, []);
        generation
    }

    #[test]
    fn readiness_says_maintenance_while_an_engine_step_is_held() {
        bounded(|| {
            let run = Run::new("ready-maintenance");
            let before = ready(&run.service);
            let (pause, running) = held_compaction(&run);

            let (during, reasons) = answer(&run.service);
            assert_eq!(reasons, [Reason::Maintenance]);
            assert!(during > before);
            // What the poll asks the engine says nothing of the run.
            let db = run.service.db_cell().clone_db();
            assert!(matches!(db.can_accept_write(), StoreWriteCheck::Passed));
            assert!(matches!(db.can_read(), StoreReadCheck::Passed));
            assert_eq!(db.storage_health().state, StorageHealthState::Healthy);
            drop(db);

            pause.release();
            runtime().block_on(running).expect("a report");
            let (after, reasons) = answer(&run.service);
            assert_eq!(reasons, []);
            assert!(after > during);
            assert_shut_down(shut_down(&run.service), &[]);
            run.assert_released();
        });
    }

    #[test]
    fn a_stuck_engine_poll_does_not_hide_maintenance() {
        bounded(|| {
            let stuck = TestGate::new();
            let armed = Arc::new(AtomicBool::new(false));
            let (gate, block) = (Arc::clone(&stuck), Arc::clone(&armed));
            plant_poll_hook(
                move || {
                    if block.swap(false, Ordering::SeqCst) {
                        gate.enter();
                    }
                },
                BOUND,
            );
            let mut run = Run::new("ready-stuck-poll");
            run.release.1.push(Arc::clone(&stuck));
            ready(&run.service);
            armed.store(true, Ordering::SeqCst);
            stuck.wait_until_arrived();

            let (pause, running) = held_compaction(&run);

            assert!(answer(&run.service).1.contains(&Reason::Maintenance));
            pause.release();
            runtime().block_on(running).expect("a report");
            assert!(!answer(&run.service).1.contains(&Reason::Maintenance));
            stuck.open();
            assert_shut_down(shut_down(&run.service), &[]);
            run.assert_released();
        });
    }

    #[test]
    fn a_compaction_waiting_for_the_write_lane_is_no_reason() {
        bounded(|| {
            let (run, latch, arrived) = held_writer("ready-queued");
            ready(&run.service);
            let write = run.write();
            arrived.recv_timeout(BOUND).expect("the writer arrived");
            let mut running = compaction(&run.service);
            assert!(poll_once(&mut running).is_pending());
            wait_for_the_lane(&run);

            assert_eq!(answer(&run.service).1, []);

            latch.0.open();
            runtime().block_on(write).expect("written");
            runtime().block_on(running).expect("a report");
            assert_shut_down(shut_down(&run.service), &[]);
            run.assert_released();
        });
    }

    #[test]
    fn a_backup_adds_no_reason() {
        bounded(|| {
            let (run, latch, arrived) = held_writer("ready-backup");
            let _root = rooted(&run, "ready");
            ready(&run.service);
            let write = run.write();
            arrived.recv_timeout(BOUND).expect("the writer arrived");
            let backed = queued_backup(&run);

            assert_eq!(answer(&run.service).1, []);

            latch.0.open();
            runtime().block_on(write).expect("written");
            backed.recv_timeout(BOUND).expect("a result").expect("ok");
            assert_eq!(answer(&run.service).1, []);
            assert_shut_down(shut_down(&run.service), &[]);
            run.assert_released();
        });
    }

    #[test]
    fn maintenance_leaves_when_the_wait_for_open_reads_times_out() {
        bounded(|| {
            // The scheduler ticks once and waits, so no tick is what the run gives up on.
            let run = Run::start_scheduled(
                "ready-timeout",
                WriterHook::default(),
                grax_storage::FaultPlan::new(),
                HostedOptions::default(),
                quiesced_scheduler_config(),
            );
            ready(&run.service);
            let db = run.service.db_cell().clone_db();
            let watchdog = Instant::now() + BOUND;
            while db.scheduler_idle_waits() == 0 {
                assert!(Instant::now() < watchdog, "the scheduler never went idle");
                std::thread::yield_now();
            }
            let read = db.begin_read().expect("a read");
            let pause = run
                .release
                .0
                .arm_maintenance_pause(MaintenancePoint::ReadsClosed);
            let maintained = db.clone();
            let running = std::thread::spawn(move || {
                let limits = MaintenanceLimits {
                    drain_timeout: Duration::ZERO,
                    ..MaintenanceLimits::default()
                };
                maintained.maintain_with_cancel(limits, &CancellationToken::new())
            });
            assert!(pause.wait_until_paused(BOUND), "the run did not arrive");
            assert_eq!(answer(&run.service).1, [Reason::Maintenance]);

            pause.release();

            let refused = running.join().expect("the run");
            assert!(
                matches!(
                    &refused,
                    Err(MaintenanceError::Busy(busy)) if busy.cause == MaintenanceCause::ReadsOpen
                ),
                "{refused:?}"
            );
            assert_eq!(answer(&run.service).1, []);
            drop(read);
            drop(db);
        });
    }

    #[test]
    fn a_shutdown_that_finds_reads_refused_keeps_the_reason() {
        bounded(|| {
            let mut run = Run::new("ready-shutdown");
            ready(&run.service);
            let (pause, running) = held_compaction(&run);
            // Reached once the storage is sealed and the run cancelled.
            let commits = run.hold(DurableOp::Commits, false);

            let shutdown = shut_down(&run.service);
            commits.wait_until_arrived();
            assert!(answer(&run.service).1.contains(&Reason::Maintenance));
            commits.open();
            pause.release();
            assert_stopped(running);
            assert_shut_down(shutdown, &[]);

            assert!(run.service.db_cell().is_released());
            assert!(answer(&run.service).1.contains(&Reason::Maintenance));
        });
    }

    #[test]
    fn a_compaction_that_panics_during_shutdown_still_lets_it_close() {
        bounded(|| {
            let mut run = Run::new("panicked-at-shutdown");
            let held = TestGate::new();
            run.release.1.push(Arc::clone(&held));
            let gate = Arc::clone(&held);
            *run.service.operator().before_run.lock().unwrap() = Some(Box::new(move || {
                gate.enter();
                panic!("injected operation panic");
            }));
            let mut running = compaction(&run.service);
            assert!(poll_once(&mut running).is_pending());
            held.wait_until_arrived();

            let shutdown = shut_down(&run.service);
            assert!(
                shutdown.recv_timeout(DEADLINE).is_err(),
                "shutdown did not wait"
            );
            held.open();

            let result = runtime().block_on(running);
            assert!(
                matches!(result, Err(CompactionError::Panicked)),
                "{result:?}"
            );
            assert_shut_down(shutdown, &[]);
            run.assert_released();
        });
    }

    #[test]
    fn a_compaction_stopped_by_shutdown_is_counted_as_cancelled() {
        bounded(|| {
            let mut run = Run::new("counted-cancelled");
            run.commit(&runtime());
            let (pause, running) = held_compaction(&run);
            // Reached once the run has been cancelled.
            let commits = run.hold(DurableOp::Commits, false);
            let shutdown = shut_down(&run.service);
            commits.wait_until_arrived();
            pause.release();
            assert_stopped(running);
            commits.open();
            assert_shut_down(shutdown, &[]);

            let mut text = String::new();
            run.service.operator().metrics.write(&mut text);
            let compaction = "store_operator_requests_total{operation=\"compaction\",";
            let counted: Vec<_> = text
                .lines()
                .filter_map(|line| line.strip_prefix(compaction))
                .filter(|rest| !rest.ends_with(" 0"))
                .collect();
            assert_eq!(counted, ["outcome=\"cancelled\"} 1"]);
        });
    }

    /// The report of a shutdown that completed, and what it says of the operation it found.
    fn operation_reported(
        shutdown: Receiver<ShutdownReport>,
    ) -> (ShutdownReport, OperationAtShutdown) {
        let report = shutdown.recv_timeout(BOUND).expect("shutdown returns");
        assert_eq!(report.step_outcomes(), steps_except(&[]));
        let operation = report.operation_at_shutdown().expect("an operation");
        assert_eq!(operation.kind, OperationKind::Compaction);
        (report, operation)
    }

    /// A compaction held on its thread before storage is called, to be refused or to panic.
    fn compaction_held_before_the_engine(
        run: &mut Run,
        panics: bool,
    ) -> (Arc<TestGate>, Compaction) {
        let held = TestGate::new();
        run.release.1.push(Arc::clone(&held));
        let gate = Arc::clone(&held);
        *run.service.operator().before_run.lock().unwrap() = Some(Box::new(move || {
            gate.enter();
            assert!(!panics, "injected operation panic");
        }));
        let mut running = compaction(&run.service);
        assert!(poll_once(&mut running).is_pending());
        held.wait_until_arrived();
        (held, running)
    }

    #[test]
    fn the_shutdown_report_says_how_long_it_waited_for_a_stopped_compaction() {
        bounded(|| {
            let mut run = Run::new("reported-stopped");
            run.commit(&runtime());
            let (pause, running) = held_compaction(&run);
            let commits = run.hold(DurableOp::Commits, false);
            // Reached once the thread has been joined.
            let later = run.hold(DurableOp::Scheduler, false);

            let started = Instant::now();
            let shutdown = shut_down(&run.service);
            commits.wait_until_arrived();
            commits.open();
            assert!(
                shutdown.recv_timeout(DEADLINE).is_err(),
                "shutdown did not wait"
            );
            pause.release();
            later.wait_until_arrived();
            let joined = started.elapsed();
            // Time that is no part of the wait.
            assert!(shutdown.recv_timeout(DEADLINE).is_err(), "not held");
            later.open();

            assert_stopped(running);
            let (_, operation) = operation_reported(shutdown);
            assert_eq!(operation.outcome, OperationOutcome::Stopped);
            assert!(
                operation.waited >= DEADLINE && operation.waited <= joined,
                "{:?} of {joined:?}",
                operation.waited
            );
        });
    }

    #[test]
    fn the_shutdown_report_says_that_a_compaction_past_its_work_completed() {
        bounded(|| {
            let mut run = Run::new("reported-completed");
            run.commit(&runtime());
            let pause = run
                .release
                .0
                .arm_maintenance_pause(MaintenancePoint::AfterLaneRelease);
            let mut running = compaction(&run.service);
            assert!(poll_once(&mut running).is_pending());
            assert!(pause.wait_until_paused(BOUND), "the run did not arrive");
            let commits = run.hold(DurableOp::Commits, false);

            let shutdown = shut_down(&run.service);
            commits.wait_until_arrived();
            commits.open();
            pause.release();

            let report = runtime().block_on(running).expect("a report");
            assert!(matches!(report.end, MaintenanceEnd::Completed(_)));
            let (_, operation) = operation_reported(shutdown);
            assert_eq!(operation.outcome, OperationOutcome::Completed);
        });
    }

    #[test]
    fn the_shutdown_report_says_that_a_compaction_was_refused_or_panicked() {
        bounded(|| {
            for (panics, outcome) in [
                (false, OperationOutcome::Refused),
                (true, OperationOutcome::Panicked),
            ] {
                let mut run = Run::new("reported-no-report");
                let (held, running) = compaction_held_before_the_engine(&mut run, panics);
                let commits = run.hold(DurableOp::Commits, false);

                let shutdown = shut_down(&run.service);
                commits.wait_until_arrived();
                commits.open();
                held.open();

                runtime().block_on(running).expect_err("no report");
                assert_eq!(operation_reported(shutdown).1.outcome, outcome);
            }
        });
    }

    #[test]
    fn the_shutdown_report_says_that_a_compaction_had_not_ended() {
        bounded(|| {
            let mut run = Run::new("reported-unfinished");
            run.commit(&runtime());
            let (pause, running) = held_compaction(&run);
            // One for each step that would make the wait, the first held after the cancellation.
            let commits = run.hold(DurableOp::Commits, true);
            for _ in 0..4 {
                run.fail(DurableOp::Commits);
            }

            let started = Instant::now();
            let shutdown = shut_down(&run.service);
            commits.wait_until_arrived();
            assert!(shutdown.recv_timeout(DEADLINE).is_err(), "not held");
            commits.open();
            let report = shutdown.recv_timeout(BOUND).expect("shutdown returns");

            assert_eq!(report.durable_work_settled(), Some(false));
            let operation = report.operation_at_shutdown().expect("an operation");
            assert_eq!(operation.outcome, OperationOutcome::Unfinished);
            assert!(
                operation.waited >= DEADLINE && operation.waited <= started.elapsed(),
                "{:?}",
                operation.waited
            );
            pause.release();
            assert_stopped(running);
            assert!(matches!(
                run.service.close_after_settlement(),
                LateCloseStatus::Ran(_)
            ));
            // The published report stands.
            assert_eq!(run.report().operation_at_shutdown(), Some(operation));
        });
    }

    #[test]
    fn the_shutdown_report_says_nothing_of_a_compaction_it_never_cancelled() {
        bounded(|| {
            let run = Run::new("reported-uncancelled");
            run.commit(&runtime());
            let (pause, mut running) = held_compaction(&run);

            // One for each step that would make the cancellation.
            let report = run.shut_down_unfinished(DurableOp::Cancel, 6);

            assert_eq!(report.operation_at_shutdown(), None);
            assert!(poll_once(&mut running).is_pending(), "the run ended");
            pause.release();
            runtime().block_on(running).expect("a report");
            assert!(matches!(
                run.service.close_after_settlement(),
                LateCloseStatus::Ran(_)
            ));
        });
    }

    #[test]
    fn the_shutdown_report_says_nothing_of_a_compaction_that_had_ended() {
        bounded(|| {
            let run = Run::new("reported-none");
            runtime()
                .block_on(run.service.compact())
                .expect("a compaction");

            let report = shut_down(&run.service)
                .recv_timeout(BOUND)
                .expect("shutdown returns");

            assert_eq!(report.operation_at_shutdown(), None);
        });
    }

    /// A directory for backups, outside any database, removed on drop.
    struct Root(PathBuf);

    impl Root {
        fn new(tag: &str) -> Root {
            let base = std::env::temp_dir()
                .canonicalize()
                .expect("temporary directory");
            let path = base.join(format!("grax-hosted-root-{tag}-{}", std::process::id()));
            std::fs::create_dir(&path).expect("create the root");
            Root(path)
        }

        /// The names in it.
        fn names(&self) -> Vec<std::ffi::OsString> {
            let mut names: Vec<_> = std::fs::read_dir(&self.0)
                .expect("read the root")
                .map(|entry| entry.expect("entry").file_name())
                .collect();
            names.sort();
            names
        }
    }

    impl Drop for Root {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.0));
        }
    }

    fn rooted(run: &Run, tag: &str) -> Root {
        let root = Root::new(tag);
        run.service
            .adopt_backup_root(root.0.clone())
            .expect("adopt the root");
        root
    }

    /// Opens a writer's latch on drop, so that a failing test ends.
    struct Opened(Arc<Latch>);

    impl Drop for Opened {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    /// A hosted service whose writer stops with the write lane held until the latch is opened.
    fn held_writer(tag: &str) -> (Run, Opened, Receiver<()>) {
        let (arrived_tx, arrived) = mpsc::channel();
        let latch = Arc::new(Latch::new(arrived_tx));
        let hook = WriterHook {
            pre_drive_latch: Some(Arc::clone(&latch)),
            ..WriterHook::default()
        };
        let run = Run::start(tag, hook, grax_storage::FaultPlan::new());
        (run, Opened(latch), arrived)
    }

    /// Start a backup labelled `a` on a thread and wait until it queues for the write lane.
    fn queued_backup(run: &Run) -> Receiver<Result<grax::BackupReport, BackupError>> {
        let service = Arc::clone(&run.service);
        let (done, result) = mpsc::channel();
        std::thread::spawn(move || {
            let backed = runtime().block_on(service.backup("a"));
            // Before the result is out, so that the caller holds the only service left.
            drop(service);
            done.send(backed)
        });
        wait_for_the_lane(run);
        result
    }

    /// Wait until something queues for the write lane.
    fn wait_for_the_lane(run: &Run) {
        let watchdog = Instant::now() + BOUND;
        // Each look gives its handle back, so that none holds the database at a release.
        while run
            .service
            .db_cell()
            .clone_db()
            .storage()
            .write_gate_waiters()
            .foreground
            == 0
        {
            assert!(Instant::now() < watchdog, "nothing queued for the lane");
            std::thread::yield_now();
        }
    }

    /// The nodes and the last commit of a backup, opened as a store.
    fn opened(path: &std::path::Path) -> (u64, u64) {
        let store = grax_storage::Database::open(path).expect("open the backup");
        (
            store.node_count().expect("count"),
            store.commit_seq().expect("sequence"),
        )
    }

    #[test]
    fn a_backup_holds_the_writes_before_its_cut_and_none_after() {
        bounded(|| {
            let (run, latch, arrived) = held_writer("backup-cut");
            let root = rooted(&run, "cut");
            let first = run.write();
            arrived.recv_timeout(BOUND).expect("the writer arrived");
            let backed = queued_backup(&run);
            let second = run.write();
            latch.0.open();

            let report = backed.recv_timeout(BOUND).expect("a result").expect("ok");
            runtime().block_on(first).expect("the first write");
            runtime().block_on(second).expect("the second write");
            assert_eq!(opened(&root.0.join("a")), (1, report.commit_seq));
            runtime()
                .block_on(run.service.backup("b"))
                .expect("a later backup");
            assert_eq!(opened(&root.0.join("b")).0, 2);
            assert_shut_down(shut_down(&run.service), &[]);
            run.assert_released();
        });
    }

    #[test]
    fn a_backup_and_a_compaction_refuse_each_other() {
        bounded(|| {
            let (run, latch, arrived) = held_writer("backup-slot");
            let _root = rooted(&run, "slot");
            let write = run.write();
            arrived.recv_timeout(BOUND).expect("the writer arrived");
            let backed = queued_backup(&run);

            let compaction = runtime().block_on(run.service.compact());
            assert!(
                matches!(compaction, Err(CompactionError::AlreadyRunning)),
                "{compaction:?}"
            );
            let second = runtime().block_on(run.service.backup("b"));
            assert!(
                matches!(second, Err(BackupError::AlreadyRunning)),
                "{second:?}"
            );
            latch.0.open();
            backed.recv_timeout(BOUND).expect("a result").expect("ok");
            runtime().block_on(write).expect("the write");

            let (pause, running) = held_compaction(&run);
            let during = runtime().block_on(run.service.backup("c"));
            assert!(
                matches!(during, Err(BackupError::AlreadyRunning)),
                "{during:?}"
            );
            pause.release();
            runtime().block_on(running).expect("the compaction");
            assert_shut_down(shut_down(&run.service), &[]);
            run.assert_released();
        });
    }

    /// Start a backup labelled `a` on a thread and hold it in the engine's checkpoint, which
    /// cannot be interrupted, with the write lane held.
    fn backup_in_the_checkpoint(
        run: &Run,
    ) -> (
        MaintenancePause,
        Receiver<Result<grax::BackupReport, BackupError>>,
    ) {
        let pause = run.release.0.arm_checkpoint_pause();
        let service = Arc::clone(&run.service);
        let (done, result) = mpsc::channel();
        std::thread::spawn(move || {
            let backed = runtime().block_on(service.backup("a"));
            // Before the result is out, so that the caller holds the only service left.
            drop(service);
            done.send(backed)
        });
        assert!(
            pause.wait_until_paused(BOUND),
            "no checkpoint was asked for"
        );
        (pause, result)
    }

    #[test]
    fn shutdown_waits_for_a_backup_held_in_the_engine_s_checkpoint() {
        bounded(|| {
            let mut run = Run::new("backup-checkpoint");
            run.commit(&runtime());
            let root = rooted(&run, "checkpoint");
            let (pause, backed) = backup_in_the_checkpoint(&run);
            // Reached once the run's token is cancelled.
            let commits = run.hold(DurableOp::Commits, false);
            let (taken, joining) = mpsc::channel();
            *run.service.operator().before_join.lock().expect("probe") =
                Some(Box::new(move || taken.send(()).expect("heard")));

            let shutdown = shut_down(&run.service);
            commits.wait_until_arrived();
            commits.open();
            joining
                .recv_timeout(BOUND)
                .expect("shutdown waits for the operation");
            run.assert_left_open();
            pause.release();

            let result = backed.recv_timeout(BOUND).expect("a result");
            assert!(matches!(result, Err(BackupError::Cancelled)), "{result:?}");
            let report = assert_shut_down(shutdown, &[]);
            let operation = report.operation_at_shutdown().expect("an operation");
            assert_eq!(
                (operation.kind, operation.outcome),
                (OperationKind::Backup, OperationOutcome::Stopped)
            );
            assert_eq!(root.names(), Vec::<std::ffi::OsString>::new());
            run.assert_released();
        });
    }

    #[test]
    fn a_write_waits_for_a_backup_held_in_the_engine_and_a_second_operation_is_refused() {
        bounded(|| {
            let run = Run::new("backup-held");
            run.commit(&runtime());
            let root = rooted(&run, "held");
            ready(&run.service);
            let (pause, backed) = backup_in_the_checkpoint(&run);
            let write = run.write();
            wait_for_the_lane(&run);

            // The backup holds the write lane and refuses no read, and readiness says no maintenance.
            let reasons = answer(&run.service).1;
            assert!(!reasons.contains(&Reason::Maintenance), "{reasons:?}");
            let read = runtime()
                .block_on(
                    run.service
                        .execute_read("RETURN 1".to_owned(), HashMap::new()),
                )
                .expect("a read is admitted");
            drop(read);

            let second = runtime().block_on(run.service.backup("b"));
            assert!(
                matches!(second, Err(BackupError::AlreadyRunning)),
                "{second:?}"
            );
            let during = runtime().block_on(run.service.compact());
            assert!(
                matches!(during, Err(CompactionError::AlreadyRunning)),
                "{during:?}"
            );
            assert!(backed.try_recv().is_err(), "the backup is not held");
            pause.release();

            let report = backed.recv_timeout(BOUND).expect("a result");
            report.expect("a backup");
            runtime().block_on(write).expect("the write");
            assert_eq!(root.names(), ["a"]);
        });
    }

    #[test]
    fn shutdown_cancels_a_backup_and_says_so() {
        bounded(|| {
            let (run, latch, arrived) = held_writer("backup-shutdown");
            let root = rooted(&run, "shutdown");
            let write = run.write();
            arrived.recv_timeout(BOUND).expect("the writer arrived");
            let backed = queued_backup(&run);

            let shutdown = shut_down(&run.service);
            // The writer still holds the lane: only the cancellation ends the wait for it.
            let result = backed.recv_timeout(BOUND).expect("a result");
            assert!(matches!(result, Err(BackupError::Cancelled)), "{result:?}");
            latch.0.open();
            drop(runtime().block_on(write));

            let report = shutdown.recv_timeout(BOUND).expect("shutdown returns");
            assert_eq!(report.step_outcomes(), steps_except(&[]));
            assert_eq!(report.release_status(), Some(RELEASED));
            let operation = report.operation_at_shutdown().expect("an operation");
            assert_eq!(
                (operation.kind, operation.outcome),
                (OperationKind::Backup, OperationOutcome::Stopped)
            );
            assert_eq!(root.names(), Vec::<std::ffi::OsString>::new());
            let after = runtime().block_on(run.service.backup("a"));
            assert!(matches!(after, Err(BackupError::ShuttingDown)), "{after:?}");
        });
    }

    #[test]
    fn a_backup_leaves_whatever_is_at_its_destination() {
        bounded(|| {
            let run = Run::new("backup-exists");
            let root = rooted(&run, "exists");
            let outside = Root::new("exists-outside");
            std::fs::create_dir(root.0.join("directory")).expect("directory");
            std::fs::write(root.0.join("directory/kept"), "kept").expect("write");
            std::fs::write(root.0.join("file"), "kept").expect("write");
            let links = [
                ("outward", outside.0.clone()),
                ("database", run.path.clone()),
                ("dangling", outside.0.join("missing")),
            ];
            for (label, target) in &links {
                std::os::unix::fs::symlink(target, root.0.join(label)).expect("symlink");
            }
            let before = root.names();

            for label in ["directory", "file", "outward", "database", "dangling"] {
                let refused = runtime().block_on(run.service.backup(label));
                assert!(
                    matches!(refused, Err(BackupError::DestinationExists)),
                    "{label}: {refused:?}"
                );
            }

            assert_eq!(root.names(), before);
            for path in ["directory/kept", "file"] {
                let kept = std::fs::read_to_string(root.0.join(path)).expect("read");
                assert_eq!(kept, "kept", "{path}");
            }
            for (label, target) in &links {
                assert_eq!(
                    &std::fs::read_link(root.0.join(label)).expect("link"),
                    target
                );
            }
            assert_eq!(outside.names(), Vec::<std::ffi::OsString>::new());
            run.commit(&runtime());
        });
    }

    #[test]
    fn a_backup_needs_a_hosted_service_a_root_and_a_valid_label() {
        bounded(|| {
            let run = Run::new("backup-refused");
            let none = runtime().block_on(run.service.backup("a"));
            assert!(matches!(none, Err(BackupError::NoBackupRoot)), "{none:?}");

            let root = rooted(&run, "refused");
            for label in ["", ".", "..", "a/b", "../a"] {
                let refused = runtime().block_on(run.service.backup(label));
                assert!(
                    matches!(refused, Err(BackupError::InvalidLabel)),
                    "{label:?}: {refused:?}"
                );
            }
            assert_eq!(root.names(), Vec::<std::ffi::OsString>::new());

            let cleanup = temporary("unhosted-backup");
            let db = Database::create(cleanup.path().expect("reserved path")).expect("create");
            let service = ExecutionService::start(db, ServerConfig::default()).expect("start");
            let unhosted = runtime().block_on(service.backup("a"));
            assert!(
                matches!(unhosted, Err(BackupError::NotHosted)),
                "{unhosted:?}"
            );
            drop(service);
            drop(Scratch(cleanup));
        });
    }

    #[test]
    fn a_failed_backup_keeps_paths_out_of_its_message() {
        bounded(|| {
            let run = Run::new("backup-failed");
            let root = rooted(&run, "failed");
            std::fs::remove_dir(&root.0).expect("remove the root");

            let failed = runtime().block_on(run.service.backup("a"));

            let Err(error @ BackupError::Failed(_)) = failed else {
                panic!("{failed:?}");
            };
            let under = std::error::Error::source(&error).expect("a source");
            let path = root.0.display().to_string();
            assert!(under.to_string().contains(&path), "{under}");
            assert_eq!(error.to_string(), "the backup failed");
        });
    }

    #[test]
    fn a_panicking_backup_is_contained() {
        let test = "hosted::tests::a_panicking_backup_is_contained";
        let Some(lines) = in_child(test, || {
            bounded(|| {
                tracing::subscriber::set_global_default(OperationEvents)
                    .expect("the only subscriber");
                let run = Run::new("backup-panic");
                let _root = rooted(&run, "panic");
                *run.service.operator().before_run.lock().unwrap() =
                    Some(Box::new(|| panic!("{MARKER}")));

                let result = runtime().block_on(run.service.backup("a"));

                assert!(matches!(result, Err(BackupError::Panicked)), "{result:?}");
                run.service.operator().join();
                let events = OPERATION_EVENTS.lock().unwrap().clone();
                // The panic's warning, then the line every end has.
                assert!(
                    events.len() == 2 && events[0].contains("operation=\"backup\""),
                    "{events:?}"
                );
                run.commit(&runtime());
                runtime()
                    .block_on(run.service.backup("a"))
                    .expect("the next backup");
                assert_shut_down(shut_down(&run.service), &[]);
                run.assert_released();
            });
        }) else {
            return;
        };
        // The hook says nothing: no thread of the server is said to have panicked.
        assert_eq!(lines, Vec::<String>::new());
    }

    #[test]
    fn an_unjoined_scheduler_stops_everything_after_it() {
        bounded(|| {
            let run = Run::new("no-database");
            // Nothing releases this cell early; emptied, there is no scheduler to join.
            run.service.db_cell().release();

            let report = shut_down(&run.service)
                .recv_timeout(BOUND)
                .expect("shutdown returns");

            assert_eq!(
                report.step_outcomes(),
                steps_except(&[
                    (ShutdownStep::StopScheduler, PANICKED),
                    (ShutdownStep::DrainReaders, PANICKED),
                    (ShutdownStep::JoinWriter, PANICKED),
                    (ShutdownStep::JoinLog, PANICKED),
                    UNRELEASED,
                ])
            );
            assert_eq!(report.durable_work_settled(), Some(false));
            assert_eq!(report.release_status(), Some(ReleaseStatus::NotCompleted));
            assert_eq!(report.steps_finished_late(), Some(&[][..]));
            assert_eq!(run.lifecycle().durable_runs(), ALL_OPERATIONS[..3]);
            assert_eq!(run.log_closed(), Some(false));
            assert!(!run.service.finish_durable_work());
        });
    }

    #[test]
    fn finish_durable_work_runs_each_missing_operation_once() {
        bounded(|| {
            let mut run = Run::new("finish-later");
            let first_seal = run.hold(DurableOp::Seal, true);
            // Every later step that seals fails too.
            for _ in 0..6 {
                run.fail(DurableOp::Seal);
            }
            assert!(!run.service.finish_durable_work(), "not shut down");

            let shutdown = shut_down(&run.service);
            first_seal.wait_until_arrived();
            assert!(!run.service.finish_durable_work(), "not published");
            assert_eq!(run.lifecycle().durable_runs(), []);
            first_seal.open();
            let report = shutdown.recv_timeout(BOUND).expect("shutdown returns");

            assert_eq!(
                report.step_outcomes(),
                steps_except(&[
                    (ShutdownStep::CloseAdmission, PANICKED),
                    (ShutdownStep::CancelWork, PANICKED),
                    (ShutdownStep::FinishCommits, PANICKED),
                    (ShutdownStep::StopScheduler, PANICKED),
                    (ShutdownStep::DrainReaders, PANICKED),
                    (ShutdownStep::JoinWriter, PANICKED),
                    (ShutdownStep::JoinLog, PANICKED),
                    UNRELEASED,
                ])
            );
            assert_eq!(report.durable_work_settled(), Some(false));
            assert_eq!(report.release_status(), Some(ReleaseStatus::NotCompleted));
            assert_eq!(report.writes_at_shutdown(), None);
            assert_eq!(report.steps_finished_late(), Some(&[][..]));
            run.assert_left_open();

            // One caller is held part-way, with a second and another shutdown caller beside it.
            let commits = run.hold(DurableOp::Commits, false);
            let finish = |service: &Arc<ExecutionService>| {
                let service = Arc::clone(service);
                let (done_tx, done) = mpsc::channel();
                std::thread::spawn(move || {
                    let finished = service.finish_durable_work();
                    drop(service);
                    done_tx.send(finished)
                });
                done
            };
            let first = finish(&run.service);
            commits.wait_until_arrived();
            let second = finish(&run.service);
            let again = shut_down(&run.service)
                .recv_timeout(BOUND)
                .expect("a second shutdown caller does not wait");
            assert_eq!(again, report);
            assert!(
                second.recv_timeout(DEADLINE).is_err(),
                "the second caller did not wait for the first"
            );
            commits.open();

            assert_eq!(first.recv_timeout(BOUND), Ok(true));
            assert_eq!(second.recv_timeout(BOUND), Ok(true));
            assert_eq!(run.lifecycle().durable_runs(), ALL_OPERATIONS);
            assert_eq!(run.report(), report, "the report is as published");
            run.assert_left_open();
        });
    }

    #[test]
    fn a_joined_panicked_worker_counts_as_joined() {
        bounded(|| {
            // The scheduler worker panics in the commit of an index build.
            let plan = grax_storage::FaultPlan::new();
            let (panicking_tx, panicking) = mpsc::channel();
            plan.configure_panic_on_commit_for_named_thread(
                "grax-index-scheduler",
                "injected scheduler worker panic",
                panicking_tx,
            );
            let run = Run::start("panicked-scheduler", WriterHook::default(), plan.clone());
            let runtime = runtime();
            run.commit(&runtime);
            plan.arm_commit_panic();
            let mut lane = None;
            runtime
                .block_on(run.service.execute_query(
                    QueryMode::Write,
                    "CREATE INDEX ON :L(name)".to_owned(),
                    HashMap::new(),
                    None,
                    &mut lane,
                ))
                .expect("the index registration commits");
            panicking.recv_timeout(BOUND).expect("the worker panics");
            assert_worker_panic(
                &run,
                ShutdownStep::StopScheduler,
                FailureCause::SchedulerWorkerPanicked,
            );

            // The writer thread panics after its write is sealed.
            let hook = WriterHook::default();
            hook.panic_before_tail.store(true, Ordering::SeqCst);
            let run = Run::start("panicked-writer", hook, grax_storage::FaultPlan::new());
            run.commit(&runtime);
            assert_worker_panic(
                &run,
                ShutdownStep::JoinWriter,
                FailureCause::WriterThreadPanicked,
            );
        });
    }

    #[test]
    fn a_storage_close_that_is_refused_keeps_a_handle_that_closes_later() {
        bounded(|| {
            let cleanup = temporary("storage-close");
            let path = cleanup.path().expect("reserved path");
            let _scratch = Scratch(cleanup);
            let limits = CloseLimits::default();
            let close_storage = |database| {
                let closed = close_database(database, limits);
                assert_eq!(closed.status, ReleaseStatus::Refused);
                assert_eq!(closed.detail, Some(SHARED));
                let Some(RetainedDatabase::Storage(storage)) = closed.retained else {
                    panic!("the storage handle was not given back");
                };
                drop(
                    storage
                        .begin_read()
                        .expect("the returned handle still reads"),
                );
                RetainedDatabase::Storage(storage)
            };

            // The handle alone, and then behind a facade, each with another handle held outside.
            for facade in [false, true] {
                let storage = if facade {
                    grax_storage::Database::open(&path).expect("open")
                } else {
                    grax_storage::Database::create(&path).expect("create")
                };
                let other = storage.clone();
                let database = if facade {
                    RetainedDatabase::Facade(
                        Database::from_storage_for_test(storage).expect("facade"),
                    )
                } else {
                    RetainedDatabase::Storage(storage)
                };

                // The returned handle goes back in, is refused again, and closes once it is alone.
                let database = close_storage(close_storage(database));
                drop(other);
                let closed = close_database(database, limits);

                assert_eq!(closed.status, RELEASED);
                assert_eq!(closed.detail, None);
                assert!(closed.retained.is_none());
            }
            drop(Database::open(&path).expect("the path is free"));
        });
    }

    #[test]
    fn a_coordinator_fault_after_the_close_still_reports_it() {
        bounded(|| {
            let run = Run::new("fault-after-release");
            run.service
                .shutdown_coordinator()
                .arm_fault_for_test(FaultPoint::ActionReturned(ShutdownStep::ReleaseBackend));

            let report = shut_down(&run.service)
                .recv_timeout(BOUND)
                .expect("shutdown returns");

            assert_eq!(report.status(), ShutdownStatus::Failed);
            assert_eq!(report.failed_step(), Some(ShutdownStep::ReleaseBackend));
            assert_eq!(
                report.step_outcomes(),
                steps_except(&[(ShutdownStep::ReleaseBackend, PANICKED)])
            );
            run.assert_released();
            assert!(run.service.take_retained_database().is_none());
        });
    }

    #[test]
    fn the_database_closes_only_after_the_scheduler_is_joined() {
        bounded(|| {
            let mut run = Run::new("held-segment");
            let runtime = runtime();
            run.commit(&runtime);
            // Dropping the sender lets the segment go, so it goes before the service does.
            let (parked, segment) = run
                .service
                .db_cell()
                .clone_db()
                .storage()
                .park_next_staged_segment_for_test();
            let mut lane = None;
            runtime
                .block_on(run.service.execute_query(
                    QueryMode::Write,
                    "CREATE INDEX ON :L(name)".to_owned(),
                    HashMap::new(),
                    None,
                    &mut lane,
                ))
                .expect("the index registration commits");
            parked.recv_timeout(BOUND).expect("the segment parks");
            let stopping = run.hold(DurableOp::Scheduler, false);

            let shutdown = shut_down(&run.service);
            stopping.wait_until_arrived();
            stopping.open();

            assert!(
                shutdown.recv_timeout(DEADLINE * 3).is_err(),
                "shutdown did not wait for the scheduler"
            );
            assert_eq!(run.service.shutdown_coordinator().barriers().len(), 4);
            assert_eq!(run.lifecycle().durable_runs(), ALL_OPERATIONS[..3]);
            assert!(!run.service.db_cell().is_released());
            drop(segment);
            let report = shutdown.recv_timeout(BOUND).expect("shutdown returns");

            assert_eq!(report.step_outcomes(), steps_except(&[]));
            run.assert_released();
        });
    }

    #[test]
    fn the_serving_claim_is_held_until_the_close_has_returned() {
        bounded(|| {
            for unwind in [false, true] {
                let mut run = Run::new("claim-held");
                let closed = run.hold(DurableOp::Close, unwind);

                let shutdown = shut_down(&run.service);
                closed.wait_until_arrived();

                // Closed already, so a new owner of the path is possible; the claim is not yet
                // free.
                drop(Database::open(&run.path).expect("the database is closed"));
                assert!(run.claim.is_active(), "the claim went before the close");
                closed.open();
                let report = shutdown.recv_timeout(BOUND).expect("shutdown returns");

                let release = if unwind {
                    &[(ShutdownStep::ReleaseBackend, PANICKED)][..]
                } else {
                    &[]
                };
                assert_eq!(report.step_outcomes(), steps_except(release));
                run.assert_released();
            }
        });
    }

    #[test]
    fn an_embedded_shutdown_keeps_waiting_and_closes_nothing() {
        bounded(|| {
            let cleanup = temporary("embedded-retained");
            let path = cleanup.path().expect("reserved path");
            // Declared before the handle the test keeps, so it is removed after that is gone.
            let _scratch = Scratch(cleanup);
            let db = Database::create(&path).expect("create database");
            let (events_tx, events) = mpsc::channel();
            let (done_tx, done) = mpsc::channel();
            let mut read_hook = TestHook::default();
            read_hook.completed = Some(done_tx);
            let service = ExecutionService::start_hooked(
                db.clone(),
                ServerConfig::default(),
                read_hook,
                WriterHook::default(),
                Lifecycle::new_with_test_event_sender(events_tx),
                None,
            )
            .expect("embedded start");
            let runtime = runtime();
            runtime
                .block_on(service.execute_write("CREATE (:L)".to_owned(), HashMap::new()))
                .expect("write");
            let handle = runtime
                .block_on(service.execute_read("MATCH (n) RETURN n".to_owned(), HashMap::new()))
                .expect("read");
            done.recv_timeout(BOUND).expect("the producer exits");

            let shutdown = shut_down(&service);
            let mut bounded_drain = false;
            loop {
                match events.recv_timeout(BOUND).expect("the drain parks") {
                    TestEvent::ReaderDrainBounded(_) => bounded_drain = true,
                    TestEvent::ClassWaitParked(WorkClass::Reader) => break,
                    _ => {}
                }
            }
            assert!(!bounded_drain, "an embedded drain was given a deadline");
            assert!(shutdown.recv_timeout(DEADLINE).is_err());
            drop(handle);
            let report = shutdown.recv_timeout(BOUND).expect("shutdown returns");

            assert_eq!(report.status(), ShutdownStatus::Stopped);
            assert_eq!(report.step_outcomes(), steps_except(&[]));
            assert_eq!(report.release_status(), None);
            assert!(!db.is_serving());
            db.session()
                .run("RETURN 1", HashMap::new())
                .expect("the clone works");
        });
    }

    #[test]
    fn an_external_read_transaction_is_refused_after_a_timed_out_drain() {
        bounded(|| {
            let cleanup = temporary("external-read");
            let path = cleanup.path().expect("reserved path");
            let _scratch = Scratch(cleanup);
            let db = Database::create(&path).expect("create database");
            let outside = db.begin_read().expect("read transaction");
            let (done_tx, done) = mpsc::channel();
            let mut read_hook = TestHook::default();
            read_hook.completed = Some(done_tx);
            let service = ExecutionService::start_hooked(
                db,
                ServerConfig::default(),
                read_hook,
                WriterHook::default(),
                Lifecycle::new(),
                Some(reader_drain(DEADLINE)),
            )
            .expect("hosted start");
            let runtime = runtime();
            let _stream = runtime
                .block_on(service.execute_read("RETURN 1".to_owned(), HashMap::new()))
                .expect("read");
            done.recv_timeout(BOUND).expect("the producer exits");

            let report = shut_down(&service)
                .recv_timeout(BOUND)
                .expect("shutdown returns");

            assert_eq!(
                report.step_outcomes(),
                steps_except(&[
                    (ShutdownStep::DrainReaders, StepOutcome::TimedOut),
                    unreleased(CloseDetail::FacadeHeld)
                ])
            );
            assert_eq!(report.release_status(), Some(ReleaseStatus::Refused));
            outside
                .run("RETURN 1", HashMap::new())
                .expect("the outside read still works");
            let handle = service.take_retained_database().expect("kept");
            assert!(matches!(handle, RetainedDatabase::Facade(_)));
            assert!(service.take_retained_database().is_none(), "given once");
            drop(outside);
            let closed = close_database(handle, CloseLimits::default());
            assert_eq!(closed.status, RELEASED);
            drop(Database::open(&path).expect("closed"));
        });
    }

    #[test]
    fn an_early_failure_does_not_hide_a_refusal() {
        bounded(|| {
            let run = Run::new("failure-then-refusal");
            run.fail(DurableOp::Scheduler);
            let outside = run.service.db_cell().clone_db();

            let report = shut_down(&run.service)
                .recv_timeout(BOUND)
                .expect("shutdown returns");

            assert_eq!(report.failed_step(), Some(ShutdownStep::StopScheduler));
            assert_eq!(
                report.step_outcomes(),
                steps_except(&[
                    (ShutdownStep::StopScheduler, PANICKED),
                    unreleased(CloseDetail::FacadeHeld)
                ])
            );
            assert_eq!(report.release_status(), Some(ReleaseStatus::Refused));
            drop(outside);
        });
    }

    #[test]
    fn a_storage_handle_held_outside_is_reported_and_the_handle_kept() {
        bounded(|| {
            let run = Run::new("storage-held");
            let outside = run.service.db_cell().clone_db().storage().clone();

            run.shut_down_unreleased(ReleaseStatus::Refused, SHARED);

            drop(outside);
            run.close_retained_storage();
        });
    }

    #[test]
    fn a_close_that_does_not_complete_keeps_a_handle_that_reads() {
        bounded(|| {
            let mut options = HostedOptions::default();
            options.close_limits.time_limit = Duration::ZERO;
            let run = Run::start_with(
                "no-time",
                WriterHook::default(),
                grax_storage::FaultPlan::new(),
                options,
            );
            let spent = CloseDetail::LimitSpent {
                step: CloseStep::Entry,
            };
            run.shut_down_unreleased(ReleaseStatus::NotCompleted, spent);
            run.close_retained_storage();

            let plan = grax_storage::FaultPlan::new();
            let run = Run::start("sync-failure", WriterHook::default(), plan.clone());
            plan.arm_close_sync_failure();
            let failed = CloseDetail::StorageFailed {
                step: CloseStep::SyncLog,
                code: ErrorCode::IoError,
            };
            run.shut_down_unreleased(ReleaseStatus::NotCompleted, failed);
            run.close_retained_storage();
        });
    }

    #[test]
    fn a_success_past_its_limit_is_released_and_says_so() {
        let limit = Duration::from_millis(1);
        for (elapsed, overran) in [(limit, false), (limit * 2, true)] {
            let closed = Closed::released(elapsed, limit);
            assert_eq!(closed.status, ReleaseStatus::Released { overran });
            assert_eq!(closed.detail, None);
            assert!(closed.retained.is_none());
        }
    }

    #[test]
    fn a_close_that_panics_is_reported_and_keeps_nothing() {
        bounded(|| {
            for (point, said) in [
                (CloseFaultPoint::SyncLog, "log sync"),
                (CloseFaultPoint::WaitBackground, "wait"),
            ] {
                // Called directly, so the payload caught is on this thread.
                let cleanup = temporary("close-panic-direct");
                let path = cleanup.path().expect("reserved path");
                let _scratch = Scratch(cleanup);
                let plan = grax_storage::FaultPlan::new();
                let storage =
                    grax_storage::Database::create_with_fault_plan_for_test(&path, plan.clone())
                        .expect("create gated storage");
                plan.arm_close_panic(point);
                let database = RetainedDatabase::Storage(storage);
                let closed = close_database(database, CloseLimits::default());
                let payload = CAUGHT_CLOSE_PANIC.take().expect("a panic was caught");
                assert!(payload.contains(said), "{point:?}: {payload}");
                assert_eq!(closed.status, ReleaseStatus::NotCompleted);
                assert_eq!(closed.detail, Some(CloseDetail::Panicked));
                assert!(closed.retained.is_none());

                let plan = grax_storage::FaultPlan::new();
                let run = Run::start("close-panic", WriterHook::default(), plan.clone());
                run.commit(&runtime());
                plan.arm_close_panic(point);
                // The coordinator runs on its caller's thread, so what it caught is read there.
                let service = Arc::clone(&run.service);
                let (report_tx, hosted) = mpsc::channel();
                std::thread::spawn(move || {
                    service.shutdown();
                    let report = service.shutdown_coordinator().project_shutdown_report();
                    drop(service);
                    report_tx
                        .send((report, CAUGHT_CLOSE_PANIC.take()))
                        .expect("the test waits");
                });
                let (report, payload) = hosted.recv_timeout(BOUND).expect("shutdown returns");

                let payload = payload.expect("the hosted close panicked");
                assert!(payload.contains(said), "{point:?}: {payload}");
                run.assert_unreleased(&report, ReleaseStatus::NotCompleted, CloseDetail::Panicked);
                assert!(run.service.take_retained_database().is_none());
                // Storage releases the path as its own unwind passes, with the service alive.
                assert!(!path_is_claimed_for_test(&run.path).expect("resolve"));
                let reopened = Database::open(&run.path).expect("the path reopens");
                let nodes = reopened
                    .session()
                    .run("MATCH (n:L) RETURN n", HashMap::new())
                    .expect("read");
                assert_eq!(nodes.rows.len(), 1, "{point:?}");
            }
        });
    }

    fn assert_worker_panic(run: &Run, step: ShutdownStep, cause: FailureCause) {
        let report = shut_down(&run.service)
            .recv_timeout(BOUND)
            .expect("shutdown returns");
        assert_eq!(
            report.step_outcomes(),
            steps_except(&[(step, StepOutcome::Failed(cause))])
        );
        assert_eq!(report.durable_work_settled(), Some(true));
        run.assert_released();
    }

    /// Close after settlement on another thread, so that a call that never returns fails the test.
    fn late_close(service: &Arc<ExecutionService>) -> Receiver<LateCloseStatus> {
        let service = Arc::clone(service);
        let (status_tx, status) = mpsc::channel();
        std::thread::spawn(move || {
            let status = service.close_after_settlement();
            drop(service);
            status_tx.send(status)
        });
        status
    }

    fn returned(service: &Arc<ExecutionService>) -> LateCloseStatus {
        late_close(service)
            .recv_timeout(BOUND)
            .expect("the late close returns")
    }

    fn ran(status: LateCloseStatus) -> LateClose {
        match status {
            LateCloseStatus::Ran(late) => late,
            other => panic!("the late close did not run: {other:?}"),
        }
    }

    impl Run {
        /// Shut down with `count` faults in `op`, enough to leave the durable work unfinished.
        fn shut_down_unfinished(&self, op: DurableOp, count: usize) -> ShutdownReport {
            for _ in 0..count {
                self.fail(op);
            }
            let report = shut_down(&self.service)
                .recv_timeout(BOUND)
                .expect("shutdown returns");
            assert_eq!(report.durable_work_settled(), Some(false));
            assert_eq!(report.release_status(), Some(ReleaseStatus::NotCompleted));
            report
        }

        fn late_log_closes(&self) -> usize {
            let runs = self.lifecycle().durable_runs();
            runs.iter().filter(|&&op| op == DurableOp::LateLogs).count()
        }

        fn assert_closed_late(&self) {
            assert!(self.service.db_cell().is_released());
            assert!(self.service.read_executor_db_cell().is_released());
            assert!(!self.claim.is_active(), "the claim is held");
            drop(Database::open(&self.path).expect("the database is closed"));
        }
    }

    const CLOSED_LOGS: LogOutcomes = LogOutcomes {
        host: LogOutcome::Completed,
    };

    /// The drain-limit events seen since the last call.
    fn drain_waits(events: &Receiver<TestEvent>) -> usize {
        events
            .try_iter()
            .filter(|event| matches!(event, TestEvent::ReaderDrainBounded(_)))
            .count()
    }

    #[test]
    fn a_log_step_that_unwound_leaves_the_log_for_the_late_close() {
        bounded(|| {
            let mut run = Run::new("late-logs");

            // `JoinWriter`, then `JoinLog` running it first.
            let report = run.shut_down_unfinished(DurableOp::Writer, 2);

            assert_eq!(
                report.step_outcomes(),
                steps_except(&[
                    (ShutdownStep::JoinWriter, PANICKED),
                    (ShutdownStep::JoinLog, PANICKED),
                    UNRELEASED,
                ])
            );
            assert_eq!(report.log_outcomes(), None);
            run.assert_left_open();

            // Finishing the work first leaves the late close still to do.
            assert!(run.service.finish_durable_work());
            run.assert_left_open();

            let close = run.hold(DurableOp::Close, false);
            let status = late_close(&run.service);
            close.wait_until_arrived();
            // The log is closed by the time the database is.
            assert_eq!(run.log_closed(), Some(true), "log open");
            close.open();
            let late = ran(status.recv_timeout(BOUND).expect("the late close returns"));

            assert_eq!(late.log_outcomes(), Some(CLOSED_LOGS));
            assert_eq!(late.reader_drain(), None);
            assert_eq!(late.release_status(), RELEASED);
            assert_eq!(late.close_detail(), None);
            assert_eq!(run.report(), report, "the report is as published");
            run.assert_closed_late();
        });
    }

    #[test]
    fn a_drain_that_never_waited_runs_before_the_logs() {
        bounded(|| {
            const WAIT: Duration = Duration::from_secs(3);
            for (op, faults, waited) in [
                (DurableOp::Scheduler, 4, false),
                (DurableOp::Writer, 2, true),
            ] {
                let mut run = Run::start_with(
                    "late-drain",
                    WriterHook::default(),
                    grax_storage::FaultPlan::new(),
                    reader_drain(WAIT),
                );
                // Holds the late close just before it closes the log, however long it takes to get there.
                let logs = run.hold(DurableOp::LateLogs, false);
                let runtime = runtime();
                let hold = run.service.hold_reads_until_dropped();
                let _context = runtime.enter();
                let mut read = Box::pin(
                    run.service
                        .execute_read("RETURN 1".to_owned(), HashMap::new()),
                );
                assert!(poll_once(&mut read).is_pending());
                while hold.parked() != 1 {
                    std::thread::yield_now();
                }
                run.shut_down_unfinished(op, faults);
                assert_eq!(drain_waits(&run.events), usize::from(waited));

                let started = Instant::now();
                let status = late_close(&run.service);
                logs.wait_until_arrived();
                let drained = drain_waits(&run.events);
                assert_eq!(drained, usize::from(!waited), "the drain comes first");
                assert_eq!(run.log_closed(), Some(false), "log closed first");
                logs.open();
                let late = ran(status.recv_timeout(BOUND).expect("the late close returns"));

                assert_eq!(drain_waits(&run.events), 0, "a second drain");
                if waited {
                    assert_eq!(late.reader_drain(), None);
                } else {
                    assert!(started.elapsed() >= WAIT);
                    assert_eq!(late.reader_drain(), Some(StepOutcome::TimedOut));
                }
                assert_eq!(late.log_outcomes(), Some(CLOSED_LOGS));
                assert_eq!(late.release_status(), ReleaseStatus::NotCompleted);
                assert_eq!(late.close_detail(), Some(CloseDetail::ReadersOutstanding));
                assert_eq!(hold.parked(), 1, "the read was not interrupted");
                assert!(matches!(
                    run.service.take_retained_database(),
                    Some(RetainedDatabase::Facade(_))
                ));
                assert!(run.service.take_retained_database().is_none(), "given once");
                drop(hold);
                drop(runtime.block_on(read));
            }
        });
    }

    #[test]
    fn concurrent_late_closes_run_once() {
        bounded(|| {
            let mut run = Run::new("late-twice");
            run.shut_down_unfinished(DurableOp::Writer, 2);
            let close = run.hold(DurableOp::Close, false);

            let first = late_close(&run.service);
            close.wait_until_arrived();
            let second = late_close(&run.service);
            assert!(
                second.recv_timeout(DEADLINE).is_err(),
                "the second caller did not wait for the first"
            );
            close.open();

            let first = ran(first.recv_timeout(BOUND).expect("the first returns"));
            assert_eq!(first.release_status(), RELEASED);
            let second = second.recv_timeout(BOUND).expect("the second returns");
            assert_eq!(second, LateCloseStatus::Ran(first.clone()));
            assert_eq!(returned(&run.service), LateCloseStatus::Ran(first));
            assert_eq!(run.late_log_closes(), 1);
        });
    }

    #[test]
    fn a_failed_late_close_is_final() {
        bounded(|| {
            let spent = CloseDetail::LimitSpent {
                step: CloseStep::Entry,
            };
            for (case, status, detail) in [
                ("refused", ReleaseStatus::Refused, SHARED),
                ("no-time", ReleaseStatus::NotCompleted, spent),
                ("panic", ReleaseStatus::NotCompleted, CloseDetail::Panicked),
            ] {
                let mut options = HostedOptions::default();
                if case == "no-time" {
                    options.close_limits.time_limit = Duration::ZERO;
                }
                let plan = grax_storage::FaultPlan::new();
                let run = Run::start_with(case, WriterHook::default(), plan.clone(), options);
                let outside =
                    (case == "refused").then(|| run.service.db_cell().clone_db().storage().clone());
                run.shut_down_unfinished(DurableOp::Writer, 2);
                if case == "panic" {
                    plan.arm_close_panic(CloseFaultPoint::SyncLog);
                }

                let late = ran(returned(&run.service));

                assert_eq!(late.release_status(), status, "{case}");
                assert_eq!(late.close_detail(), Some(detail), "{case}");
                assert_eq!(late.log_outcomes(), Some(CLOSED_LOGS), "{case}");
                drop(outside);
                // Nothing now stands in the way, and still nothing is tried again.
                assert_eq!(returned(&run.service), LateCloseStatus::Ran(late), "{case}");
                assert_eq!(run.late_log_closes(), 1, "{case}");
                if case == "panic" {
                    assert!(run.service.take_retained_database().is_none());
                } else {
                    run.close_retained_storage();
                }
            }
        });
    }

    #[test]
    fn a_step_that_unwinds_in_a_late_close_is_recorded_and_not_repeated() {
        bounded(|| {
            let run = Run::new("late-logs-unwind");
            run.shut_down_unfinished(DurableOp::Writer, 2);
            run.fail(DurableOp::LateLogs);
            let late = ran(returned(&run.service));
            assert_eq!(late.log_outcomes(), None);
            assert_eq!(late.release_status(), RELEASED);
            assert_eq!(late.close_detail(), None);
            assert_eq!(returned(&run.service), LateCloseStatus::Ran(late));
            assert_eq!(run.log_closed(), Some(false), "run again");
            run.assert_closed_late();

            let run = Run::new("late-release-unwind");
            run.shut_down_unfinished(DurableOp::Writer, 2);
            run.fail(DurableOp::LateRelease);
            let late = ran(returned(&run.service));
            assert_eq!(late.log_outcomes(), Some(CLOSED_LOGS));
            assert_eq!(late.release_status(), ReleaseStatus::NotCompleted);
            assert_eq!(late.close_detail(), Some(CloseDetail::Panicked));
            assert_eq!(returned(&run.service), LateCloseStatus::Ran(late));
            assert!(!run.service.db_cell().is_released(), "run again");

            // The close is done by the time of this unwind.
            let mut run = Run::new("late-close-unwind");
            run.shut_down_unfinished(DurableOp::Writer, 2);
            let close = run.hold(DurableOp::Close, true);
            let status = late_close(&run.service);
            close.wait_until_arrived();
            close.open();
            let late = ran(status.recv_timeout(BOUND).expect("the late close returns"));
            assert_eq!(late.release_status(), RELEASED);
            assert_eq!(late.close_detail(), None);
            assert_eq!(returned(&run.service), LateCloseStatus::Ran(late));
            run.assert_closed_late();
        });
    }

    #[test]
    fn a_late_close_waits_for_a_metrics_sample_still_out() {
        bounded(|| {
            let (entering, entered) = mpsc::channel();
            let (release, held) = mpsc::channel::<()>();
            let hook = move || {
                let _ = entering.send(());
                let _ = held.recv();
            };
            crate::metrics::plant_sample_hook(hook, BOUND);
            let run = Run::new("late-close-sample");
            entered.recv_timeout(BOUND).expect("a sample began");
            run.shut_down_unfinished(DurableOp::Scheduler, 4);

            let status = late_close(&run.service);
            // Long enough for the close to reach the sample.
            std::thread::sleep(Duration::from_millis(300));
            drop(release);
            let late = ran(status.recv_timeout(BOUND).expect("the late close returns"));

            assert_eq!(late.release_status(), RELEASED);
            run.assert_closed_late();
        });
    }

    #[test]
    fn a_drain_run_late_with_no_reader_completes() {
        bounded(|| {
            let run = Run::new("late-drain-clean");
            run.shut_down_unfinished(DurableOp::Scheduler, 4);

            let late = ran(returned(&run.service));

            assert_eq!(late.reader_drain(), Some(StepOutcome::Completed));
            assert_eq!(late.release_status(), RELEASED);
            run.assert_closed_late();
        });
    }

    #[test]
    fn a_drain_that_unwinds_in_a_late_close_does_not_stop_it() {
        bounded(|| {
            let run = Run::new("late-drain-unwind");
            run.shut_down_unfinished(DurableOp::Scheduler, 4);
            run.fail(DurableOp::LateDrain);

            let late = ran(returned(&run.service));

            assert_eq!(late.reader_drain(), Some(PANICKED));
            assert_eq!(late.log_outcomes(), Some(CLOSED_LOGS));
            assert_eq!(late.release_status(), RELEASED);
            assert_eq!(returned(&run.service), LateCloseStatus::Ran(late));
            assert_eq!(run.late_log_closes(), 1);
            run.assert_closed_late();
        });
    }

    #[test]
    fn a_late_close_step_runs_under_the_panic_guard_and_leaves_no_location() {
        crate::panic_hook::install_sanitizing_panic_hook();
        assert!(contained_step(|| assert!(crate::panic_hook::guarded())));
        assert!(!contained_step(|| panic!("inside a step")));
        assert_eq!(take_stashed_location(), None);
    }

    #[test]
    fn no_late_close_is_owed_or_run_early() {
        bounded(|| {
            // A refused release with the work finished.
            let run = Run::new("late-not-due");
            assert_eq!(returned(&run.service), LateCloseStatus::NotDue);
            let outside = run.service.db_cell().clone_db().storage().clone();
            run.shut_down_unreleased(ReleaseStatus::Refused, SHARED);
            drop(outside);
            assert_eq!(returned(&run.service), LateCloseStatus::NotDue);
            run.close_retained_storage();

            let cleanup = temporary("late-embedded");
            let path = cleanup.path().expect("reserved path");
            let db = Database::create(&path).expect("create database");
            let _scratch = Scratch(cleanup);
            let embedded =
                ExecutionService::start(db, ServerConfig::default()).expect("embedded start");
            assert_eq!(embedded.shutdown(), ShutdownResult::Stopped);
            assert_eq!(returned(&embedded), LateCloseStatus::NotDue);

            // While a shutdown is running.
            let run = Run::new("late-early");
            let write = run.held_commit();
            let shutdown = shut_down(&run.service);
            wait_until_parked(&run.events, WorkClass::Writer);
            assert_eq!(returned(&run.service), LateCloseStatus::NotDue);
            run.release.0.release_blocked_commit();
            runtime().block_on(write).expect("the commit's own outcome");
            shutdown.recv_timeout(BOUND).expect("shutdown returns");

            // The join fails twice in the shutdown and once in the first late close.
            let run = Run::new("late-unsettled");
            run.fail(DurableOp::Writer);
            let report = run.shut_down_unfinished(DurableOp::Writer, 2);
            assert_eq!(returned(&run.service), LateCloseStatus::Unsettled);
            run.assert_left_open();
            assert_eq!(run.report(), report, "the report is as published");
            assert_eq!(ran(returned(&run.service)).release_status(), RELEASED);
            run.assert_closed_late();
        });
    }

    #[test]
    fn a_late_close_carries_the_write_that_finished_after_the_report() {
        bounded(|| {
            let run = Run::new("late-write");
            let write = run.held_commit();
            let report = run.shut_down_unfinished(DurableOp::Commits, 5);
            let then = report.writes_at_shutdown().expect("recorded");
            assert!(then.entries().is_empty());

            let status = late_close(&run.service);
            run.release.0.release_blocked_commit();
            runtime().block_on(write).expect("the commit's own outcome");
            let late = ran(status.recv_timeout(BOUND).expect("the late close returns"));

            let writes = late.writes().expect("recorded");
            assert_eq!(writes.entries().len(), 1);
            assert_eq!(writes.entries()[0].status(), WriteStatus::Committed);
            assert_eq!(writes.unpublished(), 0);
            assert_eq!(late.release_status(), RELEASED);
            assert_eq!(run.report(), report, "the report is as published");
            run.assert_closed_late();
        });
    }

    // ---- the operator documents, from what a hosted service gave ------------------------------

    use crate::{backup_document, compaction_document};
    use grax_wire::{
        decode_backup_report, decode_compaction_report, decode_operation_refusal, to_json,
        WireBusyAges, WireCompactionEnd, WireCompactionReport, WireCompactionWork, WireErrorCode,
        WireFigure, WireFilesChanged, WireObservedAge, WireOperationRefusal,
    };

    /// The document of `refused`, which says nothing but what the refusal holds.
    fn refusal_of<'a, E>(refused: &'a E) -> WireOperationRefusal
    where
        WireOperationRefusal: From<&'a E>,
    {
        let refusal = WireOperationRefusal::from(refused);
        let text = to_json(&refusal).expect("encodes");
        assert_eq!(decode_operation_refusal(text.as_bytes()), Ok(refusal));
        refusal
    }

    /// The document of `report`, checked against the report it was made from.
    fn compaction_of(report: &MaintenanceReport) -> WireCompactionReport {
        let document = compaction_document(report);
        let text = to_json(&document).expect("encodes");
        assert_eq!(decode_compaction_report(text.as_bytes()), Ok(document));
        assert_eq!(u128::from(document.waited_ms), report.waited.as_millis());
        assert_eq!(
            u128::from(document.duration_ms),
            report.duration.as_millis()
        );
        for (sent, read) in [
            (document.reclaimable_figure, &report.reclaimable_estimate),
            (document.pending_figure, &report.pending_compaction),
            (document.headroom_figure, &report.disk_headroom),
        ] {
            let read = match read {
                Ok(grax_storage::MeasurementAvailability::Available(bytes)) => {
                    WireFigure::Available { bytes: *bytes }
                }
                Ok(grax_storage::MeasurementAvailability::Unavailable) => WireFigure::Unavailable,
                Err(_) => WireFigure::Failed,
            };
            assert_eq!(sent, read);
        }
        document
    }

    #[test]
    fn a_completed_compaction_is_sent_as_it_ended() {
        bounded(|| {
            let run = Run::new("wire-compaction");
            run.commit(&runtime());
            let mut works = Vec::new();
            for _ in 0..2 {
                let report = runtime().block_on(run.service.compact()).expect("a report");
                let MaintenanceEnd::Completed(outcome) = report.end else {
                    panic!("{:?}", report.end);
                };
                let work = match outcome {
                    grax::MaintenanceOutcome::WorkPerformed => WireCompactionWork::Performed,
                    grax::MaintenanceOutcome::AlreadyAtFixedPoint => {
                        WireCompactionWork::AlreadyCompact
                    }
                };
                assert_eq!(
                    compaction_of(&report).run_end,
                    WireCompactionEnd::Completed { work }
                );
                works.push(work);
            }
            assert_eq!(works[1], WireCompactionWork::AlreadyCompact);
        });
    }

    #[test]
    fn a_stopped_compaction_is_sent_without_where_it_stopped() {
        bounded(|| {
            let run = Run::new("wire-stopped");
            run.commit(&runtime());
            let (pause, running) = held_compaction(&run);
            let shutdown = shut_down(&run.service);
            pause.release();
            let report = runtime().block_on(running).expect("a report");
            let MaintenanceEnd::Stopped { files_changed, .. } = report.end else {
                panic!("{:?}", report.end);
            };
            let files_changed = match files_changed {
                Ok(true) => WireFilesChanged::Yes,
                Ok(false) => WireFilesChanged::No,
                Err(_) => WireFilesChanged::Unknown,
            };
            assert_eq!(
                compaction_of(&report).run_end,
                WireCompactionEnd::Stopped { files_changed }
            );
            assert_shut_down(shutdown, &[]);
            let after = runtime()
                .block_on(run.service.compact())
                .expect_err("shutting down");
            assert_eq!(refusal_of(&after), WireOperationRefusal::ShuttingDown);
        });
    }

    #[test]
    fn a_backup_and_its_refusals_are_sent_without_label_or_path() {
        const LABEL: &str = "MARKERlabel";
        bounded(|| {
            let run = Run::new("wire-backup");
            run.commit(&runtime());
            let none = runtime()
                .block_on(run.service.backup(LABEL))
                .expect_err("no root");
            assert_eq!(refusal_of(&none), WireOperationRefusal::NotConfigured);

            let root = rooted(&run, "wire-MARKER");
            let report = runtime()
                .block_on(run.service.backup(LABEL))
                .expect("a backup");
            let document = backup_document(&report);
            let text = to_json(&document).expect("encodes");
            assert_eq!(decode_backup_report(text.as_bytes()), Ok(document));
            assert!(!text.contains("MARKER"), "{text}");
            assert_eq!(document.database_id, report.database_id);
            assert_eq!(document.commit_seq, report.commit_seq);
            assert_eq!(document.store_schema, report.schema);
            assert_eq!(document.size_bytes, report.size_bytes);
            assert_eq!(document.files_linked, report.cost.files_linked);
            assert_eq!(document.files_copied, report.cost.files_copied);
            assert_eq!(
                document.new_table_file_observed,
                report.cost.new_level0_file_observed
            );
            assert_eq!(
                u128::from(document.elapsed_ms),
                report.cost.elapsed.as_millis()
            );
            assert_eq!(
                u128::from(document.lane_held_ms),
                report.cost.lane_held.as_millis()
            );
            assert!(document.shares_files());

            for (label, refusal) in [
                (LABEL, WireOperationRefusal::DestinationExists),
                ("MARKER/..", WireOperationRefusal::InvalidLabel),
            ] {
                let refused = runtime()
                    .block_on(run.service.backup(label))
                    .expect_err("refused");
                assert_eq!(refusal_of(&refused), refusal);
            }
            std::fs::remove_dir_all(&root.0).expect("remove the root");
            let lost = runtime()
                .block_on(run.service.backup("b"))
                .expect_err("no directory");
            let BackupError::Failed(under) = &lost else {
                panic!("{lost:?}");
            };
            let code = WireErrorCode::from(under.code());
            assert_eq!(refusal_of(&lost), WireOperationRefusal::Failed { code });
            let text = to_json(&refusal_of(&lost)).expect("encodes");
            assert!(!text.contains("MARKER"), "{text}");
        });
    }

    #[test]
    fn every_other_refusal_is_sent_as_its_own_word() {
        use WireOperationRefusal as Refusal;
        let age = |ms| Observed::Present(Duration::from_millis(ms));
        let ages = WireBusyAges {
            writer_age: WireObservedAge::Present { age_ms: 7 },
            oldest_read_age: WireObservedAge::NotExamined,
        };
        for (cause, refusal) in [
            (MaintenanceCause::AlreadyRunning, Refusal::AlreadyRunning),
            (
                MaintenanceCause::SchedulerOutlivedBound,
                Refusal::BusyScheduler(ages),
            ),
            (
                MaintenanceCause::WriterOutlivedBound,
                Refusal::BusyWriter(ages),
            ),
            (
                MaintenanceCause::WriteQueueFull,
                Refusal::WriteQueueFull(ages),
            ),
            (MaintenanceCause::ReadsOpen, Refusal::BusyReads(ages)),
        ] {
            let busy = grax::MaintenanceBusy {
                cause,
                writer_age: age(7),
                oldest_read_age: Observed::NotExamined,
            };
            let refused = CompactionError::Refused(MaintenanceError::Busy(busy));
            assert_eq!(refusal_of(&refused), refusal);
        }
        let reads_only = grax::MaintenanceBusy {
            cause: MaintenanceCause::ReadsOpen,
            writer_age: Observed::Absent,
            oldest_read_age: age(9),
        };
        assert_eq!(
            refusal_of(&CompactionError::Refused(MaintenanceError::Busy(
                reads_only
            ))),
            Refusal::BusyReads(WireBusyAges {
                writer_age: WireObservedAge::Absent,
                oldest_read_age: WireObservedAge::Present { age_ms: 9 },
            })
        );
        for (under, code) in [
            (StorageError::NoSpace, WireErrorCode::IoError),
            (
                StorageError::Corrupt("MARKER".into()),
                WireErrorCode::Corruption,
            ),
        ] {
            let error = CompactionError::Refused(MaintenanceError::Storage(under));
            let refusal = refusal_of(&error);
            assert_eq!(refusal, Refusal::Failed { code }, "{error:?}");
            let text = to_json(&refusal).expect("encodes");
            assert!(!text.contains("MARKER"), "{text}");
        }
        let failed = Refusal::Failed {
            code: WireErrorCode::InternalError,
        };
        for (error, refusal) in [
            (CompactionError::AlreadyRunning, Refusal::AlreadyRunning),
            (CompactionError::NotHosted, failed),
            (CompactionError::NotStarted, failed),
            (CompactionError::Panicked, failed),
            (
                CompactionError::Refused(MaintenanceError::Storage(StorageError::Cancelled)),
                Refusal::Cancelled,
            ),
            (
                CompactionError::Refused(MaintenanceError::Storage(StorageError::DeadlineExceeded)),
                Refusal::LimitReached,
            ),
        ] {
            assert_eq!(refusal_of(&error), refusal, "{error:?}");
        }
        for (error, refusal) in [
            (BackupError::AlreadyRunning, Refusal::AlreadyRunning),
            (BackupError::ShuttingDown, Refusal::ShuttingDown),
            (BackupError::Cancelled, Refusal::Cancelled),
            (BackupError::LimitReached, Refusal::LimitReached),
            (BackupError::NotHosted, failed),
            (BackupError::NotStarted, failed),
            (BackupError::Panicked, failed),
        ] {
            assert_eq!(refusal_of(&error), refusal, "{error:?}");
        }
    }
}
