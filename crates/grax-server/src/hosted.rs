//! Options for a service run by a host process, which wants a bounded, reported shutdown.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use grax::{Database, DatabaseCloseError};
use grax_storage::CloseLimits;

#[cfg(test)]
use crate::lifecycle::DurableOp;
use crate::lifecycle::{Lifecycle, ShutdownStep, WorkClass};
use crate::read_executor::{ActiveServiceGuardCell, DatabaseCell};
use crate::writer::{WriteRecord, WriterLane};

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
    /// The wait for in-flight reads to let go of the database. Default 30 s.
    pub reader_drain: Duration,
    /// The wait for the listeners to stop. Default 30 s.
    pub transport_join: Duration,
    /// The wait for each log writer to finish. Default 5 s.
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
    ) -> Self {
        DurableWork {
            lifecycle,
            db,
            guard,
            writer,
            record,
            cancelled: AtomicBool::new(false),
            commits_drained: AtomicBool::new(false),
            scheduler_joined: AtomicBool::new(false),
            writer_joined: AtomicBool::new(false),
            finishing: Mutex::new(()),
        }
    }

    /// Seal admission, turn the write record on and cancel registered work, each if still
    /// missing. Nothing is cancelled unless the first two are done. False if a token panicked.
    pub(crate) fn seal(&self) -> bool {
        if !self.lifecycle.admission_sealed() {
            self.lifecycle.seal_admission();
        }
        self.record.turn_on_if_sealed(&self.lifecycle);
        if self.cancelled.load(Ordering::SeqCst) {
            return true;
        }
        #[cfg(test)]
        self.lifecycle.durable_fault_point(DurableOp::Cancel);
        let clean = self.lifecycle.cancel_registered_work();
        #[cfg(test)]
        self.lifecycle.durable_ran(DurableOp::Cancel);
        self.cancelled.store(true, Ordering::SeqCst);
        clean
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

    /// Wait for every accepted write. Never bounded.
    pub(crate) fn drain_commits(&self) {
        self.seal();
        if !self.commits_drained.load(Ordering::SeqCst) {
            #[cfg(test)]
            self.lifecycle.durable_fault_point(DurableOp::Commits);
            self.lifecycle.wait_for_class_drained(WorkClass::Writer);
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
    /// The close was not attempted or did not complete. A handle it did not give up stays with the
    /// service until the service is dropped.
    NotCompleted,
}

/// A database that is still to be closed, or that a close did not give up.
pub(crate) enum RetainedDatabase {
    Facade(Database),
    /// The storage handle, where there is no facade or the facade is already gone.
    Storage(grax_storage::Database),
}

pub(crate) struct Closed {
    pub(crate) status: ReleaseStatus,
    #[allow(dead_code)] // never read: kept for the ownership it holds
    pub(crate) retained: Option<RetainedDatabase>,
    /// A refusal of a kind not known here. It owns whatever it did not give up.
    #[allow(dead_code)]
    unrecognised: Option<DatabaseCloseError>,
}

impl Closed {
    fn not_completed(retained: Option<RetainedDatabase>) -> Closed {
        Closed {
            status: ReleaseStatus::NotCompleted,
            retained,
            unrecognised: None,
        }
    }
}

/// Close `database` and say what became of it. It takes nothing of a service's, so it serves as
/// well where there is none.
pub(crate) fn close_database(database: RetainedDatabase, limits: CloseLimits) -> Closed {
    let storage_result = match database {
        RetainedDatabase::Facade(db) => match db.close_with(limits) {
            Ok(report) => Ok(report),
            Err(DatabaseCloseError::Storage(error)) => Err(error),
            Err(DatabaseCloseError::Held { database, .. }) => {
                return Closed::not_completed(Some(RetainedDatabase::Facade(database)));
            }
            Err(other) => {
                return Closed {
                    unrecognised: Some(other),
                    ..Closed::not_completed(None)
                };
            }
        },
        RetainedDatabase::Storage(storage) => storage.close_with(limits),
    };
    match storage_result {
        Ok(report) => Closed {
            status: ReleaseStatus::Released {
                overran: report.elapsed > report.limit,
            },
            retained: None,
            unrecognised: None,
        },
        Err(error) => Closed::not_completed(Some(RetainedDatabase::Storage(error.into_database()))),
    }
}

/// The release step of a hosted shutdown. What it cannot give up it keeps, for as long as the
/// coordinator, and so the service, lives.
pub(crate) struct Release {
    durable: Arc<DurableWork>,
    read_db: DatabaseCell,
    read_guard: ActiveServiceGuardCell,
    limits: CloseLimits,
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
    ) -> Self {
        Release {
            durable,
            read_db,
            read_guard,
            limits,
            outcome: Mutex::new(Closed::not_completed(None)),
        }
    }

    pub(crate) fn status(&self) -> ReleaseStatus {
        self.outcome
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .status
    }

    /// Close the database if the durable work is done and no reader still holds it. The error says
    /// why it is still held.
    pub(crate) fn run(&self) -> Result<(), &'static str> {
        if !self.durable.settled() {
            return Err("durable work is unfinished");
        }
        let _guards = GuardsLast([&self.read_guard, &self.durable.guard]);
        let (read_db, read_readers) = self.read_db.take();
        // The close needs the only handle.
        drop(read_db);
        let (db, readers) = self.durable.db.take();
        let db = db.ok_or("the database was already released")?;
        let database = RetainedDatabase::Facade(db);
        let closed = if read_readers + readers > 0 {
            Closed::not_completed(Some(database))
        } else {
            close_database(database, self.limits)
        };
        let status = closed.status;
        *self.outcome.lock().unwrap_or_else(PoisonError::into_inner) = closed;
        #[cfg(test)]
        self.durable.lifecycle.durable_fault_point(DurableOp::Close);
        match status {
            ReleaseStatus::Released { .. } => Ok(()),
            ReleaseStatus::NotCompleted => Err("the database did not close"),
        }
    }
}

#[cfg(test)]
thread_local! {
    static PANIC_IN_START: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Make the next hosted start on this thread panic once its helpers exist.
#[cfg(test)]
pub(crate) fn arm_start_panic() {
    PANIC_IN_START.set(true);
}

#[cfg(test)]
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
        ShutdownStatus, ShutdownStep, StepOutcome, TestEvent, TestGate, WorkClass,
    };
    use crate::read_executor::TestHook;
    use crate::writer::WriterHook;
    use crate::{ExecutionService, QueryMode, ServerConfig, ServerWriteError, WriteStatus};
    use grax::log::{BoundedLogController, LogConfig};
    use grax::Database;
    use grax_core::{ActiveServiceClaim, ErrorCode};
    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
    use std::collections::HashMap;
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
            None,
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
            report_tx.send(service.shutdown_coordinator().project_shutdown_report())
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
                    UNRELEASED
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
            drop(service);
            drop(Database::open(&path).expect("dropping the service releases it"));
        });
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
                None,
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

    /// A log output that notes when the log worker lets go of it, which is when the log closed.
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
        log_closed: Arc<AtomicBool>,
        _scratch: Scratch,
    }

    type Write = Pin<Box<dyn Future<Output = Result<(), ServerWriteError>>>>;

    impl Run {
        fn start(tag: &str, writer_hook: WriterHook, plan: grax_storage::FaultPlan) -> Run {
            let cleanup = temporary(tag);
            let path = cleanup.path().expect("reserved path");
            let storage =
                grax_storage::Database::create_with_fault_plan_for_test(&path, plan.clone())
                    .expect("create gated storage");
            let db = Database::from_storage_for_test(storage).expect("wrap gated database");
            let claim = db.storage().serving_claim().clone();
            let log_closed = Arc::new(AtomicBool::new(false));
            let controller = BoundedLogController::with_writer(
                db.governor(),
                LogConfig::default(),
                LogOutput(Arc::clone(&log_closed)),
            )
            .expect("log controller");
            let (events_tx, events) = mpsc::channel();
            let service = ExecutionService::start_hooked(
                db,
                ServerConfig::default(),
                TestHook::default(),
                writer_hook,
                Lifecycle::new_with_test_event_sender(events_tx),
                Some(HostedOptions::default()),
                Some(controller),
            )
            .expect("hosted start");
            Run {
                release: Release(plan, Vec::new()),
                service,
                claim,
                path,
                events,
                log_closed,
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
            assert!(!self.log_closed.load(Ordering::SeqCst), "log closed");
            assert!(!self.service.db_cell().is_released());
            assert!(!self.service.read_executor_db_cell().is_released());
            assert!(self.claim.is_active());
        }

        fn assert_released(&self) {
            assert!(self.log_closed.load(Ordering::SeqCst), "log open");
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

    #[test]
    fn an_operation_that_keeps_failing_leaves_logs_open_and_cells_full() {
        bounded(|| {
            let run = Run::new("keeps-failing");
            // `JoinWriter`, then `JoinLog` running it first.
            run.fail(DurableOp::Writer);
            run.fail(DurableOp::Writer);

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
            assert_eq!(report.durable_work_settled(), Some(false));
            assert_eq!(report.release_status(), Some(ReleaseStatus::NotCompleted));
            run.assert_left_open();

            run.fail(DurableOp::Writer);
            assert!(!run.service.finish_durable_work(), "the retry unwound");
            run.assert_left_open();
            assert!(run.service.finish_durable_work());
            assert_eq!(run.report(), report, "the report is as published");
            run.assert_left_open();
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
            assert!(!run.log_closed.load(Ordering::SeqCst));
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
                std::thread::spawn(move || done_tx.send(service.finish_durable_work()));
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
                assert_eq!(closed.status, ReleaseStatus::NotCompleted);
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
}
