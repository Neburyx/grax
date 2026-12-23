//! Options for a service run by a host process, which wants a bounded, reported shutdown.

use std::time::Duration;

use grax_storage::CloseLimits;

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
        Lifecycle, ShutdownReport, ShutdownResult, ShutdownStatus, ShutdownStep, StepOutcome,
        TestEvent, WorkClass,
    };
    use crate::read_executor::TestHook;
    use crate::writer::WriterHook;
    use crate::{ExecutionService, ServerConfig};
    use grax::Database;
    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
    use std::collections::HashMap;
    use std::future::Future;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::pin::Pin;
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

    fn poll_once<F: Future>(future: &mut Pin<Box<F>>) -> Poll<F::Output> {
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
            let db =
                Database::create(cleanup.path().expect("reserved path")).expect("create database");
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
            assert_drain_timed_out(&report);
            assert_eq!(hold.parked(), 1, "the read was not interrupted");
            drop(hold);
            drop(runtime.block_on(read));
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
            let hosted =
                ExecutionService::start_hosted(db.clone(), ServerConfig::default(), options)
                    .expect("hosted start");
            assert_eq!(hosted.hosted_options(), Some(options));
            assert_eq!(hosted.shutdown(), ShutdownResult::Stopped);
            drop(hosted);
            drop(db);

            let db = Database::open(&path).expect("reopen");
            let embedded = ExecutionService::start(db.clone(), ServerConfig::default())
                .expect("embedded start");
            assert_eq!(embedded.hosted_options(), None);
            assert_eq!(embedded.shutdown(), ShutdownResult::Stopped);
            drop((embedded, db));
            cleanup.checked_cleanup().expect("clean up");
        });
    }
}
