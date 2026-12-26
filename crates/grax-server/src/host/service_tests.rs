//! The service inside the host: how it is started, what ends it and what the run keeps. Each run
//! is made in a bounded child, as it takes the process's log.

use std::collections::HashMap;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use grax::{Database, StorageHealthState};
use grax_storage::{CloseLimits, Database as Storage, FaultSite, FaultStatusKind};

use super::open_tests::{in_module_child, input, prepared, Captured, Fixture};
use super::{run_host, ExitClass, HostInput, HostRun};
use crate::host_log::LogOutcome;
use crate::hosted::{CloseDetail, ReleaseStatus, RetainedDatabase};
use crate::lifecycle::{DurableOp, FaultPoint, WorkClass};
use crate::readiness::plant_poll_hook;
use crate::{ExecutionService, ListenerOutcome, ShutdownStatus, ShutdownStep, StepOutcome};

type Held = Arc<Mutex<Option<Storage>>>;

const SECRET: &str = "SECRET_SERVING_PAYLOAD";
/// What no line and nothing a child prints may hold.
const UNSAID: [&str; 2] = [SECRET, "injected coordinator panic"];

fn assert_unsaid(text: &str) {
    assert!(!UNSAID.iter().any(|unsaid| text.contains(unsaid)), "{text}");
}

/// The input of a run that logs warnings only, with one more setting and streams of its own.
fn input_with(
    fixture: &Fixture,
    set: &str,
    output: impl Write + Send + 'static,
    error: impl Write + Send + 'static,
) -> HostInput {
    let listen = "server.listen=127.0.0.1:0";
    let grpc = "server.grpc_listen=127.0.0.1:0";
    let arguments = ["logging.filter=warn", set, listen, grpc].map(|set| ["--set", set]);
    let mut input = HostInput::new(
        arguments.concat().into_iter().map(Into::into).collect(),
        Vec::new(),
        Some(fixture.root.clone()),
        Box::new(output),
        Box::new(error),
    );
    input.probes.stop_when_served = true;
    input
}

/// One run over a new database, made by `arm` into the case wanted.
fn run(fixture: &Fixture, arm: impl FnOnce(&mut HostInput)) -> (HostRun, Vec<String>) {
    let error = Captured::default();
    // Without the events of the queries, which are not the host's lines.
    let mut input = input(&fixture.root, &["--set", "logging.filter=warn"], &error);
    arm(&mut input);
    let run = run_host(input);
    let lines = error.lines();
    assert_unsaid(&lines.join("\n"));
    (run, lines)
}

/// Have the host's future do `work` with the service before it is shut down.
fn serving<F>(input: &mut HostInput, work: impl FnOnce(Arc<ExecutionService>) -> F + Send + 'static)
where
    F: std::future::Future<Output = ()> + 'static,
{
    input.probes.serving = Some(Box::new(move |service| Box::pin(work(service))));
}

fn released(status: Option<ReleaseStatus>) -> bool {
    matches!(status, Some(ReleaseStatus::Released { .. }))
}

fn ends_with(lines: &[String], expected: &[&str]) {
    assert!(lines.len() >= expected.len(), "{lines:?}");
    assert_eq!(
        lines[lines.len() - expected.len()..],
        *expected,
        "{lines:?}"
    );
}

/// The database is free, and holds `nodes` nodes.
fn assert_holds(fixture: &Fixture, nodes: u64) {
    let storage = Storage::open(fixture.database()).expect("the database is free");
    assert_eq!(storage.node_count().unwrap(), nodes);
}

async fn commit(service: &ExecutionService, writes: u64) {
    for _ in 0..writes {
        service
            .execute_write("CREATE (:L)".to_owned(), HashMap::new())
            .await
            .expect("the write is acknowledged");
    }
    // A write is answered before its record is published and its registration dropped, and a stop
    // that falls between counts it as one it waited for.
    let lifecycle = service.shutdown_coordinator().lifecycle();
    let until = Instant::now() + Duration::from_secs(30);
    while lifecycle.registered_work_count(WorkClass::Writer) != 0 {
        assert!(Instant::now() < until, "a writer stayed registered");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

macro_rules! in_a_child {
    ($name:ident, $body:ident) => {
        #[test]
        fn $name() {
            if let Some(shown) = in_module_child("service_tests", stringify!($name), $body) {
                assert_unsaid(&shown);
            }
        }
    };
}

in_a_child!(a_run_starts_the_service_and_stops_it_cleanly, clean_run);

fn clean_run() {
    let fixture = Fixture::new("clean");
    let (run, lines) = run(&fixture, |input| {
        serving(input, |service| async move {
            assert_eq!(service.backup_root(), None);
            commit(&service, 2).await;
        });
    });
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    let report = run.shutdown_report().expect("a service was stopped");
    assert_eq!(report.status(), ShutdownStatus::Stopped);
    let logs = report.log_outcomes().expect("the logs were closed");
    assert_eq!(
        logs.host,
        LogOutcome::Completed,
        "the host's log was adopted"
    );
    assert_eq!(logs.service, LogOutcome::Completed);
    assert!(released(run.close_status()));
    assert!(run.late_close().is_none());
    ends_with(
        &lines,
        &[
            "event=log_close log=service outcome=Completed",
            "event=log_close log=host outcome=Completed",
            "event=writes recorded=0 unpublished=0",
            "event=database_close status=released",
            "event=exit exit=clean result=clean release=released",
        ],
    );
    assert_holds(&fixture, 2);
}

in_a_child!(the_configured_backup_root_reaches_the_service, rooted_run);

fn rooted_run() {
    let fixture = Fixture::new("backup-root");
    let root = fixture.root.join("backups");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(
        fixture.root.join("grax.toml"),
        "config_version = 1\n[storage]\nbackup_root = \"backups\"\n",
    )
    .unwrap();
    let seen = Arc::new(Mutex::new(None));
    let kept = Arc::clone(&seen);
    let error = Captured::default();
    let mut input = input(&fixture.root, &["--config", "grax.toml"], &error);
    serving(&mut input, |service| async move {
        let other = PathBuf::from("other");
        assert_eq!(service.adopt_backup_root(other.clone()), Err(other));
        *kept.lock().unwrap() = service.backup_root().map(Path::to_path_buf);
    });

    let run = run_host(input);

    assert_eq!(run.exit_class(), ExitClass::Clean, "{:?}", error.lines());
    assert_eq!(seen.lock().unwrap().take(), Some(root));
}

#[test]
fn a_service_not_started_hosted_takes_no_backup_root() {
    let fixture = Fixture::new("unhosted-root");
    let database = Database::create(fixture.database()).unwrap();
    let service = ExecutionService::start(database, Default::default()).unwrap();
    let root = fixture.root.clone();

    assert_eq!(service.adopt_backup_root(root.clone()), Err(root));
    assert_eq!(service.backup_root(), None);
}

in_a_child!(a_refused_service_start_closes_the_database, refused_start);

fn refused_start() {
    let fixture = Fixture::new("refused-start");
    let claim = Arc::new(Mutex::new(None));
    let taken = Arc::clone(&claim);
    let (run, lines) = run(&fixture, |input| {
        // A database that is already served refuses a second service.
        input.probes.after_construction = Some(Box::new(move |database: &Database| {
            *taken.lock().unwrap() = Some(database.try_claim_service(1).unwrap());
        }));
    });
    assert_eq!(run.exit_class(), ExitClass::ServiceRefused, "{lines:?}");
    assert!(run.shutdown_report().is_none());
    assert!(released(run.close_status()));
    let failed = "event=failed exit=service_refused detail=service error=";
    assert!(
        lines.iter().any(|line| line.starts_with(failed)),
        "{lines:?}"
    );
    ends_with(&lines, &["event=database_close status=released"]);
    drop(claim);
    assert_holds(&fixture, 0);
}

in_a_child!(
    a_refused_release_fails_the_run_and_keeps_the_handle,
    refused_release
);

fn refused_release() {
    let fixture = Fixture::new("refused-release");
    let clone = Arc::new(Mutex::new(None::<Database>));
    let taken = Arc::clone(&clone);
    let (mut run, lines) = run(&fixture, |input| {
        input.probes.after_construction = Some(Box::new(move |database: &Database| {
            *taken.lock().unwrap() = Some(database.clone());
        }));
    });
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed, "{lines:?}");
    assert_eq!(run.close_status(), Some(ReleaseStatus::Refused));
    assert_eq!(run.close_detail(), Some(CloseDetail::FacadeHeld));
    ends_with(
        &lines,
        &[
            "event=database_close status=refused close=FacadeHeld",
            "event=failed exit=shutdown_step_failed detail=database_close close=FacadeHeld health=healthy",
            "event=exit exit=shutdown_step_failed result=failed_steps release=refused",
        ],
    );
    let Some(RetainedDatabase::Facade(retained)) = run.take_retained_database() else {
        panic!("the facade was not given back");
    };
    drop(clone.lock().unwrap().take());
    // What the run kept still holds the path.
    assert!(Storage::open(fixture.database()).is_err());
    retained
        .close_with(CloseLimits::default())
        .map(drop)
        .unwrap();
    assert_holds(&fixture, 0);
}

/// A run whose release is refused, for a clone of its database that outlives it. `arm` is given a
/// clone of the storage to use while the service is up.
fn refused_shutdown(fixture: &Fixture, arm: impl FnOnce(&mut HostInput, Held)) -> Vec<String> {
    let held: Held = Arc::default();
    let taken = held.clone();
    let clone = Arc::new(Mutex::new(None::<Database>));
    let kept = clone.clone();
    let (run, lines) = run(fixture, |input| {
        input.probes.before_construction = Some(Box::new(move |storage: &Storage| {
            *taken.lock().unwrap() = Some(storage.clone());
        }));
        input.probes.after_construction = Some(Box::new(move |database: &Database| {
            *kept.lock().unwrap() = Some(database.clone());
        }));
        arm(input, held);
    });
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed, "{lines:?}");
    lines
}

/// The health that ends the one failure line of a failed shutdown.
fn assert_failed_health(lines: &[String], health: &str) {
    let failed = lines.iter().find(|line| line.starts_with("event=failed "));
    let failed = failed.expect("a failure line");
    assert!(
        failed.starts_with("event=failed exit=shutdown_step_failed "),
        "{failed}"
    );
    assert!(failed.ends_with(&format!(" health={health}")), "{failed}");
}

/// Wait in the host's future until the service says its store is in `state`.
async fn until_health(service: &ExecutionService, state: StorageHealthState) {
    let bound = Instant::now() + Duration::from_secs(20);
    while service.readiness().evaluation.assessment.health != state {
        assert!(Instant::now() < bound, "never {state:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

in_a_child!(
    a_failed_shutdown_says_a_failure_seen_while_serving,
    failure_while_serving
);

fn failure_while_serving() {
    let fixture = Fixture::new("late-health");
    let lines = refused_shutdown(&fixture, |input, held| {
        serving(input, |service| async move {
            let storage = held.lock().unwrap().clone().expect("a clone");
            let _ =
                storage.report_status_for_test(FaultStatusKind::Io, "injected", FaultSite::Flush);
            until_health(&service, StorageHealthState::WriteUnavailable).await;
        });
    });
    assert_failed_health(&lines, "write_unavailable");
}

in_a_child!(
    a_failed_shutdown_says_the_last_health_however_old,
    old_health
);

fn old_health() {
    let fixture = Fixture::new("old-health");
    let (release, hung) = mpsc::channel::<()>();
    let mut polls = 0;
    // The first poll passes; the next stays in until it is released.
    plant_poll_hook(
        move || {
            polls += 1;
            if polls > 1 {
                let _ = hung.recv();
            }
        },
        Duration::from_secs(10),
    );
    let lines = refused_shutdown(&fixture, |input, _| {
        serving(input, |service| async move {
            // Too old to count as current.
            until_health(&service, StorageHealthState::Unknown).await;
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(500));
                drop(release);
            });
        });
    });
    assert_failed_health(&lines, "healthy");
}

in_a_child!(
    a_panic_before_the_handover_still_hands_the_log_over,
    panic_before_handover
);

fn panic_before_handover() {
    let fixture = Fixture::new("before-handover");
    let (run, lines) = run(&fixture, |input| {
        input.probes.before_handover = Some(Box::new(|| panic!("{SECRET}")));
    });
    assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{lines:?}");
    let report = run.shutdown_report().expect("the service was stopped");
    let logs = report.log_outcomes().expect("the logs were closed");
    assert_eq!(
        logs.host,
        LogOutcome::Completed,
        "the host's log was adopted"
    );
    assert!(released(run.close_status()));
    let failed = "event=failed exit=task_panicked detail=serving location=service_tests.rs:";
    assert!(
        lines.iter().any(|line| line.starts_with(failed)),
        "{lines:?}"
    );
    assert_holds(&fixture, 0);
}

in_a_child!(
    a_panic_after_the_service_exists_still_stops_it,
    panic_while_serving
);

fn panic_while_serving() {
    let fixture = Fixture::new("serving-panic");
    let (run, lines) = run(&fixture, |input| {
        serving(input, |service| async move {
            commit(&service, 1).await;
            panic!("{SECRET}");
        });
    });
    assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{lines:?}");
    assert!(run.shutdown_report().is_some());
    assert!(released(run.close_status()));
    // The cause is said before the service is stopped, and once.
    let at = |start: &str| {
        lines
            .iter()
            .position(|line| line.starts_with(start))
            .unwrap_or_else(|| panic!("no {start} in {lines:?}"))
    };
    assert!(at("event=failed exit=task_panicked detail=serving") < at("event=waiting"));
    assert!(at("event=waiting detail=shutdown") < at("event=database_close"));
    let said = lines.iter().filter(|line| line.starts_with("event=failed"));
    assert_eq!(said.count(), 1, "{lines:?}");
    ends_with(
        &lines,
        &["event=exit exit=task_panicked result=failed_steps release=released"],
    );
    assert_holds(&fixture, 1);
}

in_a_child!(
    unfinished_work_is_waited_for_before_the_run_ends,
    unfinished_work
);

fn unfinished_work() {
    let fixture = Fixture::new("unfinished");
    let (run, lines) = run(&fixture, |input| {
        serving(input, |service| async move {
            commit(&service, 1).await;
            // More than the shutdown's own tries, so the late close finds it unfinished too.
            let lifecycle = service.shutdown_coordinator().lifecycle();
            for _ in 0..9 {
                lifecycle.arm_durable_fault(DurableOp::Seal, None, true);
            }
        });
    });
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed, "{lines:?}");
    let waited = "event=waiting detail=unfinished_work".to_owned();
    assert!(lines.contains(&waited), "{lines:?}");
    let report = run.shutdown_report().unwrap();
    assert_eq!(report.durable_work_settled(), Some(false));
    let late = run.late_close().expect("the late close ran");
    assert!(released(Some(late.release_status())));
    assert!(released(run.close_status()));
    ends_with(
        &lines,
        &[
            "event=writes recorded=0 unpublished=0",
            "event=database_close status=released",
            "event=failed exit=shutdown_step_failed detail=unfinished_work late_close=ran health=healthy",
            "event=exit exit=shutdown_step_failed result=failed_steps release=released",
        ],
    );
    assert_holds(&fixture, 1);
}

in_a_child!(a_failed_coordinator_task_is_asked_again, failed_task);

fn failed_task() {
    let fixture = Fixture::new("failed-task");
    let (run, lines) = run(&fixture, |input| {
        serving(input, |service| async move {
            commit(&service, 1).await;
            // The second panic is while it recovers from the first, so its task fails.
            let coordinator = service.shutdown_coordinator();
            coordinator.arm_fault_for_test(FaultPoint::BeforeBarrier(ShutdownStep::CancelWork));
            coordinator
                .arm_fault_for_test(FaultPoint::BarrierRecorded(ShutdownStep::FinishCommits));
        });
    });
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed, "{lines:?}");
    assert!(
        lines.contains(&"event=waiting detail=shutdown".to_owned()),
        "{lines:?}"
    );
    let report = run
        .shutdown_report()
        .expect("the second call gave the report");
    assert_eq!(report.status(), ShutdownStatus::Failed);
    assert_eq!(report.durable_work_settled(), Some(false));
    assert!(run.late_close().is_some());
    assert!(released(run.close_status()));
    for ended in [run.http_outcome(), run.grpc_outcome()] {
        assert_eq!(ended, Some(ListenerOutcome::Stopped), "it was not kept");
    }
    assert_holds(&fixture, 1);
}

in_a_child!(
    a_twice_panicked_coordinator_ends_the_run_unclean,
    twice_panicked
);

fn twice_panicked() {
    let fixture = Fixture::new("twice-panicked");
    // With the log on the other stream, what only the error stream gets shows.
    let (output, error) = (Captured::default(), Captured::default());
    let set = "logging.destination=stdout";
    let mut input = input_with(&fixture, set, output.clone(), error.clone());
    {
        serving(&mut input, |service| async move {
            commit(&service, 3).await;
            // Both after the writer's join has begun, so the work reads as finished.
            let coordinator = service.shutdown_coordinator();
            coordinator.arm_fault_for_test(FaultPoint::BeforeBarrier(ShutdownStep::JoinWriter));
            coordinator.arm_fault_for_test(FaultPoint::BarrierRecorded(ShutdownStep::JoinWriter));
        });
    }
    let run = run_host(input);
    let lines = error.lines();
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed, "{lines:?}");
    for protocol in ["http", "grpc"] {
        let start = format!("event=listening protocol={protocol} address=");
        assert!(
            lines.iter().any(|line| line.starts_with(&start)),
            "{lines:?}"
        );
    }
    let report = run.shutdown_report().unwrap();
    assert_eq!(report.durable_work_settled(), Some(true));
    for step in [ShutdownStep::JoinLog, ShutdownStep::ReleaseBackend] {
        assert!(
            report
                .step_outcomes()
                .contains(&(step, StepOutcome::NotRun)),
            "{report:?}"
        );
    }
    assert_eq!(report.log_outcomes(), None);
    assert!(run.late_close().is_none());
    assert_eq!(run.close_status(), Some(ReleaseStatus::NotCompleted));
    for log in ["service", "host"] {
        let unknown = format!("event=log_close log={log} outcome=unknown");
        assert!(lines.contains(&unknown), "{lines:?}");
    }
    ends_with(
        &lines,
        &[
            "event=database_close status=not_completed close=not_run",
            "event=failed exit=shutdown_step_failed detail=database_close close=not_run health=healthy",
            "event=exit exit=shutdown_step_failed result=failed_steps release=not_completed",
        ],
    );
    // The log is not closed, and neither line was sent its way.
    let logged = output.lines();
    assert!(
        !logged
            .iter()
            .any(|line| ["database_close", "event=failed", "event=exit"]
                .iter()
                .any(|event| line.contains(event))),
        "{logged:?}"
    );
    // The run still holds the service, and with it the database.
    assert!(Storage::open(fixture.database()).is_err(), "it was let go");
    drop(run);
    assert_holds(&fixture, 3);
}

/// Stops the log's writer inside the stream until the sender of its channel goes.
struct Stuck(mpsc::Sender<()>, mpsc::Receiver<()>);

impl Write for Stuck {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if std::thread::current().name() == Some("grax-log-writer") {
            let _ = self.0.send(());
            let _ = self.1.recv();
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A run whose log's writer never leaves the error stream, with these coordinator panics. That it
/// returns at all is the proof; the child is bounded.
fn with_a_stuck_log(before: ShutdownStep, recorded: ShutdownStep) {
    let fixture = Fixture::new("stuck-log");
    let (entered, inside) = mpsc::channel();
    let (release, held) = mpsc::channel();
    let set = "shutdown.log_join_ms=100";
    let mut input = input_with(&fixture, set, io::sink(), Stuck(entered, held));
    serving(&mut input, move |service| async move {
        commit(&service, 1).await;
        tracing::warn!("the writer takes this");
        inside.recv_timeout(Duration::from_secs(30)).unwrap();
        let coordinator = service.shutdown_coordinator();
        coordinator.arm_fault_for_test(FaultPoint::BeforeBarrier(before));
        coordinator.arm_fault_for_test(FaultPoint::BarrierRecorded(recorded));
    });
    let run = run_host(input);
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed);
    // The stream keeps no line, so the listeners show in how they ended.
    for ended in [run.http_outcome(), run.grpc_outcome()] {
        assert!(ended.is_some(), "a listener was not bound");
    }
    drop(release);
}

in_a_child!(a_stuck_log_stream_does_not_hold_a_retry, stuck_retry);

fn stuck_retry() {
    with_a_stuck_log(ShutdownStep::CancelWork, ShutdownStep::FinishCommits);
}

in_a_child!(an_unclosed_log_does_not_hold_the_last_lines, stuck_unclosed);

fn stuck_unclosed() {
    with_a_stuck_log(ShutdownStep::JoinWriter, ShutdownStep::JoinWriter);
}

in_a_child!(
    the_recovery_figures_are_those_of_the_startup_report,
    recovery_figures
);

/// The value of `key` in the startup report.
fn reported(lines: &[String], key: &str) -> u64 {
    let report = lines
        .iter()
        .find(|line| line.starts_with("event=startup_report "))
        .unwrap_or_else(|| panic!("{lines:?}"));
    let found = report
        .split_whitespace()
        .find_map(|field| field.strip_prefix(key)?.strip_prefix('='));
    found.unwrap().parse().unwrap()
}

fn recovery_figures() {
    let fixture = prepared("host-recovery", true);
    let shown = Arc::new(Mutex::new(String::new()));
    let kept = Arc::clone(&shown);
    let (run, lines) = run(&fixture, |input| {
        serving(input, move |service| async move {
            *kept.lock().unwrap() = service.sampler().render(Instant::now());
        });
    });
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    let shown = shown.lock().unwrap().clone();
    let millis = reported(&lines, "open_elapsed_ms");
    let time = format!(
        "\nstore_recovery_open_seconds {}.{:03}\n",
        millis / 1000,
        millis % 1000
    );
    assert!(shown.contains(&time), "{time}{shown}");
    // The host's own log, taken up with it.
    assert!(
        shown.contains("\nstore_log_records_dropped_total 0\n"),
        "{shown}"
    );
    let bytes = reported(&lines, "log_bytes_before_open");
    let volume = format!("\nstore_recovery_log_bytes_before_open {bytes}\n");
    assert!(shown.contains(&volume), "{volume}{shown}");
}
