//! What a run says about its shutdown: the writes it waited for, the late copy of them, and the
//! request ids it prints. Each run is made in a bounded child, as it takes the process's log.

use std::collections::HashMap;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use grax_storage::FaultPlan;

use super::open_tests::{in_module_child, input, Captured, Fixture};
use super::report::{exit_line, id_fields, operation_line, write_lines};
use super::{run_host, ExitClass, HostRun};
use crate::hosted::ReleaseStatus;
use crate::lifecycle::DurableOp;
use crate::service::QueryMode;
use crate::{ErrorCode, ExecutionService, OperationAtShutdown, OperationKind, OperationOutcome};

const BOUND: Duration = Duration::from_secs(20);

macro_rules! in_a_child {
    ($name:ident, $body:ident) => {
        #[test]
        fn $name() {
            in_module_child("report_tests", stringify!($name), $body);
        }
    };
}

/// The text between the quotes, read back as the JSON string it is.
fn read_back(fields: &str) -> String {
    let (_, quoted) = fields.split_once("request_id=").unwrap();
    serde_json::from_str(quoted).unwrap()
}

#[test]
fn a_request_id_cannot_end_its_field_or_its_line() {
    let id = "a\n b\r\t\x07\x7f\"quote\" back\\slash=é😀\u{2028}";
    let fields = id_fields(id);
    assert_eq!(
        fields,
        "request_id=\"a\\u000a b\\u000d\\u0009\\u0007\\u007f\\\"quote\\\" \
         back\\\\slash=\\u00e9\\ud83d\\ude00\\u2028\""
    );
    assert_eq!(read_back(&fields), id);
}

#[test]
fn a_long_request_id_is_cut_and_says_so() {
    let whole = "x".repeat(128);
    assert_eq!(id_fields(&whole), format!("request_id=\"{whole}\""));
    assert_eq!(
        id_fields(&"x".repeat(129)),
        format!("request_id_cut=true request_id=\"{whole}\"")
    );
    // An escape that would not fit is left out whole, as is what follows it.
    for (last, fill) in [("\"", 127), ("\\", 127), ("\n", 123), ("é", 123)] {
        let start = "x".repeat(fill);
        let fields = id_fields(&format!("{start}{last}y"));
        assert_eq!(
            fields,
            format!("request_id_cut=true request_id=\"{start}\"")
        );
    }
}

#[test]
fn the_last_line_names_the_release_by_what_happened() {
    for (status, release) in [
        (ReleaseStatus::Released { overran: false }, "released"),
        (ReleaseStatus::Released { overran: true }, "released"),
        (ReleaseStatus::Refused, "refused"),
        (ReleaseStatus::NotCompleted, "not_completed"),
    ] {
        assert_eq!(
            exit_line(ExitClass::Clean, "clean", status),
            format!("event=exit exit=clean result=clean release={release}")
        );
    }
}

#[test]
fn a_missing_record_is_not_reported_as_no_writes() {
    assert_eq!(write_lines(None), ["event=writes record=unavailable"]);
}

#[test]
fn an_operation_line_gives_the_kind_the_outcome_and_whole_milliseconds() {
    let line = operation_line(OperationAtShutdown {
        kind: OperationKind::Backup,
        waited: Duration::from_micros(12_999),
        outcome: OperationOutcome::Stopped,
    });
    assert_eq!(
        line,
        "event=operation kind=Backup outcome=Stopped waited_ms=12"
    );
}

in_a_child!(
    an_operation_that_shutdown_found_running_is_said_once,
    found_running
);

fn found_running() {
    let fixture = Fixture::new("operation");
    let error = Captured::default();
    // The operation's own line is not among the lines asked about here.
    let arguments = ["--set", "logging.filter=warn"];
    let mut input = input(&fixture.root, &arguments, &error);
    input.probes.serving = Some(Box::new(|service| {
        Box::pin(async move {
            let (arrive, arrived) = mpsc::channel();
            let (release, released) = mpsc::channel();
            *service.operator().before_run.lock().unwrap() = Some(Box::new(move || {
                arrive.send(()).unwrap();
                released.recv_timeout(BOUND).unwrap();
            }));
            let compacting = Arc::clone(&service);
            let mut compaction = Box::pin(async move { compacting.compact().await.map(drop) });
            std::future::poll_fn(|context| {
                assert!(std::future::Future::poll(compaction.as_mut(), context).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            arrived.recv_timeout(BOUND).expect("the run did not start");
            // Held until shutdown has found it running and cancelled it.
            thread::spawn(move || {
                let until = Instant::now() + BOUND;
                while service.operator().at_shutdown().is_none() {
                    assert!(Instant::now() < until, "no shutdown found the run");
                    thread::sleep(Duration::from_millis(5));
                }
                drop(service);
                release.send(()).unwrap();
            });
        })
    }));
    let run = run_host(input);
    let lines = error.lines();
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    let said: Vec<_> = lines
        .iter()
        .filter(|line| line.starts_with("event=operation "))
        .collect();
    assert_eq!(said.len(), 1, "{lines:?}");
    // Sealed or cancelled before it began, so storage refused it.
    let waited = said[0].strip_prefix("event=operation kind=Compaction outcome=Refused waited_ms=");
    waited.expect(said[0]).parse::<u64>().expect(said[0]);
}

/// One write under `id`, and the code its caller got.
async fn write(service: Arc<ExecutionService>, id: &'static str) -> Result<(), ErrorCode> {
    let mut lane = None;
    service
        .execute_query(
            QueryMode::Write,
            "CREATE (:L)".to_owned(),
            HashMap::new(),
            Some(id),
            &mut lane,
        )
        .await
        .map(drop)
        .map_err(|error| error.code())
}

/// Return once the writer is inside the held commit.
async fn held(plan: &FaultPlan) {
    let until = Instant::now() + BOUND;
    while plan.blocked_commit_arrivals() == 0 {
        assert!(Instant::now() < until, "no commit was held");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Opens the held commit when dropped, so that nothing waits on it for ever.
struct Release(FaultPlan);

impl Drop for Release {
    fn drop(&mut self) {
        self.0.release_blocked_commit();
    }
}

/// The run's lines about its writes, and its last line.
fn said(lines: &[String]) -> Vec<&str> {
    lines
        .iter()
        .map(String::as_str)
        .filter(|line| line.starts_with("event=write"))
        .chain(lines.last().map(String::as_str))
        .collect()
}

/// A run over a new database with the log on the other stream, and `work` done with its service
/// while commits are held.
fn run_with_held_commits<F>(
    name: &str,
    error: &Captured,
    work: impl FnOnce(Arc<ExecutionService>, FaultPlan) -> F + Send + 'static,
) -> HostRun
where
    F: std::future::Future<Output = ()> + 'static,
{
    let fixture = Fixture::new(name);
    let output = Captured::default();
    let arguments = [
        "--set",
        "logging.filter=warn",
        "--set",
        "logging.destination=stdout",
    ];
    let mut input = input(&fixture.root, &arguments, error);
    input.output = Box::new(output.clone());
    let plan = FaultPlan::new();
    input.probes.fault_plan = Some(plan.clone());
    input.probes.serving = Some(Box::new(move |service| {
        plan.arm_blocked_commit();
        Box::pin(work(service, plan))
    }));
    let run = run_host(input);
    // What follows the log's close is for standard error alone.
    let logged = output.lines().join("\n");
    for event in ["event=write", "event=log_close", "event=exit"] {
        assert!(!logged.contains(event), "{logged}");
    }
    run
}

in_a_child!(a_held_write_is_reported_as_its_caller_saw_it, held_writes);

fn held_writes() {
    let error = Captured::default();
    let got = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&got);
    let run = run_with_held_commits("held", &error, |service, plan| async move {
        // Its caller leaves while it is in the commit.
        let left = tokio::spawn(write(Arc::clone(&service), "left"));
        held(&plan).await;
        left.abort();
        let _ = left.await;
        let mut queued = Box::pin(write(service, "queued"));
        std::future::poll_fn(|context| {
            assert!(std::future::Future::poll(queued.as_mut(), context).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        // The shutdown refuses the queued write, and then the held one may finish.
        let release = Release(plan);
        tokio::spawn(async move {
            *seen.lock().unwrap() = Some(queued.await);
            drop(release);
        });
    });
    let lines = error.lines();
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    let operation = lines
        .iter()
        .find(|line| line.starts_with("event=operation"));
    assert_eq!(operation, None, "no operation was running");
    let code = got.lock().unwrap().expect("its caller was answered");
    let code = format!("{:?}", code.expect_err("it was refused"));
    let refused =
        format!("event=write status=Failed code={code} delivered=true request_id=\"queued\"");
    let said = said(&lines);
    assert!(said.contains(&refused.as_str()), "{lines:?}");
    assert!(
        said.contains(
            &"event=write status=Committed code=none delivered=false request_id=\"left\""
        ),
        "{lines:?}"
    );
    assert!(said.contains(&"event=writes recorded=2 unpublished=0"));
    assert_eq!(
        said.last().unwrap(),
        &"event=exit exit=clean result=clean release=released"
    );
}

in_a_child!(
    a_late_close_reports_the_late_copy_of_the_writes,
    late_writes
);

fn late_writes() {
    let error = Captured::default();
    let watched = error.clone();
    let got = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&got);
    let run = run_with_held_commits("late-writes", &error, |service, plan| async move {
        let lifecycle = service.shutdown_coordinator().lifecycle();
        // One more than the shutdown's own tries, so the host's wait says that it is waiting.
        for _ in 0..6 {
            lifecycle.arm_durable_fault(DurableOp::Commits, None, true);
        }
        tokio::spawn(async move {
            let answer = write(service, "late").await;
            *seen.lock().unwrap() = Some(answer);
        });
        held(&plan).await;
        // The report is published without the write; then it may finish.
        let release = Release(plan);
        thread::spawn(move || {
            let until = Instant::now() + BOUND;
            let waiting = "event=waiting detail=unfinished_work".to_owned();
            while !watched.lines().contains(&waiting) {
                assert!(Instant::now() < until, "the host never waited");
                thread::sleep(Duration::from_millis(5));
            }
            drop(release);
        });
    });
    let lines = error.lines();
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed, "{lines:?}");
    assert_eq!(*got.lock().unwrap(), Some(Ok(())), "its caller's answer");
    let published = run.shutdown_report().unwrap().writes_at_shutdown();
    assert!(published.expect("recorded").entries().is_empty());
    assert_eq!(
        said(&lines),
        [
            "event=write status=Committed code=none delivered=true request_id=\"late\"",
            "event=writes recorded=1 unpublished=0",
            "event=exit exit=shutdown_step_failed result=failed_steps release=released",
        ],
        "{lines:?}"
    );
    for line in [
        "event=late_close reader_drain=Completed",
        "event=log_close log=service outcome=Completed",
        "event=log_close log=host outcome=Completed",
    ] {
        assert!(lines.contains(&line.to_owned()), "{line}: {lines:?}");
    }
}
