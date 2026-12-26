//! The class a run ends with after a panic that did not end it where it happened: the log writer's,
//! which is contained, and those of the service's own threads. Each run is made in a bounded child,
//! as it takes the process's log and counts the process's panics.

use std::collections::HashMap;
use std::io::{self, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use grax_storage::Database as Storage;

use super::open_tests::{in_module_child, input, Captured, Fixture};
use super::{run_host, ExitClass, HostInput, HostRun};
use crate::host_log::LogOutcome;
use crate::lifecycle::ShutdownActionError;
use crate::metrics::plant_sample_hook;
use crate::panic_hook::reported_panics;
use crate::read_executor::TestHook;
use crate::writer::{Latch, WriterHook};
use crate::{
    BackupError, CompactionError, ExecutionService, FailureCause, ReleaseStatus, ShutdownStatus,
    ShutdownStep, StepOutcome,
};

const SECRET: &str = "SECRET_CLASS_PAYLOAD";
/// The event at which the error stream panics.
const TRIGGER: &str = "the stream panics here";

/// An error stream that panics at the write holding [`TRIGGER`].
struct PanicsAtTrigger(Captured);

impl Write for PanicsAtTrigger {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        assert!(
            !String::from_utf8_lossy(bytes).contains(TRIGGER),
            "{SECRET}"
        );
        self.0.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// One run over a new database, armed by `arm`, that ends released with its database free.
fn run(label: &str, arm: impl FnOnce(&mut HostInput, &Captured)) -> (HostRun, Vec<String>) {
    let arguments = ["--set", "logging.filter=error"];
    run_over(Fixture::new(label), &arguments, arm)
}

/// [`run`], over `fixture` and with `arguments`.
fn run_over(
    fixture: Fixture,
    arguments: &[&str],
    arm: impl FnOnce(&mut HostInput, &Captured),
) -> (HostRun, Vec<String>) {
    let error = Captured::default();
    let mut input = input(&fixture.root, arguments, &error);
    arm(&mut input, &error);
    let run = run_host(input);
    let lines = error.lines();
    assert!(!lines.concat().contains(SECRET), "{lines:?}");
    assert!(
        matches!(run.close_status(), Some(ReleaseStatus::Released { .. })),
        "{lines:?}"
    );
    Storage::open(fixture.database()).expect("the database is free");
    (run, lines)
}

/// Have the host's future do `work` with the service before it is shut down.
fn serving<F>(input: &mut HostInput, work: impl FnOnce(Arc<ExecutionService>) -> F + Send + 'static)
where
    F: std::future::Future<Output = ()> + 'static,
{
    input.probes.serving = Some(Box::new(move |service| Box::pin(work(service))));
}

/// Exactly one line that says `event`, and the ordered shutdown run once.
fn assert_run(lines: &[String], event: &str) {
    let failed: Vec<_> = lines
        .iter()
        .filter(|line| line.starts_with("event=failed "))
        .collect();
    assert_eq!(failed, [event], "{lines:?}");
    let steps = lines
        .iter()
        .filter(|line| line.starts_with("event=shutdown_step "));
    assert_eq!(steps.count(), 9, "{lines:?}");
}

/// What the child wrote: one panic line, for `thread` at a place in `file`, and no message.
fn assert_one_line(shown: &str, thread: &str, file: &str) {
    assert!(!shown.contains(SECRET), "{shown}");
    let line = format!("event=thread_panicked thread={thread} location={file}:");
    assert_eq!(shown.matches(&line).count(), 1, "{shown}");
    assert_eq!(shown.matches("thread_panicked").count(), 1, "{shown}");
}

macro_rules! in_a_child {
    ($name:ident, $body:ident, $shown:expr) => {
        #[test]
        fn $name() {
            if let Some(shown) = in_module_child("panic_class_tests", stringify!($name), $body) {
                let check: fn(&str) = $shown;
                check(&shown);
            }
        }
    };
}

/// A contained panic writes nothing of its own.
fn says_no_panic(shown: &str) {
    assert!(!shown.contains(SECRET), "{shown}");
    assert!(!shown.contains("thread_panicked"), "{shown}");
}

in_a_child!(
    a_log_writer_that_panics_fails_a_run_with_a_service,
    log_writer,
    says_no_panic
);

fn log_writer() {
    let (run, lines) = run("class-log", |input, error| {
        input.error = Box::new(PanicsAtTrigger(error.clone()));
        serving(input, |_| async { tracing::error!("{TRIGGER}") });
    });
    assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{lines:?}");
    let report = run.shutdown_report().expect("the service was stopped");
    let logs = report.log_outcomes().expect("the log step ran");
    assert_eq!(logs.host, LogOutcome::Panicked);
    assert_eq!(reported_panics(), 0, "the panic is a contained one");
    assert_run(
        &lines,
        "event=failed exit=task_panicked detail=log_close log=panicked health=healthy",
    );
}

in_a_child!(
    a_log_writer_that_panics_fails_a_run_without_a_service,
    log_writer_without_a_service,
    says_no_panic
);

fn log_writer_without_a_service() {
    let (run, lines) = run("class-log-no-service", |input, error| {
        input.error = Box::new(PanicsAtTrigger(error.clone()));
        input.probes.no_service = true;
        // Runs with the log installed and before it is closed.
        input.probes.settlement = Some(Box::new(|| tracing::error!("{TRIGGER}")));
    });
    assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{lines:?}");
    assert!(run.shutdown_report().is_none());
    assert_eq!(reported_panics(), 0, "the panic is a contained one");
    assert_eq!(
        lines[lines.len() - 2..],
        [
            "event=database_close status=released",
            "event=failed exit=task_panicked detail=log_close log=panicked health=unknown",
        ]
    );
}

in_a_child!(
    a_writer_that_panics_while_serving_fails_the_run,
    writer_loop,
    |shown| assert_one_line(shown, "grax-writer", "writer.rs")
);

fn writer_loop() {
    let (run, lines) = run("class-writer", |input, _| {
        let writer = WriterHook::default();
        writer.panic_before_tail.store(true, Ordering::SeqCst);
        input.probes.hooks = Some((TestHook::default(), writer));
        serving(input, |service| async move {
            let write = service.execute_write("CREATE (:L)".to_owned(), HashMap::new());
            let answered = tokio::time::timeout(Duration::from_secs(20), write).await;
            assert!(answered.is_ok(), "the write was not answered");
        });
    });
    assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{lines:?}");
    assert_run(
        &lines,
        "event=failed exit=task_panicked detail=shutdown step=JoinWriter health=healthy",
    );
}

in_a_child!(
    a_guarded_panic_that_ends_the_writer_is_said_and_fails_the_run,
    partly_entered_batch,
    |shown| {
        assert!(!shown.contains("partly entered"), "{shown}");
        assert_one_line(shown, "grax-writer", "writer.rs");
    }
);

/// A batch whose commit panics with only some of its writes entered: caught, then raised again.
fn partly_entered_batch() {
    let (run, lines) = run("class-rethrow", |input, _| {
        let (arrived, held) = std::sync::mpsc::channel();
        let latch = Arc::new(Latch::new(arrived));
        let submitted = Arc::new(AtomicUsize::new(0));
        let writer = WriterHook {
            entry_latch: Some(latch.clone()),
            try_send_invocations: Some(submitted.clone()),
            ..WriterHook::default()
        };
        writer.panic_after_first_win.store(true, Ordering::SeqCst);
        input.probes.hooks = Some((TestHook::default(), writer));
        serving(input, |service| async move {
            let write = || {
                let service = service.clone();
                tokio::spawn(async move {
                    let write = service.execute_write("CREATE (:L)".to_owned(), HashMap::new());
                    write.await.is_ok()
                })
            };
            // The writer is held at the first, so that the other two are taken as one batch.
            let first = write();
            let until = Instant::now() + Duration::from_secs(20);
            while held.try_recv().is_err() {
                assert!(Instant::now() < until, "the writer took no write");
                tokio::task::yield_now().await;
            }
            let batch = [write(), write()];
            while submitted.load(Ordering::SeqCst) < 3 {
                assert!(Instant::now() < until, "the writes were not submitted");
                tokio::task::yield_now().await;
            }
            latch.open();
            assert!(first.await.expect("the first write ran"));
            for write in batch {
                assert!(!write.await.expect("the write ran"));
            }
        });
    });
    assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{lines:?}");
    assert_eq!(reported_panics(), 1);
    assert_run(
        &lines,
        "event=failed exit=task_panicked detail=shutdown step=JoinWriter health=healthy",
    );
}

in_a_child!(
    a_read_that_panics_outside_its_guard_fails_the_run,
    read_executor,
    |shown| assert_one_line(shown, "grax-host-worker", "read_executor.rs")
);

fn read_executor() {
    let (run, lines) = run("class-read", |input, _| {
        let mut read = TestHook::default();
        read.panic_outside_drive = Some(SECRET.into());
        input.probes.hooks = Some((read, WriterHook::default()));
        serving(input, |service| async move {
            let read = service.execute_read("MATCH (n) RETURN n".to_owned(), HashMap::new());
            let answered = tokio::time::timeout(Duration::from_secs(20), read)
                .await
                .expect("the read was answered");
            assert!(answered.is_err());
        });
    });
    assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{lines:?}");
    assert_run(
        &lines,
        "event=failed exit=task_panicked detail=panic source=thread health=healthy",
    );
}

in_a_child!(
    a_panic_answered_within_its_request_leaves_the_class_alone,
    contained_read,
    says_no_panic
);

/// The read's panic is on a thread of Grax's own; the request is answered with an error and the
/// server serves on.
fn contained_read() {
    let (run, lines) = run("class-contained", |input, _| {
        let mut read = TestHook::default();
        read.arm_panic_after_columns(SECRET.into());
        input.probes.hooks = Some((read, WriterHook::default()));
        serving(input, |service| async move {
            let write = service.execute_write("CREATE (:L)".to_owned(), HashMap::new());
            write.await.expect("the write is acknowledged");
            for panics in [true, false] {
                let read = service.execute_read("MATCH (n) RETURN n".to_owned(), HashMap::new());
                let mut rows = read.await.expect("the read began");
                assert_eq!(rows.next_batch().await.is_err(), panics);
            }
        });
    });
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    assert_eq!(reported_panics(), 0);
    let failed = lines.iter().any(|line| line.starts_with("event=failed "));
    assert!(!failed, "{lines:?}");
}

in_a_child!(
    a_sampler_that_panics_while_serving_fails_the_run,
    sampler_read,
    |shown| assert_one_line(shown, "grax-metrics-sample", "panic_class_tests.rs")
);

/// The first read of the metrics thread panics; it is caught there and the server serves on.
fn sampler_read() {
    let mut first = true;
    plant_sample_hook(
        move || assert!(!std::mem::take(&mut first), "{SECRET}"),
        Duration::from_secs(10),
    );
    let (run, lines) = run("class-sampler", |input, _| {
        serving(input, |_| async {
            // The hook counts the panic on the sampler's thread.
            let until = Instant::now() + Duration::from_secs(20);
            while reported_panics() == 0 {
                assert!(Instant::now() < until, "the read did not panic");
                tokio::task::yield_now().await;
            }
        });
    });
    assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{lines:?}");
    assert_run(
        &lines,
        "event=failed exit=task_panicked detail=panic source=thread health=healthy",
    );
}

/// Make the next operation of `service` panic on its thread.
fn panics_next(service: &ExecutionService) {
    *service.operator().before_run.lock().unwrap() = Some(Box::new(|| panic!("{SECRET}")));
}

/// The run ended as one with no panic does.
fn assert_clean((run, lines): (HostRun, Vec<String>)) {
    assert_eq!(run.exit_class(), ExitClass::Clean, "{lines:?}");
    assert_eq!(reported_panics(), 0);
    let failed = lines.iter().any(|line| line.starts_with("event=failed "));
    assert!(!failed, "{lines:?}");
}

in_a_child!(
    a_compaction_that_panics_while_serving_leaves_the_class_alone,
    panicked_compaction,
    says_no_panic
);

fn panicked_compaction() {
    assert_clean(run("class-compaction", |input, _| {
        serving(input, |service| async move {
            panics_next(&service);
            let compacted = service.compact().await;
            assert!(
                matches!(compacted, Err(CompactionError::Panicked)),
                "{compacted:?}"
            );
        });
    }));
}

in_a_child!(
    a_backup_that_panics_while_serving_leaves_the_class_alone,
    panicked_backup,
    says_no_panic
);

fn panicked_backup() {
    let fixture = Fixture::new("class-backup");
    std::fs::create_dir(fixture.root.join("backups")).unwrap();
    std::fs::write(
        fixture.root.join("grax.toml"),
        "config_version = 1\n[storage]\nbackup_root = \"backups\"\n",
    )
    .unwrap();
    let arguments = ["--config", "grax.toml", "--set", "logging.filter=error"];
    assert_clean(run_over(fixture, &arguments, |input, _| {
        serving(input, |service| async move {
            panics_next(&service);
            let backed = service.backup("a").await;
            assert!(matches!(backed, Err(BackupError::Panicked)), "{backed:?}");
        });
    }));
}

in_a_child!(
    a_panic_in_a_shutdown_step_stays_a_failed_step,
    shutdown_action,
    |shown| assert_one_line(shown, "grax-host-worker", "panic_class_tests.rs")
);

fn shutdown_action() {
    let (run, lines) = run("class-step", |input, _| {
        serving(input, |service| async move {
            service.shutdown_coordinator().replace_action_for_test(
                ShutdownStep::CancelWork,
                Box::new(|| -> Result<(), ShutdownActionError> { panic!("{SECRET}") }),
            );
        });
    });
    assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed, "{lines:?}");
    assert_eq!(reported_panics(), 1, "it was counted, after the stop");
    let report = run.shutdown_report().expect("the service was stopped");
    assert_eq!(report.status(), ShutdownStatus::Failed);
    let panicked = (
        ShutdownStep::CancelWork,
        StepOutcome::Failed(FailureCause::Panicked),
    );
    assert!(report.step_outcomes().contains(&panicked), "{report:?}");
    assert_run(
        &lines,
        "event=failed exit=shutdown_step_failed detail=shutdown step=CancelWork health=healthy",
    );
}

in_a_child!(
    a_thread_that_panics_during_a_start_without_a_service_fails_the_run,
    start_without_a_service,
    |shown| assert_one_line(shown, "grax-example", "panic_class_tests.rs")
);

fn start_without_a_service() {
    let (run, lines) = run("class-start", |input, _| {
        input.probes.no_service = true;
        input.probes.after_construction = Some(Box::new(|_| {
            let panics = std::thread::Builder::new()
                .name("grax-example".to_owned())
                .spawn(|| panic!("{SECRET}"))
                .expect("a thread");
            assert!(panics.join().is_err());
        }));
    });
    assert_eq!(run.exit_class(), ExitClass::TaskPanicked, "{lines:?}");
    assert!(run.shutdown_report().is_none());
    assert_eq!(
        lines[lines.len() - 2..],
        [
            "event=database_close status=released",
            "event=failed exit=task_panicked detail=panic source=thread health=unknown",
        ]
    );
}
