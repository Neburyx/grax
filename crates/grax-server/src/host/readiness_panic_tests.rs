//! A panic on a readiness thread fails the run on both shutdown routes, and writes one line without
//! its message. Each run is made in a bounded child, as the line goes to the process's standard
//! error.

use std::sync::mpsc;
use std::time::{Duration, Instant};

use grax_storage::Database as Storage;

use super::open_tests::{in_module_child, input, Captured, Fixture};
use super::{run_host, ExitClass, HostRun};
use crate::lifecycle::DurableOp;
use crate::panic_hook::reported_panics;
use crate::readiness::plant_poll_hook;
use crate::{ExecutionService, ReleaseStatus, ShutdownStatus, ShutdownStep};

const SECRET: &str = "SECRET_READINESS_PAYLOAD";
/// What a run ends with once a readiness thread has panicked.
pub(super) const AFTER_PANIC: ExitClass = ExitClass::TaskPanicked;

/// A run whose first poll panics. `arm` acts on the service before it is shut down.
fn panicked_run(label: &str, arm: fn(&ExecutionService)) -> (HostRun, Vec<String>) {
    let fixture = Fixture::new(label);
    let (polling, polled) = mpsc::channel();
    plant_poll_hook(
        move || {
            let _ = polling.send(());
            panic!("{SECRET}");
        },
        Duration::from_secs(10),
    );
    let error = Captured::default();
    let mut input = input(&fixture.root, &["--set", "logging.filter=warn"], &error);
    input.probes.serving = Some(Box::new(move |service| {
        Box::pin(async move {
            // A stop asked for before the first poll would leave nothing to panic.
            polled
                .recv_timeout(Duration::from_secs(20))
                .expect("a poll began");
            // The hook counts the panic a moment after the poll is seen to begin.
            let bound = Instant::now() + Duration::from_secs(20);
            while reported_panics() == 0 {
                assert!(Instant::now() < bound, "the poll did not panic");
                std::thread::sleep(Duration::from_millis(5));
            }
            arm(&service);
        })
    }));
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

/// What the child wrote: one panic line of the readiness threads, for the one that makes the polls,
/// and no message.
fn assert_one_line(shown: &str) {
    assert!(!shown.contains(SECRET), "{shown}");
    let line =
        "event=thread_panicked thread=grax-readiness-probe location=readiness_panic_tests.rs:";
    assert_eq!(shown.matches(line).count(), 1, "{shown}");
    assert_eq!(shown.matches("thread=grax-readiness").count(), 1, "{shown}");
}

#[test]
fn a_readiness_panic_fails_an_ordinary_shutdown() {
    if let Some(shown) = in_module_child(
        "readiness_panic_tests",
        "a_readiness_panic_fails_an_ordinary_shutdown",
        ordinary,
    ) {
        assert_one_line(&shown);
    }
}

fn ordinary() {
    let (run, lines) = panicked_run("readiness-panic", |_| {});
    assert_eq!(run.exit_class(), AFTER_PANIC, "{lines:?}");
    assert!(run.late_close().is_none());
    let report = run.shutdown_report().expect("the service was stopped");
    assert_eq!(report.status(), ShutdownStatus::Failed);
    assert_eq!(report.failed_step(), Some(ShutdownStep::ReleaseBackend));
}

#[test]
fn a_readiness_panic_is_found_by_the_late_close() {
    if let Some(shown) = in_module_child(
        "readiness_panic_tests",
        "a_readiness_panic_is_found_by_the_late_close",
        late,
    ) {
        assert_one_line(&shown);
    }
}

fn late() {
    let (run, lines) = panicked_run("readiness-panic-late", |service| {
        // More than the shutdown's own tries, so the close is left to the late one.
        let lifecycle = service.shutdown_coordinator().lifecycle();
        for _ in 0..9 {
            lifecycle.arm_durable_fault(DurableOp::Seal, None, true);
        }
    });
    assert_eq!(run.exit_class(), AFTER_PANIC, "{lines:?}");
    let late = run.late_close().expect("the late close ran");
    assert!(late.readiness_panicked());
}
