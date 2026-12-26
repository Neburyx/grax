//! Each place a run can be made to fail, and the class it then ends with: an open and a create, each
//! of the nine shutdown steps, and ways a served database does not close. A log that cannot be
//! started is witnessed elsewhere.

use std::sync::{Arc, Mutex};

use grax_storage::{
    path_is_claimed_for_test, CloseFaultPoint, CloseStep, CreateStep, Database as Storage,
    FaultPlan, OpenRecordStep,
};

use super::open_tests::{in_module_child, in_module_children, input, Captured, Cases, Fixture};
use super::{run_host, ExitClass, HostInput, HostRun};
use crate::hosted::{CloseDetail, ReleaseStatus};
use crate::lifecycle::{FailureCause, ShutdownStep, StepOutcome};

/// One run over `fixture`, with `arm` given its input, and what it wrote.
fn run(fixture: &Fixture, arm: impl FnOnce(&mut HostInput)) -> (HostRun, Vec<String>) {
    let error = Captured::default();
    let mut input = input(&fixture.root, &[], &error);
    arm(&mut input);
    let run = run_host(input);
    let lines = error.lines();
    assert!(!lines.concat().contains("injected"), "{lines:?}");
    (run, lines)
}

/// The one failure line, without the health that ends it.
fn assert_failed(lines: &[String], expected: &str) {
    let failed: Vec<_> = lines
        .iter()
        .filter(|line| line.starts_with("event=failed "))
        .collect();
    assert_eq!(failed.len(), 1, "{lines:?}");
    assert!(failed[0].starts_with(expected), "{lines:?}");
}

/// Nothing is held, and nothing was served.
fn assert_refused(run: &HostRun, lines: &[String], fixture: &Fixture) {
    assert_eq!(run.exit_class(), ExitClass::StorageRefused, "{lines:?}");
    assert_failed(lines, "event=failed exit=storage_refused detail=");
    assert_eq!(run.close_status(), None, "{lines:?}");
    let listening = lines.iter().any(|line| line.contains("event=listening"));
    assert!(!listening, "{lines:?}");
    assert!(!path_is_claimed_for_test(&fixture.database()).unwrap());
}

fn refused_opens() {
    for step in [
        CreateStep::BeforeReservation,
        CreateStep::AfterReservation,
        CreateStep::AfterEngineCreate,
        CreateStep::AfterInitCommit,
    ] {
        let fixture = Fixture::new("create-fails");
        let plan = FaultPlan::new();
        plan.arm_create_step_failure(step);
        let (run, lines) = run(&fixture, |input| input.probes.fault_plan = Some(plan));
        assert_refused(&run, &lines, &fixture);
    }
    for step in [
        OpenRecordStep::BeforeWrite,
        OpenRecordStep::BeforeFlush,
        OpenRecordStep::AfterFlush,
    ] {
        let fixture = Fixture::new("open-fails");
        drop(Storage::create(fixture.database()).unwrap());
        let plan = FaultPlan::new();
        plan.arm_open_record_failure(step);
        let (run, lines) = run(&fixture, |input| input.probes.fault_plan = Some(plan));
        assert_refused(&run, &lines, &fixture);
        // What the failed open left is still a database.
        drop(Storage::open(fixture.database()).expect("it opens"));
    }
}

#[test]
fn a_create_or_an_open_that_fails_is_refused_by_storage() {
    in_module_child(
        "failure_matrix_tests",
        "a_create_or_an_open_that_fails_is_refused_by_storage",
        refused_opens,
    );
}

fn failing_step(cases: &mut Cases) {
    for failing in ShutdownStep::ALL {
        if !cases.take() {
            continue;
        }
        let fixture = Fixture::new("failing-step");
        let (run, lines) = run(&fixture, |input| {
            input.probes.serving = Some(Box::new(move |service| {
                Box::pin(async move { service.shutdown_coordinator().fail_step_for_test(failing) })
            }));
        });
        assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed, "{lines:?}");
        assert_failed(
            &lines,
            &format!("event=failed exit=shutdown_step_failed detail=shutdown step={failing:?} "),
        );
        let report = run.shutdown_report().expect("the service was stopped");
        assert_eq!(report.failed_step(), Some(failing), "{lines:?}");
        // Three steps have a cause of their own.
        let cause = match failing {
            ShutdownStep::StopScheduler => FailureCause::SchedulerWorkerPanicked,
            ShutdownStep::JoinWriter => FailureCause::WriterThreadPanicked,
            ShutdownStep::JoinLog => FailureCause::LogFailed,
            _ => FailureCause::ActionFailed,
        };
        // The others are still run, and the one that failed had done its work.
        for &(step, outcome) in report.step_outcomes() {
            let expected = if step == failing {
                StepOutcome::Failed(cause)
            } else {
                StepOutcome::Completed
            };
            assert_eq!(outcome, expected, "{failing:?}: {step:?}: {lines:?}");
        }
        assert_eq!(
            run.close_status(),
            Some(ReleaseStatus::Released { overran: false }),
            "{lines:?}"
        );
        drop(Storage::open(fixture.database()).expect("the database is free"));
    }
}

#[test]
fn each_shutdown_step_that_fails_ends_the_run_as_a_failed_step() {
    in_module_children(
        "failure_matrix_tests",
        "each_shutdown_step_that_fails_ends_the_run_as_a_failed_step",
        ShutdownStep::ALL.len(),
        failing_step,
    );
}

#[derive(Clone, Copy, Debug)]
enum Close {
    SyncFails,
    Expires,
    Panics,
    Shared,
}

const CLOSES: [Close; 4] = [
    Close::SyncFails,
    Close::Expires,
    Close::Panics,
    Close::Shared,
];

fn served_close(cases: &mut Cases) {
    for close in CLOSES {
        if !cases.take() {
            continue;
        }
        let fixture = Fixture::new("served-close");
        let plan = FaultPlan::new();
        match close {
            Close::SyncFails => plan.arm_close_sync_failure(),
            Close::Expires => plan.arm_close_expiry_before(CloseStep::SyncLog),
            Close::Panics => plan.arm_close_panic(CloseFaultPoint::SyncLog),
            Close::Shared => {}
        }
        // A clone of the storage that outlives the service.
        let held = Arc::new(Mutex::new(None::<Storage>));
        let taken = held.clone();
        let (run, lines) = run(&fixture, |input| {
            input.probes.fault_plan = Some(plan);
            if matches!(close, Close::Shared) {
                input.probes.before_construction = Some(Box::new(move |storage: &Storage| {
                    *taken.lock().unwrap() = Some(storage.clone());
                }));
            }
        });
        assert_eq!(run.exit_class(), ExitClass::ShutdownStepFailed, "{lines:?}");
        let detail = run.close_detail().expect("no detail");
        let (status, name) = match (close, detail) {
            (Close::SyncFails, CloseDetail::StorageFailed { .. }) => {
                (ReleaseStatus::NotCompleted, "StorageFailed")
            }
            (Close::Expires, CloseDetail::LimitSpent { .. }) => {
                (ReleaseStatus::NotCompleted, "LimitSpent")
            }
            (Close::Panics, CloseDetail::Panicked) => (ReleaseStatus::NotCompleted, "Panicked"),
            (Close::Shared, CloseDetail::StorageRefused { .. }) => {
                (ReleaseStatus::Refused, "StorageRefused")
            }
            (close, detail) => panic!("{close:?} gave {detail:?}"),
        };
        assert_eq!(run.close_status(), Some(status), "{lines:?}");
        assert_failed(
            &lines,
            &format!("event=failed exit=shutdown_step_failed detail=database_close close={name} "),
        );
        let report = run.shutdown_report().expect("the service was stopped");
        assert_eq!(report.failed_step(), Some(ShutdownStep::ReleaseBackend));
        drop(held);
        drop(run);
    }
}

#[test]
fn a_served_database_that_does_not_close_fails_a_shutdown_step() {
    in_module_children(
        "failure_matrix_tests",
        "a_served_database_that_does_not_close_fails_a_shutdown_step",
        CLOSES.len(),
        served_close,
    );
}
