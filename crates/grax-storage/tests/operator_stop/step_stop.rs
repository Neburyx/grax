//! A token cancelled once a run has begun stops it between two engine steps, and the stopped run
//! releases what it holds.

use super::*;
use grax_storage::{FaultStatusKind, MaintenanceOutcome, MaintenanceStep, StoppedAt};

type Store = OwnedTemporaryDatabase<Database>;
type Run = Result<MaintenanceReport, MaintenanceError>;

/// Starts a run with a token, cancels it while the run stands at `point` and lets it go on.
/// `standing` looks at the database meanwhile.
fn cancel_at(
    db: &Database,
    plan: &FaultPlan,
    point: MaintenancePoint,
    standing: impl FnOnce(),
) -> Run {
    std::thread::scope(|scope| {
        let hold = plan.arm_maintenance_pause(point);
        let token = CancellationToken::new();
        let stop = token.clone();
        let run = scope.spawn(move || db.maintain_with_cancel(within(LONG), &stop));
        assert!(hold.wait_until_paused(WITHIN));
        token.cancel();
        standing();
        hold.release();
        run.join().unwrap()
    })
}

fn stopped(run: Run) -> (StoppedAt, bool) {
    let report = run.unwrap();
    let MaintenanceEnd::Stopped { at, files_changed } = report.end else {
        panic!("expected a stopped run, got {report:?}");
    };
    (at, files_changed.unwrap())
}

fn close(owned: Store, scheduler: IndexScheduler) {
    detach_scheduler(scheduler);
    owned.close().unwrap();
}

/// Stops the scheduler and drops its handle, which holds the database.
fn stop_without_a_pass(scheduler: IndexScheduler) {
    scheduler.begin_shutdown();
    scheduler.join().unwrap();
}

#[test]
fn a_token_cancelled_between_two_steps_stops_the_run_at_the_next_one() {
    watched(|| {
        let (mut owned, plan) = create("stop-between-steps");
        let db: &Database = owned.handle_mut();
        let scheduler = attach_scheduler(db);
        let run = cancel_at(db, &plan, MaintenancePoint::BetweenSteps, || {});
        let (at, files_changed) = stopped(run);
        assert_eq!((at.pass, at.stage), (1, MaintenanceStage::Compaction));
        assert!(files_changed, "the flush wrote nothing");
        assert_eq!(plan.maintenance_status_retrievals(), 0, "a later step ran");
        assert!(!db.scheduler_paused());
        assert_released(db);
        assert_runs_again(db);
        close(owned, scheduler);
    });
}

#[test]
fn a_stop_names_the_step_a_run_limit_spent_at_that_moment_would() {
    watched(|| {
        let by_token = {
            let (mut owned, plan) = create("stop-by-token");
            let db: &Database = owned.handle_mut();
            let scheduler = attach_scheduler(db);
            let run = cancel_at(db, &plan, MaintenancePoint::BetweenSteps, || {});
            let stop = stopped(run);
            assert!(!db.scheduler_paused());
            close(owned, scheduler);
            stop
        };
        let by_limit = {
            let (mut owned, plan) = create("stop-by-limit");
            let db: &Database = owned.handle_mut();
            plan.arm_run_expiry_after_admission(MaintenanceStep::Flush, 0);
            let limits = MaintenanceLimits {
                run_limit: Some(LONG),
                ..within(LONG)
            };
            let stop = stopped(db.maintain_with(limits));
            owned.close().unwrap();
            stop
        };
        assert_eq!(by_token, by_limit);
    });
}

#[test]
fn a_cancelled_run_keeps_its_stop_when_the_table_files_cannot_be_listed() {
    watched(|| {
        let (mut owned, plan) = create("stop-unlisted");
        let db: &Database = owned.handle_mut();
        let scheduler = attach_scheduler(db);
        plan.arm_table_listing_failure(0);
        let report = cancel_at(db, &plan, MaintenancePoint::InRun, || {}).unwrap();
        assert!(
            matches!(
                report.end,
                MaintenanceEnd::Stopped {
                    files_changed: Err(_),
                    ..
                }
            ),
            "{report:?}"
        );
        assert!(!db.scheduler_paused());
        close(owned, scheduler);
    });
}

#[test]
fn a_sealed_run_stopped_between_steps_keeps_reads_closed() {
    watched(|| {
        let (mut owned, plan) = create("stop-between-sealed");
        let db: &Database = owned.handle_mut();
        let scheduler = attach_scheduler(db);
        let run = cancel_at(db, &plan, MaintenancePoint::BetweenSteps, || {
            db.seal_for_shutdown();
        });
        let (_, files_changed) = stopped(run);
        assert!(files_changed, "the flush wrote nothing");
        assert!(!db.scheduler_paused());
        let refused = db.snapshot_read().map(drop);
        assert!(
            matches!(refused, Err(StorageError::Busy { .. })),
            "{refused:?}"
        );
        // The write lane is free.
        db.begin_write().unwrap().rollback();
        assert_cancelled(db.maintain_with(within(LONG)));
        // A sealed database turns a woken worker away, so it is stopped without a last pass.
        stop_without_a_pass(scheduler);
        owned.close().unwrap();
    });
}

#[test]
fn a_token_cancelled_in_the_last_step_of_the_run_changes_nothing() {
    watched(|| {
        let (mut owned, plan) = create("stop-after-last");
        let db: &Database = owned.handle_mut();
        let scheduler = attach_scheduler(db);
        let fixed = MaintenanceEnd::Completed(MaintenanceOutcome::AlreadyAtFixedPoint);
        let run = || db.maintain_with(within(LONG)).unwrap().end;
        // Settled within three runs of the first.
        assert!((0..4).any(|_| run() == fixed), "the store never settled");
        let before = plan.maintenance_status_retrievals();
        assert_eq!(run(), fixed);
        // The compaction steps of one pass.
        let steps = plan.maintenance_status_retrievals() - before;

        plan.arm_run_expiry_after_admission(MaintenanceStep::Compaction, steps - 1);
        let token = CancellationToken::new();
        let report = db.maintain_with_cancel(within(LONG), &token).unwrap();
        assert!(token.is_cancelled(), "the last step was not reached");
        assert_eq!(report.end, fixed);
        assert!(!db.scheduler_paused());
        assert_released(db);
        close(owned, scheduler);
    });
}

#[test]
fn a_step_that_fails_wins_over_a_cancellation() {
    watched(|| {
        let (mut owned, plan) = create("stop-failed-step");
        let db: &Database = owned.handle_mut();
        let scheduler = attach_scheduler(db);
        plan.arm_run_expiry_after_admission(MaintenanceStep::Compaction, 0);
        plan.arm_maintenance_step_failure(
            MaintenanceStep::Compaction,
            0,
            FaultStatusKind::Io,
            "IO error: planted",
        );
        let token = CancellationToken::new();
        let failed = db.maintain_with_cancel(within(LONG), &token);
        assert!(
            matches!(
                failed,
                Err(MaintenanceError::Storage(StorageError::BackgroundFailure(
                    "compaction"
                )))
            ),
            "{failed:?}"
        );
        assert!(token.is_cancelled());
        assert!(db.write_refusal().is_some());
        assert!(!db.scheduler_paused());
        // Its later ticks are refused their writes, so it is stopped without a last pass.
        stop_without_a_pass(scheduler);
        owned.close().unwrap();
    });
}
