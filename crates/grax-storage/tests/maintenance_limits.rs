//! Where a run whose limit runs out part-way stops. The limit is run out by the fault plan right
//! after a chosen step passed its check, so no clock decides: that step finishes, and the next check
//! stops the run.

mod maintenance_support;

use std::time::Duration;

use grax_storage::{
    FaultPlan, FaultStatusKind, FigureAnswer, FigureProperty, FilesChangedUnknown, MaintenanceEnd,
    MaintenanceOutcome, MaintenancePoint, MaintenanceStage, MaintenanceStep,
    MeasurementAvailability, StoppedAt, StorageError,
};
use maintenance_support::{
    assert_live_handle_recovered, assert_reopened_whole, create, limited, names, storage_error,
    zero, Store,
};

/// Far longer than any test takes: only the plan runs the limit out.
fn generous() -> grax_storage::MaintenanceLimits {
    limited(Duration::from_secs(3600))
}

fn stopped(
    pass: u32,
    family: &'static str,
    stage: MaintenanceStage,
    changed: bool,
) -> MaintenanceEnd {
    MaintenanceEnd::Stopped {
        at: StoppedAt {
            pass,
            family,
            stage,
        },
        files_changed: Ok(changed),
    }
}

/// The families that have a table file, in name order.
fn families(db: &grax_storage::Database) -> Vec<String> {
    let mut found: Vec<_> = names(db).into_iter().map(|(family, _)| family).collect();
    found.dedup();
    found
}

fn settled(tag: &str, plan: &FaultPlan) -> Store {
    let store = create(tag, plan);
    store.owned.handle().maintain_with(zero()).unwrap();
    store.owned.handle().maintain_with(zero()).unwrap();
    // At most five looks: the proofs that use this fixture count files, so a listing that still
    // moves after them is a fixture failure, not a result.
    // A compaction the engine starts on its own after the runs must be over before a proof counts
    // the files.
    // The listing is settled when two looks, each after the engine reports no background work,
    // agree.
    let db = store.owned.handle();
    let mut last = names(db);
    let mut settled = false;
    for _ in 0..5 {
        db.settle_background_work_for_test().unwrap();
        let now = names(db);
        if now == last {
            settled = true;
            break;
        }
        last = now;
    }
    assert!(
        settled,
        "the table files were still changing after five settles"
    );
    store
}

#[test]
fn a_limit_that_runs_out_after_a_step_stops_before_the_next_step() {
    use MaintenanceStage::{Compaction, Flush};
    use MaintenanceStep as Step;
    // The third flush is the edge family's; the third compaction's next step is the label
    // family's flush. Only the node and meta families hold data, so files changed before either.
    // The files are listed before and after, independently of the report. A compaction step's
    // preliminary flush is atomic across the families holding rows, so which step wrote a file is
    // not shown by the file; with only meta and nodes holding data the written set is the same.
    for (step, skip, expected, written) in [
        (
            Step::Flush,
            2,
            stopped(1, "edges", Compaction, true),
            vec!["meta", "nodes"],
        ),
        (
            Step::Compaction,
            2,
            stopped(1, "label_fwd", Flush, true),
            vec!["meta", "nodes"],
        ),
        (
            Step::Flush,
            0,
            stopped(1, "meta", Compaction, true),
            vec!["meta"],
        ),
    ] {
        let plan = FaultPlan::new();
        let store = create("limits-after-step", &plan);
        let db = store.owned.handle();
        let rows = db.store_rows_for_test().unwrap();
        assert!(names(db).is_empty());
        let figure_reads = db.maintenance_figure_reads_for_test();
        plan.arm_run_expiry_after_admission(step, skip);

        let report = db.maintain_with(generous()).unwrap();

        assert_eq!(report.end, expected, "{step:?} {skip}");
        assert_eq!(families(db), written, "{step:?} {skip}");
        // A stopped run still reads its figures, once.
        assert_eq!(db.maintenance_figure_reads_for_test(), figure_reads + 1);
        assert_live_handle_recovered(db, &rows);
        assert!(db.write_refusal().is_none());
        // The stop was one-shot and left the store whole: the next run does the rest.
        let next = db.maintain_with(generous()).unwrap();
        assert!(matches!(next.end, MaintenanceEnd::Completed(_)), "{next:?}");
        assert_reopened_whole(store, &rows);
    }
}

#[test]
fn a_stop_before_any_file_changed_says_so() {
    let plan = FaultPlan::new();
    let store = settled("limits-nothing-changed", &plan);
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    // Reading the rows took and released a snapshot, which can make the engine rewrite a bottom
    // level file on its own; that rewrite must be over before the files are counted.
    db.settle_background_work_for_test().unwrap();
    let files = names(db);
    let figure_reads = db.maintenance_figure_reads_for_test();
    // Nothing is pending, so the first flush writes no file.
    plan.arm_run_expiry_after_admission(MaintenanceStep::Flush, 0);

    let report = db.maintain_with(generous()).unwrap();

    assert_eq!(db.maintenance_figure_reads_for_test(), figure_reads + 1);

    assert_eq!(
        report.end,
        stopped(1, "meta", MaintenanceStage::Compaction, false)
    );
    assert_eq!(names(db), files);
    assert_reopened_whole(store, &rows);
}

#[test]
fn a_limit_that_runs_out_in_the_last_step_of_a_pass_stops_the_next_pass_at_its_start() {
    let plan = FaultPlan::new();
    let store = create("limits-between-passes", &plan);
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    // The 24th compaction is the last step of the first pass, which changed the files, so a second
    // pass is due and its first check stops it.
    assert!(names(db).is_empty());
    let figure_reads = db.maintenance_figure_reads_for_test();
    plan.arm_run_expiry_after_admission(MaintenanceStep::Compaction, 23);

    let report = db.maintain_with(generous()).unwrap();

    assert_eq!(
        report.end,
        stopped(2, "meta", MaintenanceStage::Flush, true)
    );
    assert_eq!(families(db), ["meta", "nodes"]);
    assert_eq!(db.maintenance_figure_reads_for_test(), figure_reads + 1);
    assert_reopened_whole(store, &rows);
}

#[test]
fn a_limit_that_runs_out_in_the_final_step_of_a_run_that_is_over_is_completed() {
    let plan = FaultPlan::new();
    let store = settled("limits-final-step", &plan);
    let db = store.owned.handle();
    plan.arm_run_expiry_after_admission(MaintenanceStep::Compaction, 23);

    let report = db.maintain_with(generous()).unwrap();

    // The pass found nothing to change, so no step was left unstarted.
    assert_eq!(
        report.end,
        MaintenanceEnd::Completed(MaintenanceOutcome::AlreadyAtFixedPoint)
    );
    store.owned.close().unwrap();
}

#[test]
fn a_compaction_whose_limit_runs_out_after_its_check_still_retrieves_its_status() {
    let plan = FaultPlan::new();
    let store = create("limits-status", &plan);
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    let retrievals = plan.maintenance_status_retrievals();
    let figure_reads = db.maintenance_figure_reads_for_test();
    assert!(names(db).is_empty());
    plan.arm_run_expiry_after_admission(MaintenanceStep::Compaction, 0);

    let report = db.maintain_with(generous()).unwrap();

    // The meta compaction's preliminary flush is atomic across the families holding rows, so it
    // also wrote the nodes' file. That says nothing about the nodes' flush step: its not having
    // started is shown by the stop position below.
    assert_eq!(families(db), ["meta", "nodes"]);
    assert_eq!(db.maintenance_figure_reads_for_test(), figure_reads + 1);

    // The limit ran out between the compaction's check and its status. The step finished and
    // retrieved the status; the stop came at the next check, the nodes' flush.
    assert_eq!(
        report.end,
        stopped(1, "nodes", MaintenanceStage::Flush, true)
    );
    assert_eq!(plan.maintenance_status_retrievals(), retrievals + 1);
    assert_reopened_whole(store, &rows);
}

#[test]
fn a_failure_at_the_status_of_a_step_whose_limit_ran_out_is_the_error_not_a_stop() {
    let plan = FaultPlan::new();
    let store = create("limits-failure-beats-stop", &plan);
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    let retrievals = plan.maintenance_status_retrievals();
    plan.arm_run_expiry_after_admission(MaintenanceStep::Compaction, 0);
    plan.arm_maintenance_step_failure(
        MaintenanceStep::Compaction,
        0,
        FaultStatusKind::Io,
        "IO error: status",
    );

    let figure_reads = db.maintenance_figure_reads_for_test();
    let error = storage_error(db.maintain_with(generous()));
    assert_eq!(db.maintenance_figure_reads_for_test(), figure_reads);

    assert!(
        matches!(&error, StorageError::BackgroundFailure("compaction")),
        "{error:?}"
    );
    // The status was reached and consulted: a check between the compaction call and its status
    // would have stopped the run first and left the count where it was.
    assert_eq!(plan.maintenance_status_retrievals(), retrievals + 1);
    assert_live_handle_recovered(db, &rows);
    assert_reopened_whole(store, &rows);
}

#[test]
fn the_limit_is_counted_from_the_end_of_admission_not_from_the_call() {
    let plan = FaultPlan::new();
    let store = create("limits-from-admission", &plan);
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    let limit = Duration::from_secs(2);
    assert!(names(db).is_empty());
    let figure_reads = db.maintenance_figure_reads_for_test();
    // The first flush is the last step the limit lets through.
    plan.arm_run_expiry_after_admission(MaintenanceStep::Flush, 0);

    let report = std::thread::scope(|scope| {
        // Admission is held, with the lane taken and reads closed, for longer than the whole
        // limit. The hold is made inside the scope and before the worker, so it is released as
        // the scope unwinds even if an assertion below fails first.
        let hold = plan.arm_maintenance_pause(MaintenancePoint::ReadsClosed);
        let run = scope.spawn(|| db.maintain_with(limited(limit)).unwrap());
        assert!(hold.wait_until_paused(Duration::from_secs(10)));
        std::thread::sleep(limit + Duration::from_millis(500));
        hold.release();
        run.join().unwrap()
    });

    // A limit counted from the call would have run out before the first flush; counted from the end
    // of admission it has not, so the flush ran and the stop came before the compaction.
    assert_eq!(
        report.end,
        stopped(1, "meta", MaintenanceStage::Compaction, true)
    );
    assert!(report.waited > limit, "{:?}", report.waited);
    assert_eq!(families(db), ["meta"]);
    assert_eq!(db.maintenance_figure_reads_for_test(), figure_reads + 1);
    assert_reopened_whole(store, &rows);
}

#[test]
fn a_run_whose_limit_ran_out_stops_even_when_the_files_cannot_be_listed_at_its_start() {
    let plan = FaultPlan::new();
    let store = create("limits-listing-expired-start", &plan);
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    // The baseline listing is the first one, and it fails before any step.
    plan.arm_table_listing_failure(0);

    let report = db.maintain_with(limited(Duration::ZERO)).unwrap();

    assert_eq!(
        report.end,
        MaintenanceEnd::Stopped {
            at: StoppedAt {
                pass: 1,
                family: "meta",
                stage: MaintenanceStage::Flush,
            },
            files_changed: Err(FilesChangedUnknown),
        }
    );
    assert!(names(db).is_empty());
    assert_reopened_whole(store, &rows);
}

#[test]
fn a_stop_after_work_says_the_change_is_unknown_when_the_files_cannot_be_listed_after_it() {
    let plan = FaultPlan::new();
    let store = create("limits-listing-after-stop", &plan);
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    assert!(names(db).is_empty());
    // The listings are the baseline (0), the start of the first pass (1) and the one after the
    // stop (2). The first flush writes the meta file, then the limit runs out.
    plan.arm_run_expiry_after_admission(MaintenanceStep::Flush, 0);
    plan.arm_table_listing_failure(2);

    let report = db.maintain_with(generous()).unwrap();

    assert_eq!(
        report.end,
        MaintenanceEnd::Stopped {
            at: StoppedAt {
                pass: 1,
                family: "meta",
                stage: MaintenanceStage::Compaction,
            },
            files_changed: Err(FilesChangedUnknown),
        }
    );
    // The work happened, and the report could not say so.
    assert_eq!(families(db), ["meta"]);
    assert_reopened_whole(store, &rows);
}

#[test]
fn a_run_with_time_left_fails_when_the_files_cannot_be_listed_before_it_starts() {
    let plan = FaultPlan::new();
    let store = create("limits-listing-failed", &plan);
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    plan.arm_table_listing_failure(0);

    let error = storage_error(db.maintain_with(generous()));

    assert!(
        matches!(&error, StorageError::Io(text) if text.contains("listing")),
        "{error:?}"
    );
    // Before any step: nothing was written.
    assert!(names(db).is_empty());
    assert_live_handle_recovered(db, &rows);
    assert!(db.write_refusal().is_none());
    assert_reopened_whole(store, &rows);
}

#[test]
fn a_positive_limit_runs_out_by_itself_while_the_run_is_held_before_its_first_step() {
    let plan = FaultPlan::new();
    let store = create("limits-natural-expiry", &plan);
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    let limit = Duration::from_secs(1);
    let figure_reads = db.maintenance_figure_reads_for_test();

    let report = std::thread::scope(|scope| {
        // Armed inside the scope and before the worker, so it releases on unwind.
        let hold = plan.arm_maintenance_pause(MaintenancePoint::InRun);
        let run = scope.spawn(|| db.maintain_with(limited(limit)).unwrap());
        assert!(hold.wait_until_paused(Duration::from_secs(10)));
        // The run is admitted and its limit is counting. Wait twice the limit, then let it go: no
        // fault arms the expiry, only the clock does.
        std::thread::sleep(limit * 2);
        hold.release();
        run.join().unwrap()
    });

    assert_eq!(
        report.end,
        stopped(1, "meta", MaintenanceStage::Flush, false)
    );
    assert!(report.duration >= limit, "{:?}", report.duration);
    assert!(names(db).is_empty());
    assert_eq!(db.maintenance_figure_reads_for_test(), figure_reads + 1);
    assert_reopened_whole(store, &rows);
}

#[test]
fn a_stopped_run_keeps_an_unavailable_a_failed_and_a_known_figure() {
    let plan = FaultPlan::new();
    let store = create("limits-stopped-figures", &plan);
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    plan.arm_figure_answer(FigureProperty::LiveData, 23, FigureAnswer::Failed);
    plan.arm_figure_answer(FigureProperty::PendingCompaction, 0, FigureAnswer::Missing);
    plan.arm_headroom_answer(FigureAnswer::Bytes(4_242));

    let report = db.maintain_with(limited(Duration::ZERO)).unwrap();

    assert_eq!(
        report.end,
        stopped(1, "meta", MaintenanceStage::Flush, false)
    );
    assert!(
        matches!(&report.reclaimable_estimate, Err(StorageError::Io(text)) if text.contains("injected")),
        "{:?}",
        report.reclaimable_estimate
    );
    assert!(
        matches!(
            report.pending_compaction,
            Ok(MeasurementAvailability::Unavailable)
        ),
        "{:?}",
        report.pending_compaction
    );
    assert!(
        matches!(
            report.disk_headroom,
            Ok(MeasurementAvailability::Available(4_242))
        ),
        "{:?}",
        report.disk_headroom
    );
    assert_reopened_whole(store, &rows);
}

#[test]
fn no_free_disk_space_does_not_stop_a_run_that_has_work_to_do() {
    let plan = FaultPlan::new();
    let store = create("limits-zero-headroom", &plan);
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    assert!(names(db).is_empty());
    plan.arm_headroom_answer(FigureAnswer::Bytes(0));

    let report = db.maintain_with(zero()).unwrap();

    // The headroom is reported and informs nothing: the run still did its work.
    assert!(matches!(
        report.disk_headroom,
        Ok(MeasurementAvailability::Available(0))
    ));
    assert_eq!(
        report.end,
        MaintenanceEnd::Completed(MaintenanceOutcome::WorkPerformed)
    );
    assert_eq!(families(db), ["meta", "nodes"]);
    assert_reopened_whole(store, &rows);
}
