//! A run limit that has run out before the run begins stops it before its first step, says so,
//! and never claims a fixed point. A run with no limit, or one that does not run out, ends as it
//! always did.

mod maintenance_support;

use std::time::Duration;

use grax_storage::{
    CancellationBoundary, FaultPlan, MaintenanceEnd, MaintenanceLimits, MaintenanceOutcome,
    MaintenanceStage, StoppedAt,
};
use maintenance_support::{
    assert_live_handle_recovered, assert_reopened_whole, create, limited, names, zero,
};

const COMPLETED: fn(MaintenanceOutcome) -> MaintenanceEnd = MaintenanceEnd::Completed;

#[test]
fn a_run_with_no_limit_or_one_that_does_not_run_out_ends_as_a_whole_run() {
    for run_limit in [None, Some(Duration::from_secs(3600)), Some(Duration::MAX)] {
        let store = create("limits-contract-whole", &FaultPlan::new());
        let db = store.owned.handle();
        let limits = MaintenanceLimits {
            run_limit,
            ..zero()
        };

        let first = db.maintain_with(limits).unwrap();
        assert_eq!(first.end, COMPLETED(MaintenanceOutcome::WorkPerformed));
        assert_eq!(first.cancellation, CancellationBoundary::BeforeEachStep);
        let second = db.maintain_with(limits).unwrap();
        assert_eq!(
            second.end,
            COMPLETED(MaintenanceOutcome::AlreadyAtFixedPoint)
        );
        store.owned.close().unwrap();
    }
}

#[test]
fn a_limit_that_ran_out_at_admission_stops_before_the_first_flush_and_changes_nothing() {
    let store = create("limits-contract-expired", &FaultPlan::new());
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    assert!(names(db).is_empty());
    let figure_reads = db.maintenance_figure_reads_for_test();

    let report = db.maintain_with(limited(Duration::ZERO)).unwrap();

    assert_eq!(db.maintenance_figure_reads_for_test(), figure_reads + 1);

    // The first check is before the first family's flush, so no step ran.
    assert_eq!(
        report.end,
        MaintenanceEnd::Stopped {
            at: StoppedAt {
                pass: 1,
                family: "meta",
                stage: MaintenanceStage::Flush,
            },
            files_changed: Ok(false),
        }
    );
    assert_eq!(report.cancellation, CancellationBoundary::BeforeEachStep);
    assert!(report.reclaimable_estimate.is_ok() && report.pending_compaction.is_ok());
    assert!(names(db).is_empty());
    assert_live_handle_recovered(db, &rows);
    assert!(db.write_refusal().is_none());

    // The same on a store with nothing to do: a stopped run is never a fixed point.
    db.maintain_with(zero()).unwrap();
    db.maintain_with(zero()).unwrap();
    db.settle_background_work_for_test().unwrap();
    let settled = names(db);
    let figure_reads = db.maintenance_figure_reads_for_test();
    let report = db.maintain_with(limited(Duration::ZERO)).unwrap();
    assert_eq!(db.maintenance_figure_reads_for_test(), figure_reads + 1);
    assert_eq!(
        report.end,
        MaintenanceEnd::Stopped {
            at: StoppedAt {
                pass: 1,
                family: "meta",
                stage: MaintenanceStage::Flush,
            },
            files_changed: Ok(false),
        }
    );
    assert_eq!(names(db), settled);
    assert_ne!(
        report.end,
        COMPLETED(MaintenanceOutcome::AlreadyAtFixedPoint)
    );
    assert_reopened_whole(store, &rows);
}

#[test]
fn a_stopped_run_leaves_the_next_one_to_do_the_work() {
    let store = create("limits-contract-next", &FaultPlan::new());
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    let figure_reads = db.maintenance_figure_reads_for_test();
    db.maintain_with(limited(Duration::ZERO)).unwrap();
    assert_eq!(db.maintenance_figure_reads_for_test(), figure_reads + 1);

    let next = db.maintain_with(zero()).unwrap();

    assert_eq!(next.end, COMPLETED(MaintenanceOutcome::WorkPerformed));
    assert_eq!(db.store_rows_for_test().unwrap(), rows);
    store.owned.close().unwrap();
}
