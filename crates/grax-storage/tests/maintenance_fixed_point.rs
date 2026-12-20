//! Maintenance reaches a fixed point and stays there. Reading a measurement, reading the commit
//! sequence or opening and dropping a read can each leave one more round of work behind, never
//! more: after the first run that did work, at most one further run does work, a fixed point is
//! reported within three runs, and it is reported on every run after that.

mod maintenance_support;

use grax_storage::{Database, FaultPlan, MaintenanceOutcome};
use maintenance_support::{assert_reopened_whole, create, ROWS};

use MaintenanceOutcome::{AlreadyAtFixedPoint, WorkPerformed};

/// Runs maintenance after `trigger` and checks the contract. Returns the outcomes of the runs
/// that followed the first.
fn contract_after(tag: &str, trigger: impl Fn(&Database)) -> Vec<MaintenanceOutcome> {
    let store = create(tag, &FaultPlan::new());
    let db = store.owned.handle();
    let rows = db.store_rows_for_test().unwrap();
    // Written rows are what the first run has to flush.
    assert_eq!(db.node_count().unwrap(), ROWS as u64);
    // The engine's own background work is over before the sequence starts; from here on nothing
    // is waited for, so work it starts between the calls counts against the bound.
    db.settle_background_work_for_test().unwrap();

    assert_eq!(db.maintain().unwrap(), WorkPerformed);
    trigger(db);
    let second = db.maintain().unwrap();
    let third = db.maintain().unwrap();
    let later = [db.maintain().unwrap(), db.maintain().unwrap()];

    // At most one more run does work, and the fixed point is reached within three runs.
    assert!(
        matches!(
            (second, third),
            (WorkPerformed, AlreadyAtFixedPoint) | (AlreadyAtFixedPoint, AlreadyAtFixedPoint)
        ),
        "{second:?} then {third:?}"
    );
    // It holds for good: every later run, with nothing in between, reports it.
    assert_eq!(later, [AlreadyAtFixedPoint, AlreadyAtFixedPoint]);
    assert_eq!(db.store_rows_for_test().unwrap(), rows);
    assert_reopened_whole(store, &rows);
    vec![second, third]
}

#[test]
fn a_fixed_point_holds_after_a_snapshot_is_opened_and_dropped() {
    contract_after("fixed-point-snapshot", |db| drop(db.begin_read().unwrap()));
}

#[test]
fn a_fixed_point_holds_after_the_commit_sequence_is_read() {
    contract_after("fixed-point-commit-seq", |db| {
        db.commit_seq().unwrap();
    });
}

#[test]
fn a_fixed_point_holds_after_a_measurement_is_read() {
    contract_after("fixed-point-measurement", |db| {
        db.lifecycle_measurements().unwrap();
    });
}

#[test]
fn a_store_with_no_trigger_is_at_a_fixed_point_on_the_second_run() {
    // The baseline the triggers are held against: with nothing in between, the run after the
    // first already finds nothing to do.
    let outcomes = contract_after("fixed-point-none", |_| {});
    assert_eq!(outcomes, [AlreadyAtFixedPoint, AlreadyAtFixedPoint]);
}
