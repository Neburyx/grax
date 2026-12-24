//! A step of a maintenance run that fails with an injected engine status reaches the caller as the
//! stable classified outcome with none of the engine's text, and leaves the store consistent,
//! reopenable and maintainable.

mod maintenance_support;

use grax_core::ErrorCode;
use grax_storage::{
    FaultPlan, FaultStatusKind, MaintenanceEnd, MaintenanceOutcome, MaintenanceStep, StorageError,
};
use maintenance_support::{
    assert_live_handle_recovered, assert_no_engine_text, assert_reopened_whole, create, files_of,
    names, storage_error, zero,
};

const SECRET: &str = "SECRET-engine-detail-4c1f";

struct Case {
    step: MaintenanceStep,
    kind: FaultStatusKind,
    message: String,
    expected: fn(&StorageError) -> bool,
}

fn case(
    step: MaintenanceStep,
    kind: FaultStatusKind,
    message: &str,
    expected: fn(&StorageError) -> bool,
) -> Case {
    Case {
        step,
        kind,
        message: format!("{message}{SECRET}"),
        expected,
    }
}

fn cases() -> Vec<Case> {
    use FaultStatusKind::{Busy, Corruption, Incomplete, Io};
    use MaintenanceStep::{Compaction, Flush};
    vec![
        case(Flush, Io, "IO error: While writing: ", |e| {
            matches!(e, StorageError::BackgroundFailure("flush"))
        }),
        case(Flush, Io, "IO error: No space left on device: ", |e| {
            matches!(e, StorageError::NoSpace)
        }),
        case(
            Flush,
            Corruption,
            "Corruption: ",
            |e| matches!(e, StorageError::Corrupt(text) if text == "engine-reported corruption at flush"),
        ),
        case(
            Flush,
            Incomplete,
            "Result incomplete: ",
            |e| matches!(e, StorageError::Io(text) if text == "storage flush failed"),
        ),
        case(
            Flush,
            Busy,
            "Resource busy: ",
            |e| matches!(e, StorageError::Io(text) if text == "storage flush failed"),
        ),
        case(Compaction, Io, "IO error: While writing: ", |e| {
            matches!(e, StorageError::BackgroundFailure("compaction"))
        }),
        case(Compaction, Io, "IO error: No space left on device: ", |e| {
            matches!(e, StorageError::NoSpace)
        }),
        case(
            Compaction,
            Corruption,
            "Corruption: ",
            |e| matches!(e, StorageError::Corrupt(text) if text == "engine-reported corruption at compaction"),
        ),
        case(
            Compaction,
            Incomplete,
            "Result incomplete: ",
            |e| matches!(e, StorageError::Io(text) if text == "storage compaction failed"),
        ),
        case(
            Compaction,
            Busy,
            "Resource busy: ",
            |e| matches!(e, StorageError::Io(text) if text == "storage compaction failed"),
        ),
    ]
}

/// The error is the classified outcome, carries no engine text and is an I/O or corruption code.
fn assert_classified(case: &Case, error: &StorageError) {
    assert!(
        (case.expected)(error),
        "{:?} {:?}: {error:?}",
        case.step,
        case.kind
    );
    assert_no_engine_text(error, SECRET);
    let code = match error {
        StorageError::Corrupt(_) => ErrorCode::Corruption,
        _ => ErrorCode::IoError,
    };
    assert_eq!(error.code(), code);
}

#[test]
fn each_injected_status_at_each_step_is_the_classified_outcome_and_leaves_the_store_whole() {
    for case in cases() {
        let plan = FaultPlan::new();
        let store = create("maintenance-failure", &plan);
        let db = store.owned.handle();
        let rows = db.store_rows_for_test().unwrap();
        let figure_reads = db.maintenance_figure_reads_for_test();
        plan.arm_maintenance_step_failure(case.step, 0, case.kind, &case.message);

        let error = storage_error(db.maintain_with(zero()));
        assert_classified(&case, &error);
        // A failed run returns no report, so no figure was read for it.
        assert_eq!(db.maintenance_figure_reads_for_test(), figure_reads);
        assert_live_handle_recovered(db, &rows);
        // A status about the store is remembered; a status about this call alone is not.
        let remembered = match db.write_refusal() {
            None => None,
            Some(StorageError::WriteRefused { cause }) => Some(cause.to_string()),
            Some(other) => panic!("not a refusal: {other:?}"),
        };
        let store_level = !matches!(error, StorageError::Io(_));
        assert_eq!(
            remembered,
            store_level.then(|| error.to_string()),
            "{:?} {:?}",
            case.step,
            case.kind
        );

        // The failure was one-shot: the next run is admitted (the claim was released) and ends.
        db.maintain_with(zero()).unwrap();
        assert_eq!(db.store_rows_for_test().unwrap(), rows);
        assert_reopened_whole(store, &rows);
    }
}

#[test]
fn a_step_that_fails_after_earlier_steps_did_work_still_leaves_the_store_whole() {
    use FaultStatusKind::Io;
    use MaintenanceStep::{Compaction, Flush};
    // Only the meta and node families hold data. The third step of its kind is the one for the
    // third family (which holds none), so the steps before it, for meta and nodes, ran: both have a
    // table file and the failing step added none. A compaction step's preliminary flush is atomic
    // across the families holding rows, so with only these two holding data the written set is the
    // same whichever of the two steps wrote it. A flush at skip 25 is the first flush of the
    // second pass. The store starts with no table file.
    for (step, skip, operation) in [
        (Compaction, 2, "compaction"),
        (Flush, 2, "flush"),
        (Flush, 25, "flush"),
    ] {
        let plan = FaultPlan::new();
        let store = create("maintenance-failure-later", &plan);
        let db = store.owned.handle();
        let rows = db.store_rows_for_test().unwrap();
        let figure_reads = db.maintenance_figure_reads_for_test();
        assert!(names(db).is_empty());
        plan.arm_maintenance_step_failure(step, skip, Io, &format!("IO error: {SECRET}"));

        let error = storage_error(db.maintain_with(zero()));

        assert!(
            matches!(&error, StorageError::BackgroundFailure(name) if *name == operation),
            "{step:?} {skip}: {error:?}"
        );
        assert_no_engine_text(&error, SECRET);
        assert_eq!(db.maintenance_figure_reads_for_test(), figure_reads);
        let families: Vec<_> = names(db).into_iter().map(|(family, _)| family).collect();
        assert_eq!(families, ["meta", "nodes"], "{step:?} {skip}");
        assert_live_handle_recovered(db, &rows);
        // A retry on the live handle succeeds: the claim and the lane were released.
        db.maintain_with(zero()).unwrap();
        assert_eq!(db.store_rows_for_test().unwrap(), rows);
        assert_reopened_whole(store, &rows);
    }
}

#[test]
fn an_armed_skip_spans_a_completed_run_and_fires_at_the_expected_step_of_the_next() {
    use MaintenanceEnd::Completed;
    let plan = FaultPlan::new();
    let store = create("maintenance-failure-across", &plan);
    let db = store.owned.handle();
    // Settle the store: a run at the fixed point is one pass, 25 flush steps and 25 compaction
    // steps.
    db.maintain_with(zero()).unwrap();
    assert_eq!(
        db.maintain_with(zero()).unwrap().end,
        Completed(MaintenanceOutcome::AlreadyAtFixedPoint)
    );
    // Skip 26: the 25 flushes of the next run pass, then the first flush (meta) of the run after
    // it, and the second (nodes) fails.
    plan.arm_maintenance_step_failure(MaintenanceStep::Flush, 26, FaultStatusKind::Io, "IO error");
    assert_eq!(
        db.maintain_with(zero()).unwrap().end,
        Completed(MaintenanceOutcome::AlreadyAtFixedPoint)
    );
    let (nodes, edges) = (files_of(db, "nodes"), files_of(db, "edges"));
    let retrievals = plan.maintenance_status_retrievals();
    // New rows in the node and edge families: the nodes' flush is the failing one, so the edges'
    // (the next flush) must not have run.
    let node = || {
        db.create_node(Vec::new(), grax_core::PropMap::new())
            .unwrap()
    };
    let (a, b) = (node(), node());
    db.create_edge(a, b, grax_core::RelTypeId(3), grax_core::PropMap::new())
        .unwrap();

    let error = storage_error(db.maintain_with(zero()));

    assert!(matches!(error, StorageError::BackgroundFailure("flush")));
    // The failing flush is the nodes' (the second step of kind flush in the run), which follows
    // exactly one compaction step, the meta family's. Each compaction step retrieves its status
    // once, so one retrieval places the failure there: a failure one step early would add none and
    // one a step late would add two.
    assert_eq!(plan.maintenance_status_retrievals(), retrievals + 1);
    // The meta compaction's preliminary flush is atomic across the families holding rows, so it
    // wrote the nodes' and the edges' files before the failing flush began; the files do not
    // show which step ran.
    assert_eq!(files_of(db, "nodes"), nodes + 1);
    assert_eq!(files_of(db, "edges"), edges + 1);
    db.maintain_with(zero()).unwrap();
    store.owned.close().unwrap();
}

#[test]
fn a_later_arm_replaces_one_that_has_not_fired_and_each_fires_once() {
    let plan = FaultPlan::new();
    let store = create("maintenance-failure-once", &plan);
    let db = store.owned.handle();
    let io = FaultStatusKind::Io;
    plan.arm_maintenance_step_failure(MaintenanceStep::Flush, 0, io, "IO error: replaced");
    plan.arm_maintenance_step_failure(MaintenanceStep::Compaction, 0, io, "IO error: kept");

    // The flush arm was replaced, so the first flush passes and the first compaction fails.
    let error = storage_error(db.maintain_with(zero()));
    assert!(matches!(
        error,
        StorageError::BackgroundFailure("compaction")
    ));
    // Nothing is armed any more.
    db.maintain_with(zero()).unwrap();
    db.maintain_with(zero()).unwrap();
    store.owned.close().unwrap();
}

#[test]
fn the_skip_decides_which_flush_fails() {
    // Only the meta and node families hold data, and they are the first two families flushed. The
    // failing flush has run, so the families with a table file are those up to and including it.
    for (skip, flushed) in [(0, vec!["meta"]), (1, vec!["meta", "nodes"])] {
        let plan = FaultPlan::new();
        let store = create("maintenance-failure-skip", &plan);
        let db = store.owned.handle();
        assert!(names(db).is_empty());
        plan.arm_maintenance_step_failure(
            MaintenanceStep::Flush,
            skip,
            FaultStatusKind::Io,
            "IO error",
        );
        storage_error(db.maintain_with(zero()));
        let families: Vec<_> = names(db).into_iter().map(|(family, _)| family).collect();
        assert_eq!(families, flushed, "skip {skip}");
        store.owned.close().unwrap();
    }
}
