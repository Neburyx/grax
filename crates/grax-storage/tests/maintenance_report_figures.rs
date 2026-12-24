use std::time::Duration;

use grax_core::PropMap;
use grax_storage::{
    Database, FaultPlan, FigureAnswer, FigureProperty, MaintenanceEnd, MaintenanceFigure,
    MaintenanceLimits, MaintenanceReport, MeasurementAvailability, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// The number of families a report sums over, one reading each.
const FAMILIES: usize = 25;
const HEADROOM: u64 = 4_242;

/// A store with `rows` nodes in it and its fault plan.
fn create(tag: &str, rows: usize) -> (OwnedTemporaryDatabase<Database>, FaultPlan) {
    let plan = FaultPlan::new();
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    for _ in 0..rows {
        owned
            .handle()
            .create_node(Vec::new(), PropMap::new())
            .unwrap();
    }
    (owned, plan)
}

/// Answers every family's reading of `property` with `bytes(family)`.
fn arm(plan: &FaultPlan, property: FigureProperty, bytes: impl Fn(usize) -> u64) {
    for family in 0..FAMILIES {
        plan.arm_figure_answer(property, family, FigureAnswer::Bytes(bytes(family)));
    }
}

/// Answers every reading, so no figure depends on the engine: reclaimable `25 * 800`, pending
/// `25 * 5`.
fn arm_baseline(plan: &FaultPlan) {
    arm(plan, FigureProperty::TableFiles, |_| 900);
    arm(plan, FigureProperty::LiveData, |_| 100);
    arm(plan, FigureProperty::PendingCompaction, |_| 5);
    plan.arm_headroom_answer(FigureAnswer::Bytes(HEADROOM));
}

fn report(db: &Database) -> MaintenanceReport {
    let zero = MaintenanceLimits {
        drain_timeout: Duration::ZERO,
        ..MaintenanceLimits::default()
    };
    let report = db.maintain_with(zero).unwrap();
    assert!(matches!(report.end, MaintenanceEnd::Completed(_)));
    report
}

fn bytes(figure: &MaintenanceFigure) -> u64 {
    match figure {
        Ok(MeasurementAvailability::Available(bytes)) => *bytes,
        other => panic!("expected an available figure, got {other:?}"),
    }
}

fn unavailable(figure: &MaintenanceFigure) {
    assert!(
        matches!(figure, Ok(MeasurementAvailability::Unavailable)),
        "expected an unavailable figure, got {figure:?}"
    );
}

fn assert_baseline_estimate(report: &MaintenanceReport) {
    assert_eq!(bytes(&report.reclaimable_estimate), 25 * 800);
}

fn assert_baseline_pending(report: &MaintenanceReport) {
    assert_eq!(bytes(&report.pending_compaction), 25 * 5);
}

fn assert_baseline_headroom(report: &MaintenanceReport) {
    assert_eq!(bytes(&report.disk_headroom), HEADROOM);
}

fn assert_overflow(figure: &MaintenanceFigure) {
    assert!(
        matches!(
            figure,
            Err(StorageError::CounterOverflow("maintenance figure"))
        ),
        "{figure:?}"
    );
}

#[test]
fn the_estimate_is_the_difference_of_the_two_complete_sums() {
    let (mut owned, plan) = create("figures-sums", 0);
    let db = owned.handle_mut();
    // Files: 20_000 + 3 * family, summed 500_900. Live data: 6_000 + 5 * family for even families
    // (summed 78_780) and 30_000 + 2 * family for odd ones (summed 360_288), 439_068 in all. Each odd
    // family holds more than its files, so clamping family by family would give 181_688.
    arm(&plan, FigureProperty::TableFiles, |f| 20_000 + 3 * f as u64);
    arm(&plan, FigureProperty::LiveData, |f| {
        if f % 2 == 0 {
            6_000 + 5 * f as u64
        } else {
            30_000 + 2 * f as u64
        }
    });
    arm(&plan, FigureProperty::PendingCompaction, |f| {
        100 * (f as u64 + 1) + f as u64
    });
    plan.arm_headroom_answer(FigureAnswer::Bytes(HEADROOM));

    let report = report(db);
    assert_eq!(bytes(&report.reclaimable_estimate), 61_832);
    assert_eq!(bytes(&report.pending_compaction), 32_800);
    assert_baseline_headroom(&report);
    owned.close().unwrap();
}

#[test]
fn armed_answers_stay_until_replaced_across_runs() {
    let (mut owned, plan) = create("figures-persist", 0);
    let db = owned.handle_mut();
    // Files 1_000 + f sum to 25_300; live data 400 + 2 * f sum to 10_600; pending 11 * (f + 1)
    // sum to 3_575.
    arm(&plan, FigureProperty::TableFiles, |f| 1_000 + f as u64);
    arm(&plan, FigureProperty::LiveData, |f| 400 + 2 * f as u64);
    arm(&plan, FigureProperty::PendingCompaction, |f| {
        11 * (f as u64 + 1)
    });
    plan.arm_headroom_answer(FigureAnswer::Bytes(777));

    for run in 0..3 {
        let report = report(db);
        assert_eq!(bytes(&report.reclaimable_estimate), 14_700, "run {run}");
        assert_eq!(bytes(&report.pending_compaction), 3_575, "run {run}");
        assert_eq!(bytes(&report.disk_headroom), 777, "run {run}");
    }
    owned.close().unwrap();
}

#[test]
fn a_reading_with_no_answer_is_the_engines_own() {
    let (mut owned, plan) = create("figures-fallback", 50);
    let db = owned.handle_mut();
    report(db);
    let native = report(db);
    let again = report(db);
    assert_eq!(
        bytes(&native.pending_compaction),
        bytes(&again.pending_compaction)
    );
    assert_eq!(
        bytes(&native.reclaimable_estimate),
        bytes(&again.reclaimable_estimate)
    );

    // Live data answered zero everywhere: the files property, unarmed, is the engine's, and the
    // estimate is the whole of it, which a store with rows makes positive.
    arm(&plan, FigureProperty::LiveData, |_| 0);
    let files_only = report(db);
    assert!(bytes(&files_only.reclaimable_estimate) > 0);
    assert!(bytes(&files_only.reclaimable_estimate) >= bytes(&native.reclaimable_estimate));
    assert_eq!(
        bytes(&files_only.pending_compaction),
        bytes(&native.pending_compaction)
    );

    arm(&plan, FigureProperty::TableFiles, |_| 0);
    assert_eq!(bytes(&report(db).reclaimable_estimate), 0);
    owned.close().unwrap();
}

#[test]
fn the_estimate_stops_at_zero_when_live_data_exceeds_the_files() {
    let (mut owned, plan) = create("figures-clamp", 0);
    let db = owned.handle_mut();
    arm_baseline(&plan);
    arm(&plan, FigureProperty::TableFiles, |_| 1_000);
    arm(&plan, FigureProperty::LiveData, |_| 2_000);

    let report = report(db);
    assert_eq!(bytes(&report.reclaimable_estimate), 0);
    assert_baseline_pending(&report);
    assert_baseline_headroom(&report);
    owned.close().unwrap();
}

#[test]
fn the_first_and_last_families_each_reach_all_three_figures() {
    let (mut owned, plan) = create("figures-ends", 0);
    let db = owned.handle_mut();
    for family in [0, FAMILIES - 1] {
        arm(&plan, FigureProperty::TableFiles, |_| 0);
        arm(&plan, FigureProperty::LiveData, |_| 0);
        arm(&plan, FigureProperty::PendingCompaction, |_| 0);
        plan.arm_headroom_answer(FigureAnswer::Bytes(HEADROOM));
        plan.arm_figure_answer(FigureProperty::TableFiles, family, FigureAnswer::Bytes(500));
        plan.arm_figure_answer(FigureProperty::LiveData, family, FigureAnswer::Bytes(100));
        plan.arm_figure_answer(
            FigureProperty::PendingCompaction,
            family,
            FigureAnswer::Bytes(70),
        );
        let report = report(db);
        assert_eq!(bytes(&report.reclaimable_estimate), 400, "family {family}");
        assert_eq!(bytes(&report.pending_compaction), 70, "family {family}");
    }
    owned.close().unwrap();
}

#[test]
fn a_family_without_a_value_makes_its_figure_unavailable_as_a_whole() {
    let (mut owned, plan) = create("figures-missing", 0);
    let db = owned.handle_mut();
    for (property, family) in [
        (FigureProperty::TableFiles, 11),
        (FigureProperty::LiveData, FAMILIES - 1),
        (FigureProperty::PendingCompaction, 0),
    ] {
        arm_baseline(&plan);
        plan.arm_figure_answer(property, family, FigureAnswer::Missing);

        let report = report(db);
        assert_baseline_headroom(&report);
        if property == FigureProperty::PendingCompaction {
            unavailable(&report.pending_compaction);
            assert_baseline_estimate(&report);
        } else {
            unavailable(&report.reclaimable_estimate);
            assert_baseline_pending(&report);
        }
    }
    owned.close().unwrap();
}

#[test]
fn a_reading_that_fails_is_an_error_for_its_figure_alone() {
    let (mut owned, plan) = create("figures-failed", 0);
    let db = owned.handle_mut();
    for (property, family) in [
        (FigureProperty::LiveData, 7),
        (FigureProperty::PendingCompaction, FAMILIES - 1),
    ] {
        arm_baseline(&plan);
        plan.arm_figure_answer(property, family, FigureAnswer::Failed);

        let report = report(db);
        assert_baseline_headroom(&report);
        let failed = if property == FigureProperty::LiveData {
            assert_baseline_pending(&report);
            &report.reclaimable_estimate
        } else {
            assert_baseline_estimate(&report);
            &report.pending_compaction
        };
        assert!(
            matches!(failed, Err(StorageError::Io(text)) if text.contains("injected")),
            "{failed:?}"
        );
    }
    owned.close().unwrap();
}

#[test]
fn each_sum_that_passes_the_largest_figure_is_a_typed_error_for_its_own_figure() {
    let (mut owned, plan) = create("figures-overflow", 0);
    let db = owned.handle_mut();

    // A sum landing exactly on the largest figure is still available.
    arm_baseline(&plan);
    plan.arm_figure_answer(
        FigureProperty::PendingCompaction,
        0,
        FigureAnswer::Bytes(u64::MAX - 24 * 5),
    );
    let report_at_largest = report(db);
    assert_eq!(bytes(&report_at_largest.pending_compaction), u64::MAX);
    assert_baseline_estimate(&report_at_largest);

    // One byte past the largest figure, in each sum on its own (24 baseline readings).
    for (property, baseline) in [
        (FigureProperty::PendingCompaction, 5),
        (FigureProperty::TableFiles, 900),
        (FigureProperty::LiveData, 100),
    ] {
        arm_baseline(&plan);
        let over = u64::MAX - 24 * baseline + 1;
        plan.arm_figure_answer(property, 22, FigureAnswer::Bytes(over));
        let report = report(db);
        assert_baseline_headroom(&report);
        if property == FigureProperty::PendingCompaction {
            assert_overflow(&report.pending_compaction);
            assert_baseline_estimate(&report);
        } else {
            assert_overflow(&report.reclaimable_estimate);
            assert_baseline_pending(&report);
        }
    }
    owned.close().unwrap();
}

#[test]
fn the_headroom_can_be_a_value_missing_or_a_failed_reading() {
    let (mut owned, plan) = create("figures-headroom", 0);
    let db = owned.handle_mut();
    arm_baseline(&plan);

    plan.arm_headroom_answer(FigureAnswer::Bytes(123_456));
    let report_value = report(db);
    assert_eq!(bytes(&report_value.disk_headroom), 123_456);

    plan.arm_headroom_answer(FigureAnswer::Missing);
    let report_missing = report(db);
    unavailable(&report_missing.disk_headroom);

    plan.arm_headroom_answer(FigureAnswer::Failed);
    let report_failed = report(db);
    assert!(matches!(
        &report_failed.disk_headroom,
        Err(StorageError::Io(_))
    ));

    for report in [&report_value, &report_missing, &report_failed] {
        assert_baseline_estimate(report);
        assert_baseline_pending(report);
    }
    owned.close().unwrap();
}
