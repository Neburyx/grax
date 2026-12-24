//! The store's work and backpressure figures on a real engine.
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use grax_core::{PropKeyId, PropMap, Value};
use grax_storage::{
    Availability, Database, FaultPlan, Figure, FigureAnswer, FigureProperty, MaintenanceLimits,
    MaintenancePoint, MeasurementAvailability, StoreSignals, WriteLimits,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const WAIT: Duration = Duration::from_secs(60);

/// Ends the load when it drops, so a failed assertion cannot leave the writer running.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

fn temporary(
    tag: &str,
    create: impl FnOnce(&std::path::Path) -> Result<Database, grax_storage::StorageError>,
) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, create).unwrap()
}

fn get<T: Copy + std::fmt::Debug>(figure: &Figure<T>) -> T {
    match figure {
        Ok(Availability::Available(value)) => *value,
        other => panic!("expected a figure, got {other:?}"),
    }
}

fn levels(signals: &StoreSignals) -> Vec<u64> {
    signals.level_files.iter().map(get).collect()
}

fn flushed_node(db: &Database) {
    db.create_node(Vec::new(), PropMap::new()).unwrap();
    db.flush_for_test().unwrap();
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

#[test]
fn a_quiet_new_store_reports_no_work_no_stall_and_no_snapshot() {
    let owned = temporary("signals-quiet", |path| Database::create(path));
    let db = owned.handle();
    db.settle_background_work_for_test().unwrap();
    let signals = db.store_signals();
    assert_eq!(get(&signals.running_compactions), 0);
    assert_eq!(get(&signals.running_flushes), 0);
    assert!(!get(&signals.write_stopped));
    assert_eq!(get(&signals.delayed_write_rate), 0);
    assert_eq!(get(&signals.snapshot_count), 0);
    assert_eq!(get(&signals.oldest_snapshot_unix_seconds), 0);
    assert_eq!(get(&signals.pending_compaction_bytes), 0);
}

/// Every level and the largest level-0 count of one family, against the engine's list of its live
/// table files. Returns the number of families holding a level-0 file.
fn assert_files_match_the_engine(db: &Database) -> usize {
    db.settle_background_work_for_test().unwrap();
    let signals = db.store_signals();
    let mut levels_listed = [0u64; 7];
    let mut level0 = BTreeMap::<String, u64>::new();
    for file in db.live_table_files_for_test().unwrap() {
        levels_listed[usize::try_from(file.level).unwrap()] += 1;
        if file.level == 0 {
            *level0.entry(file.family).or_default() += 1;
        }
    }
    assert_eq!(levels(&signals), levels_listed);
    assert_eq!(
        get(&signals.level0_files_largest_keyspace),
        level0.values().copied().max().unwrap_or(0)
    );
    level0.len()
}

#[test]
fn files_by_level_follow_flushes_and_a_compaction() {
    let owned = temporary("signals-levels", |path| Database::create(path));
    let db = owned.handle();
    // Below the engine's compaction trigger of four.
    for _ in 0..2 {
        flushed_node(db);
    }
    // With two families at level 0, their sum and the largest of them differ.
    assert!(assert_files_match_the_engine(db) >= 2);
    let flushed = db.store_signals();
    assert!(levels(&flushed)[0] > get(&flushed.level0_files_largest_keyspace));
    db.maintain().unwrap();
    assert_eq!(assert_files_match_the_engine(db), 0);
    assert!(levels(&db.store_signals())[1..].iter().sum::<u64>() > 0);
}

#[test]
fn snapshots_are_counted_and_the_oldest_is_dated() {
    let owned = temporary("signals-snapshots", |path| Database::create(path));
    let db = owned.handle();
    let start = now();
    let first = db.snapshot_read().unwrap();
    let second = db.snapshot_read().unwrap();
    for (held, snapshot) in [(2, Some(second)), (1, Some(first)), (0, None)] {
        let signals = db.store_signals();
        assert_eq!(get(&signals.snapshot_count), held);
        let oldest = get(&signals.oldest_snapshot_unix_seconds);
        if held == 0 {
            assert_eq!(oldest, 0);
        } else {
            assert!((start..=now()).contains(&oldest), "{oldest}");
        }
        drop(snapshot);
    }
}

#[test]
fn a_running_flush_and_a_running_compaction_are_seen_under_load() {
    let owned = temporary("signals-running", |path| Database::create(path));
    let db = owned.handle();
    let done = AtomicBool::new(false);
    let (mut flushes, mut compactions) = (0, 0);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut state = 0x9e37_79b9_7f4a_7c15u64;
            while !done.load(Ordering::Acquire) {
                // Bytes that do not compress, so a flush and a compaction take a while.
                let bytes = (0..1 << 20)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        state as u8
                    })
                    .collect();
                let props = PropMap::from([(PropKeyId(1), Value::Bytes(bytes))]);
                db.create_node(Vec::new(), props).unwrap();
                db.flush_for_test().unwrap();
            }
        });
        let _stop = StopOnDrop(&done);
        let deadline = Instant::now() + WAIT;
        while (flushes == 0 || compactions == 0) && Instant::now() < deadline {
            let signals = db.store_signals();
            for figure in [
                &signals.estimated_entries,
                &signals.estimated_live_bytes,
                &signals.live_table_bytes,
                &signals.total_table_bytes,
                &signals.stored_bytes,
                &signals.reclaimable_estimate_bytes,
            ] {
                get(figure);
            }
            let files = db.store_file_signals();
            for figure in [
                &files.wal_bytes,
                &files.physical_bytes,
                &files.live_table_files,
                &files.disk_free_bytes,
            ] {
                get(figure);
            }
            flushes = flushes.max(get(&signals.running_flushes));
            compactions = compactions.max(get(&signals.running_compactions));
        }
    });
    assert!(flushes > 0, "no running flush seen within {WAIT:?}");
    assert!(
        compactions > 0,
        "no running compaction seen within {WAIT:?}"
    );
}

#[test]
fn pending_compaction_is_the_figure_maintenance_reports() {
    let plan = FaultPlan::new();
    let owned = temporary("signals-pending", |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    });
    let db = owned.handle();
    // A different value for each of the 25 families, so the sum shows that each is read once.
    for family in 0..25 {
        let bytes = FigureAnswer::Bytes(family as u64 + 1);
        plan.arm_figure_answer(FigureProperty::PendingCompaction, family, bytes);
    }
    let report = db.maintain_with(MaintenanceLimits::default()).unwrap();
    assert!(matches!(
        report.pending_compaction,
        Ok(MeasurementAvailability::Available(325))
    ));
    assert_eq!(get(&db.store_signals().pending_compaction_bytes), 325);
}

/// The bytes of the table files in a store's directory.
fn table_bytes_in(store: &std::path::Path) -> u64 {
    std::fs::read_dir(store)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "sst"))
        .map(|entry| entry.metadata().unwrap().len())
        .sum()
}

#[test]
fn size_figures_agree_with_the_files_and_the_measurements_of_a_quiet_store() {
    let target = TemporaryDatabaseTarget::reserve("signals-sizes").unwrap();
    let db = Database::create(target.path()).unwrap();
    // A new store holds only what its open wrote.
    let created = db.store_signals();
    let on_disk = table_bytes_in(target.path());
    assert_eq!(get(&created.live_table_bytes), on_disk);
    assert_eq!(get(&created.total_table_bytes), on_disk);
    assert!(get(&created.estimated_live_bytes) <= on_disk);
    let mut nodes = 0;
    for compact in [false, false, true] {
        for _ in 0..100 {
            db.create_node(Vec::new(), PropMap::new()).unwrap();
        }
        if compact {
            db.maintain().unwrap();
        } else {
            db.flush_for_test().unwrap();
        }
        db.settle_background_work_for_test().unwrap();
        let signals = db.store_signals();
        let on_disk = table_bytes_in(target.path());
        assert_eq!(get(&signals.live_table_bytes), on_disk);
        assert_eq!(get(&signals.total_table_bytes), on_disk);
        assert!(get(&signals.estimated_live_bytes) <= on_disk);
        // At least a row for each node.
        nodes += 100;
        assert!(get(&signals.estimated_entries) >= nodes);
    }
    // Rows left in the memtables, so stored bytes are not the table bytes alone.
    db.create_node(Vec::new(), PropMap::new()).unwrap();
    let signals = db.store_signals();
    let measured = db.lifecycle_measurements().unwrap();
    assert!(matches!(
        measured.backend_stored_bytes,
        MeasurementAvailability::Available(bytes) if bytes == get(&signals.stored_bytes)
    ));
    assert!(matches!(
        measured.backend_live_bytes,
        MeasurementAvailability::Available(bytes) if bytes == get(&signals.estimated_live_bytes)
    ));
}

/// The lengths of the regular files under `directory` whose path `counts` accepts, subdirectories
/// included.
fn file_bytes(directory: &std::path::Path, counts: &dyn Fn(&std::path::Path) -> bool) -> u64 {
    std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap())
        .map(|entry| {
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                file_bytes(&entry.path(), counts)
            } else if kind.is_file() && counts(&entry.path()) {
                entry.metadata().unwrap().len()
            } else {
                0
            }
        })
        .sum()
}

#[test]
fn file_figures_agree_with_the_directory_and_the_measurements_of_a_quiet_store() {
    let target = TemporaryDatabaseTarget::reserve("signals-files").unwrap();
    let store = target.path();
    let db = Database::create(store).unwrap();
    flushed_node(&db);
    // Left in the log.
    db.create_node(Vec::new(), PropMap::new()).unwrap();
    // Bytes the physical figure counts and the log figure does not.
    std::fs::create_dir(store.join("sub")).unwrap();
    std::fs::write(store.join("sub/000001.log"), [0u8; 1000]).unwrap();
    db.settle_background_work_for_test().unwrap();

    let signals = db.store_file_signals();
    let log = |path: &std::path::Path| {
        path.parent() == Some(store) && path.extension().is_some_and(|ext| ext == "log")
    };
    let wal = file_bytes(store, &log);
    assert!(wal > 0);
    assert_eq!(get(&signals.wal_bytes), wal);
    assert_eq!(get(&signals.physical_bytes), file_bytes(store, &|_| true));
    let files = db.live_table_files_for_test().unwrap().len() as u64;
    assert!(files > 1);
    assert_eq!(get(&signals.live_table_files), files);
    assert_eq!(get(&signals.live_table_files), table_files_in(store) as u64);
    assert!(get(&signals.disk_free_bytes) > 0);

    let measured = db.lifecycle_measurements().unwrap();
    assert_eq!(get(&signals.physical_bytes), measured.physical_bytes);
    assert!(matches!(
        measured.wal_bytes,
        MeasurementAvailability::Available(bytes) if bytes == get(&signals.wal_bytes)
    ));
    assert!(matches!(
        measured.store_file_count,
        MeasurementAvailability::Available(count) if count == get(&signals.live_table_files)
    ));
}

#[test]
fn a_walk_that_fails_makes_its_figures_errors() {
    let target = TemporaryDatabaseTarget::reserve("signals-walk").unwrap();
    let db = Database::create(target.path()).unwrap();
    let root = target.path().join("deep");
    // Deeper than a measurement walk goes.
    let mut deepest = root.clone();
    for _ in 0..300 {
        deepest.push("d");
    }
    std::fs::create_dir_all(&deepest).unwrap();
    let signals = db.store_file_signals();
    std::fs::remove_dir_all(&root).unwrap();
    assert!(signals.wal_bytes.is_err());
    assert!(signals.physical_bytes.is_err());
    get(&signals.live_table_files);
    get(&signals.disk_free_bytes);
}

#[test]
fn each_file_figure_is_armed_and_fails_on_its_own() {
    let plan = FaultPlan::new();
    let owned = temporary("signals-file-faults", |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    });
    let db = owned.handle();
    let armed = [
        FigureProperty::WalBytes,
        FigureProperty::PhysicalBytes,
        FigureProperty::LiveTableFiles,
    ];
    for (property, value) in armed.into_iter().zip(11..) {
        plan.arm_figure_answer(property, 0, FigureAnswer::Bytes(value));
    }
    plan.arm_headroom_answer(FigureAnswer::Bytes(14));
    let read = || {
        let signals = db.store_file_signals();
        [
            signals.wal_bytes,
            signals.physical_bytes,
            signals.live_table_files,
            signals.disk_free_bytes,
        ]
    };
    assert_eq!(read().map(|figure| get(&figure)), [11, 12, 13, 14]);
    for (failed, property) in armed.into_iter().enumerate() {
        plan.arm_figure_answer(property, 0, FigureAnswer::Missing);
        let errors = read().map(|figure| figure.is_err());
        assert_eq!(
            errors,
            std::array::from_fn(|at| at == failed),
            "{property:?}"
        );
        plan.arm_figure_answer(property, 0, FigureAnswer::Bytes(0));
    }
    plan.arm_headroom_answer(FigureAnswer::Missing);
    assert_eq!(
        read().map(|figure| figure.is_err()),
        [false, false, false, true]
    );
}

/// Arms every family with `rest`, and family zero with `first`.
fn arm_families(plan: &FaultPlan, property: FigureProperty, first: u64, rest: u64) {
    for family in 0..25 {
        let bytes = if family == 0 { first } else { rest };
        plan.arm_figure_answer(property, family, FigureAnswer::Bytes(bytes));
    }
}

#[test]
fn reclaimable_is_clamped_over_the_store_and_is_the_figure_maintenance_reports() {
    let plan = FaultPlan::new();
    let owned = temporary("signals-reclaimable", |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    });
    let db = owned.handle();
    // One family holds more live data than table bytes, so clamping each family would give 216.
    arm_families(&plan, FigureProperty::TableFiles, 5, 10);
    arm_families(&plan, FigureProperty::LiveData, 100, 1);
    let report = db.maintain_with(MaintenanceLimits::default()).unwrap();
    assert!(matches!(
        report.reclaimable_estimate,
        Ok(MeasurementAvailability::Available(121))
    ));
    assert_eq!(get(&db.store_signals().reclaimable_estimate_bytes), 121);

    arm_families(&plan, FigureProperty::TableFiles, 1, 1);
    assert_eq!(get(&db.store_signals().reclaimable_estimate_bytes), 0);
}

#[test]
fn each_size_figure_is_unavailable_only_with_its_own_inputs() {
    let plan = FaultPlan::new();
    let owned = temporary("signals-missing", |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    });
    let db = owned.handle();
    // Entries, estimated live, live table, total table, stored, reclaimable.
    let failed = |property| {
        let nodes = 1;
        plan.arm_figure_answer(property, nodes, FigureAnswer::Missing);
        let signals = db.store_signals();
        plan.arm_figure_answer(property, nodes, FigureAnswer::Bytes(0));
        [
            signals.estimated_entries,
            signals.estimated_live_bytes,
            signals.live_table_bytes,
            signals.total_table_bytes,
            signals.stored_bytes,
            signals.reclaimable_estimate_bytes,
        ]
        .map(|figure| figure.is_err())
    };
    for (property, expected) in [
        (
            FigureProperty::EstimatedEntries,
            [true, false, false, false, false, false],
        ),
        (
            FigureProperty::LiveData,
            [false, true, false, false, false, true],
        ),
        (
            FigureProperty::LiveTableBytes,
            [false, false, true, false, false, false],
        ),
        (
            FigureProperty::TableFiles,
            [false, false, false, true, true, true],
        ),
        (
            FigureProperty::MemtableBytes,
            [false, false, false, false, true, false],
        ),
    ] {
        assert_eq!(failed(property), expected, "{property:?}");
    }
}

/// The names of the live table files.
fn files(db: &Database) -> BTreeSet<String> {
    db.settle_background_work_for_test().unwrap();
    let listed = db.live_table_files_for_test().unwrap();
    listed.into_iter().map(|file| file.name).collect()
}

#[test]
fn flushes_are_counted_once_for_each_family_a_flush_covers() {
    let owned = temporary("signals-flushes", |path| Database::create(path));
    let db = owned.handle();
    // Statistics are off here, as in production.
    let mut counted = get(&db.store_signals().keyspace_flushes);
    // Below the engine's compaction trigger, so each new file is one family's flush.
    for _ in 0..2 {
        let before = files(db);
        flushed_node(db);
        let written = files(db).difference(&before).count() as u64;
        assert!(written > 1, "the flush covers several families");
        let now = get(&db.store_signals().keyspace_flushes);
        assert_eq!(now, counted + written);
        counted = now;
    }
}

/// The table files in a closed store's directory.
fn table_files_in(store: &std::path::Path) -> usize {
    std::fs::read_dir(store)
        .unwrap()
        .filter(|entry| {
            let path = entry.as_ref().unwrap().path();
            path.extension().is_some_and(|extension| extension == "sst")
        })
        .count()
}

#[test]
fn the_flush_that_replays_the_log_at_open_is_not_counted() {
    let target = TemporaryDatabaseTarget::reserve("signals-recovery").unwrap();
    let db = Database::create(target.path()).unwrap();
    let at_create = table_files_in(target.path());
    db.create_node(Vec::new(), PropMap::new()).unwrap();
    drop(db);
    assert_eq!(
        table_files_in(target.path()),
        at_create,
        "the close flushed"
    );

    let db = Database::open(target.path()).unwrap();
    db.settle_background_work_for_test().unwrap();
    assert!(
        table_files_in(target.path()) > at_create + 1,
        "nothing replayed"
    );
    // Only the flush of the record the open writes, which covers one family.
    assert_eq!(get(&db.store_signals().keyspace_flushes), 1);
}

#[test]
fn each_report_count_is_summed_over_the_families_and_fails_on_its_own() {
    let plan = FaultPlan::new();
    let owned = temporary("signals-reports", |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    });
    let db = owned.handle();
    let counts = [
        (FigureProperty::KeyspaceFlushes, 1),
        (FigureProperty::StallDelays, 2),
        (FigureProperty::StallStops, 3),
    ];
    for (property, times) in counts {
        for family in 0..25 {
            let value = FigureAnswer::Bytes(times * (family as u64 + 1));
            plan.arm_figure_answer(property, family, value);
        }
    }
    let signals = db.store_signals();
    assert_eq!(get(&signals.keyspace_flushes), 325);
    assert_eq!(get(&signals.stall_delays), 650);
    assert_eq!(get(&signals.stall_stops), 975);

    plan.arm_figure_answer(FigureProperty::StallDelays, 9, FigureAnswer::Missing);
    let signals = db.store_signals();
    assert!(signals.stall_delays.is_err());
    assert_eq!(get(&signals.stall_stops), 975);
    assert_eq!(get(&signals.keyspace_flushes), 325);
}

#[test]
fn each_engine_wide_figure_is_read_from_its_own_property() {
    let plan = FaultPlan::new();
    let owned = temporary("signals-values", |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    });
    for (property, value) in [
        (FigureProperty::RunningCompactions, 11),
        (FigureProperty::RunningFlushes, 12),
        (FigureProperty::WriteStopped, 1),
        (FigureProperty::DelayedWriteRate, 13),
        (FigureProperty::SnapshotCount, 14),
        (FigureProperty::OldestSnapshotTime, 15),
    ] {
        plan.arm_figure_answer(property, 0, FigureAnswer::Bytes(value));
    }
    let signals = owned.handle().store_signals();
    assert_eq!(get(&signals.running_compactions), 11);
    assert_eq!(get(&signals.running_flushes), 12);
    assert!(get(&signals.write_stopped));
    assert_eq!(get(&signals.delayed_write_rate), 13);
    assert_eq!(get(&signals.snapshot_count), 14);
    assert_eq!(get(&signals.oldest_snapshot_unix_seconds), 15);
}

#[test]
fn a_figure_with_no_value_is_an_error_and_the_others_are_still_read() {
    let plan = FaultPlan::new();
    let owned = temporary("signals-faults", |path| {
        Database::create_with_fault_plan_for_test(path, plan.clone())
    });
    let db = owned.handle();

    plan.arm_figure_answer(FigureProperty::LevelFiles, 24, FigureAnswer::Missing);
    plan.arm_figure_answer(FigureProperty::RunningFlushes, 0, FigureAnswer::Failed);
    plan.arm_figure_answer(FigureProperty::WriteStopped, 0, FigureAnswer::Missing);
    let signals = db.store_signals();
    assert!(signals.level_files.iter().all(Result::is_err));
    assert!(signals.level0_files_largest_keyspace.is_err());
    assert!(signals.running_flushes.is_err());
    assert!(signals.write_stopped.is_err());
    get(&signals.pending_compaction_bytes);
    get(&signals.running_compactions);
    get(&signals.delayed_write_rate);
    get(&signals.snapshot_count);
    get(&signals.oldest_snapshot_unix_seconds);

    plan.arm_figure_answer(FigureProperty::PendingCompaction, 7, FigureAnswer::Missing);
    for property in [
        FigureProperty::RunningCompactions,
        FigureProperty::DelayedWriteRate,
        FigureProperty::SnapshotCount,
        FigureProperty::OldestSnapshotTime,
    ] {
        plan.arm_figure_answer(property, 0, FigureAnswer::Missing);
    }
    let signals = db.store_signals();
    assert!(signals.pending_compaction_bytes.is_err());
    assert!(signals.running_compactions.is_err());
    assert!(signals.delayed_write_rate.is_err());
    assert!(signals.snapshot_count.is_err());
    assert!(signals.oldest_snapshot_unix_seconds.is_err());
}

#[test]
fn the_read_returns_while_the_write_lane_maintenance_and_every_read_slot_are_taken() {
    let plan = FaultPlan::new();
    let limits = WriteLimits {
        max_open_read_txns: 1,
        ..WriteLimits::default()
    };
    let owned = temporary("signals-held", |path| {
        Database::create_with_fault_plan_and_config_for_test(
            path,
            plan.clone(),
            limits,
            Default::default(),
        )
    });
    let db = owned.handle();

    let reader = db.snapshot_read().unwrap();
    assert!(db.snapshot_read().is_err(), "every read slot is taken");
    let writer = db.begin_write().unwrap();
    assert!(db.write_lane_held());
    let held = db.store_signals();
    assert_eq!(get(&held.snapshot_count), 1);
    get(&held.stored_bytes);
    let files = db.store_file_signals();
    get(&files.wal_bytes);
    get(&files.physical_bytes);
    get(&files.live_table_files);
    drop((writer, reader));

    let hold = plan.arm_maintenance_pause(MaintenancePoint::ReadsClosed);
    std::thread::scope(|scope| {
        let run = scope.spawn(|| db.maintain());
        assert!(hold.wait_until_paused(WAIT));
        get(&db.store_signals().pending_compaction_bytes);
        hold.release();
        run.join().unwrap().unwrap();
    });
}
