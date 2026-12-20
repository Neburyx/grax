use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;
use std::time::{Duration, Instant};

use grax_core::{LabelId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{
    order_key, tables, Database, IndexReadProduct, IndexScheduler, IndexState,
    LifecycleMeasurements, MaintenanceError, MaintenanceLimits, MaintenanceOutcome,
    MaintenanceReport, MeasurementAvailability, SchedulerConfig, SegmentOutcome, StorageError,
    TraversalScanProduct,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

fn assert_owner_busy(result: Result<bool, StorageError>) {
    assert!(matches!(
        result,
        Err(StorageError::Busy { reason })
            if reason == "compact_for_test requires exclusive ownership (no live clones or snapshots)"
    ));
}

#[test]
fn maintenance_outcome_and_compatibility_signature_are_exact() {
    fn exhaust(outcome: MaintenanceOutcome) -> bool {
        match outcome {
            MaintenanceOutcome::WorkPerformed => true,
            MaintenanceOutcome::AlreadyAtFixedPoint => false,
        }
    }

    assert!(exhaust(MaintenanceOutcome::WorkPerformed));
    assert!(!exhaust(MaintenanceOutcome::AlreadyAtFixedPoint));

    let compact: fn(&mut Database) -> Result<bool, StorageError> = Database::compact_for_test;
    let maintain: fn(&Database) -> Result<MaintenanceOutcome, StorageError> = Database::maintain;
    let maintain_with: fn(
        &Database,
        MaintenanceLimits,
    ) -> Result<MaintenanceReport, MaintenanceError> = Database::maintain_with;
    let _ = compact;
    let _ = maintain;
    let _ = maintain_with;
}

/// The figures of a database that maintenance has not touched: live data and file count are zero,
/// there being no table file yet, and the write-ahead log holds the written data.
fn assert_measurements_before_maintenance(measurements: &LifecycleMeasurements) {
    let live_and_files = MeasurementAvailability::Available(0);
    assert_eq!(measurements.backend_live_bytes, live_and_files);
    assert!(matches!(
        measurements.wal_bytes,
        MeasurementAvailability::Available(bytes) if bytes > 0
    ));
    assert_eq!(measurements.store_file_count, live_and_files);
}

fn assert_measurements_after_maintenance(measurements: &LifecycleMeasurements) {
    {
        assert!(matches!(
            measurements.backend_live_bytes,
            MeasurementAvailability::Available(bytes) if bytes > 0
        ));
        // Maintenance may leave an empty log, so only availability is asserted here.
        assert!(matches!(
            measurements.wal_bytes,
            MeasurementAvailability::Available(_)
        ));
        assert!(matches!(
            measurements.store_file_count,
            MeasurementAvailability::Available(files) if files > 0
        ));
    }
}

#[test]
fn repeated_semantic_maintenance_reaches_fixed_point_without_fabricating_measurements() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("semantic-fixed-point").unwrap(),
    );
    let label = LabelId(17);
    let prop = PropKeyId(19);
    let value = Value::Int(73);
    let mut owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle_mut();
    let first = db
        .create_node(vec![label], BTreeMap::from([(prop, value.clone())]))
        .unwrap();
    let second = db.create_node(Vec::new(), PropMap::new()).unwrap();
    db.create_edge(first, second, RelTypeId(5), PropMap::new())
        .unwrap();
    let job = db.create_index(label, prop).unwrap();
    loop {
        match db.run_index_job_segment(job, 16).unwrap() {
            SegmentOutcome::Progressed => continue,
            SegmentOutcome::Completed => break,
            SegmentOutcome::NoOp => panic!("fresh index job must complete rather than no-op"),
        }
    }

    let database_id = db.database_id();
    let commit_seq = db.commit_seq().unwrap();
    let before = db.lifecycle_measurements().unwrap();
    assert_measurements_before_maintenance(&before);

    db.maintain().unwrap();
    let after_first = db.lifecycle_measurements().unwrap();
    assert_measurements_after_maintenance(&after_first);
    assert_eq!(after_first.logical, before.logical);

    // Releasing a measurement's snapshot can leave one more round of work, so the fixed point is
    // allowed three calls in all, the first above included.
    {
        let reached = (0..2).any(|_| {
            let outcome = db.maintain().unwrap();
            db.lifecycle_measurements().unwrap();
            outcome == MaintenanceOutcome::AlreadyAtFixedPoint
        });
        assert!(reached, "no fixed point within three calls");
    }
    let after_fixed_point = db.lifecycle_measurements().unwrap();
    assert_measurements_after_maintenance(&after_fixed_point);
    assert_eq!(after_fixed_point.logical, before.logical);
    // The fixed point holds across a further measurement, so an engine that alternated between
    // work and none would be caught here.
    assert_eq!(
        db.maintain().unwrap(),
        MaintenanceOutcome::AlreadyAtFixedPoint
    );
    assert_eq!(db.database_id(), database_id);
    assert_eq!(db.commit_seq().unwrap(), commit_seq);
    assert_eq!((db.node_count().unwrap(), db.edge_count().unwrap()), (2, 1));
    assert!(matches!(
        db.node(first).unwrap().unwrap().props.get(&prop),
        Some(Value::Int(73))
    ));
    assert_index_entry(db, label, prop, &value, first);

    owned.close().unwrap();
}

/// The refusal of a run that gives open reads 100 ms to end.
fn refused_after_100ms(db: &Database) -> String {
    let limits = MaintenanceLimits {
        drain_timeout: Duration::from_millis(100),
        ..MaintenanceLimits::default()
    };
    match db.maintain_with(limits).map_err(StorageError::from) {
        Err(StorageError::Busy { reason }) => reason,
        other => panic!("expected a Busy refusal, got {other:?}"),
    }
}

fn age_after(reason: &str, label: &str) -> String {
    let tail = reason
        .split(label)
        .nth(1)
        .expect("the reason names the age");
    tail.split([',', ')']).next().unwrap().to_owned()
}

#[test]
fn maintenance_runs_on_a_shared_handle_and_refuses_what_it_cannot_drain() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("shared-maintain").unwrap(),
    );
    let mut owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle_mut();
    let node = db.create_node(Vec::new(), PropMap::new()).unwrap();

    db.clone().maintain().unwrap();

    let parked = SchedulerConfig {
        poll_interval: Duration::from_secs(3600),
        ..SchedulerConfig::default()
    };
    let scheduler = IndexScheduler::spawn_with_config(Arc::new(db.clone()), parked).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while scheduler.idle_waits() == 0 {
        assert!(Instant::now() < deadline, "the scheduler never parked");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(db.open_read_txn_count(), 0);
    db.maintain().unwrap();
    scheduler.close();

    let snapshot = db.snapshot_read().unwrap();
    let reason = refused_after_100ms(db);
    assert!(reason.contains("reads are open"));
    assert!(age_after(&reason, "oldest read age: ").ends_with('s'));
    drop(snapshot);
    db.maintain().unwrap();

    let snapshot = db.snapshot_read().unwrap();
    let mut cursor = snapshot.all_nodes_cursor(None).unwrap();
    assert_eq!(cursor.next().unwrap().unwrap(), node.get());
    drop(snapshot);
    let reason = refused_after_100ms(db);
    assert!(reason.contains("reads are open"));
    assert!(age_after(&reason, "oldest read age: ").ends_with('s'));
    drop(cursor);
    db.maintain().unwrap();

    assert!(db.snapshot_read().is_ok());

    owned.close().unwrap();
}

#[test]
fn every_strong_owner_class_rejects_until_released() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("owner-classes").unwrap());
    let mut owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle_mut();
    let node = db.create_node(Vec::new(), PropMap::new()).unwrap();

    let clone = db.clone();
    assert_owner_busy(db.compact_for_test());
    drop(clone);
    db.compact_for_test().unwrap();

    let snapshot = db.snapshot_read().unwrap();
    assert_owner_busy(db.compact_for_test());
    drop(snapshot);
    db.compact_for_test().unwrap();

    let snapshot = db.snapshot_read().unwrap();
    let mut cursor = snapshot.all_nodes_cursor(None).unwrap();
    assert_eq!(cursor.next().unwrap().unwrap(), node.get());
    drop(snapshot);
    assert_owner_busy(db.compact_for_test());
    drop(cursor);
    db.compact_for_test().unwrap();

    let scheduler = IndexScheduler::spawn(Arc::new(db.clone())).unwrap();
    assert_owner_busy(db.compact_for_test());
    scheduler.close();
    db.compact_for_test().unwrap();

    owned.close().unwrap();
}

fn assert_index_entry(
    db: &Database,
    label: LabelId,
    prop: PropKeyId,
    value: &Value,
    node: grax_core::NodeId,
) {
    let view = db.snapshot_read().unwrap();
    let (index_id, generation) = view
        .index_definition(label.get(), prop.get())
        .unwrap()
        .unwrap();
    let catalog = view
        .index_catalog(index_id.get(), generation.get())
        .unwrap()
        .unwrap();
    assert_eq!(catalog.state, IndexState::Online);
    let encoded = order_key::encode(value).unwrap();
    let lo = tables::k_prop_index(index_id.get(), generation.get(), &encoded, 0);
    let hi = tables::k_prop_index(index_id.get(), generation.get(), &encoded, u64::MAX);
    let indexed: Vec<_> = view
        .prop_index_cursor(
            Bound::Included(lo.as_slice()),
            Bound::Included(hi.as_slice()),
            None,
        )
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(indexed, vec![node.get()]);
}

#[test]
fn sole_owner_maintenance_preserves_lineage_content_and_reopen() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("reopen").unwrap());
    let label = LabelId(7);
    let prop = PropKeyId(11);
    let value = Value::Int(42);
    let mut owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let db = owned.handle_mut();
    let first = db
        .create_node(vec![label], BTreeMap::from([(prop, value.clone())]))
        .unwrap();
    let second = db.create_node(Vec::new(), PropMap::new()).unwrap();
    let edge = db
        .create_edge(first, second, RelTypeId(3), PropMap::new())
        .unwrap();
    let job = db.create_index(label, prop).unwrap();
    loop {
        match db.run_index_job_segment(job, 16).unwrap() {
            SegmentOutcome::Progressed => continue,
            SegmentOutcome::Completed => break,
            SegmentOutcome::NoOp => panic!("fresh index job must complete rather than no-op"),
        }
    }

    let database_id = db.database_id();
    let commit_seq = db.commit_seq().unwrap();
    assert_eq!(db.node_count().unwrap(), 2);
    assert_eq!(db.edge_count().unwrap(), 1);
    assert!(matches!(
        db.node(first).unwrap().unwrap().props.get(&prop),
        Some(Value::Int(42))
    ));
    assert_eq!(db.edge(edge).unwrap().unwrap().src, first);
    assert_index_entry(db, label, prop, &value, first);

    db.compact_for_test().unwrap();
    assert_eq!(db.database_id(), database_id);
    assert_eq!(db.commit_seq().unwrap(), commit_seq);
    assert_eq!(db.node_count().unwrap(), 2);
    assert_eq!(db.edge_count().unwrap(), 1);
    assert!(matches!(
        db.node(first).unwrap().unwrap().props.get(&prop),
        Some(Value::Int(42))
    ));
    let maintained_edge = db.edge(edge).unwrap().unwrap();
    assert_eq!((maintained_edge.src, maintained_edge.dst), (first, second));
    assert_index_entry(db, label, prop, &value, first);

    drop(owned);
    let reopened_owned =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    let reopened = reopened_owned.handle();
    assert_eq!(reopened.database_id(), database_id);
    assert_eq!(reopened.commit_seq().unwrap(), commit_seq);
    assert_eq!(reopened.node_count().unwrap(), 2);
    assert_eq!(reopened.edge_count().unwrap(), 1);
    assert!(matches!(
        reopened.node(first).unwrap().unwrap().props.get(&prop),
        Some(Value::Int(42))
    ));
    let reopened_edge = reopened.edge(edge).unwrap().unwrap();
    assert_eq!((reopened_edge.src, reopened_edge.dst), (first, second));
    assert_index_entry(reopened, label, prop, &value, first);

    reopened_owned.close().unwrap();
}
