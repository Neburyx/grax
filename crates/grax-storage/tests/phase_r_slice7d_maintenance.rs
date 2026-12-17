use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use grax_core::{LabelId, PropKeyId, PropMap, RelTypeId, Value};
use grax_storage::{
    order_key, tables, Database, IndexReadProduct, IndexScheduler, IndexState,
    LifecycleMeasurements, MaintenanceOutcome, MeasurementAvailability, SegmentOutcome,
    StorageError, TraversalScanProduct,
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
    let maintain: fn(&mut Database) -> Result<MaintenanceOutcome, StorageError> =
        Database::maintain;
    let _ = compact;
    let _ = maintain;
}

/// The figures of a database that maintenance has not touched: redb has no live-data or file-count
/// figure, RocksDB has both and no table file yet. Neither reports WAL bytes.
fn assert_measurements_before_maintenance(measurements: &LifecycleMeasurements) {
    #[cfg(feature = "backend-redb")]
    let live_and_files = MeasurementAvailability::Unavailable;
    #[cfg(feature = "backend-rocksdb")]
    let live_and_files = MeasurementAvailability::Available(0);
    assert_eq!(measurements.backend_live_bytes, live_and_files);
    assert_eq!(measurements.wal_bytes, MeasurementAvailability::Unavailable);
    assert_eq!(measurements.store_file_count, live_and_files);
}

fn assert_measurements_after_maintenance(measurements: &LifecycleMeasurements) {
    #[cfg(feature = "backend-redb")]
    assert_measurements_before_maintenance(measurements);
    #[cfg(feature = "backend-rocksdb")]
    {
        assert!(matches!(
            measurements.backend_live_bytes,
            MeasurementAvailability::Available(bytes) if bytes > 0
        ));
        assert_eq!(measurements.wal_bytes, MeasurementAvailability::Unavailable);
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

    #[cfg(feature = "backend-redb")]
    assert_eq!(
        db.maintain().unwrap(),
        MaintenanceOutcome::AlreadyAtFixedPoint
    );
    // Releasing a measurement's snapshot can leave one more round of work, so the fixed point is
    // allowed three calls in all, the first above included.
    #[cfg(feature = "backend-rocksdb")]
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
    #[cfg(feature = "backend-rocksdb")]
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
