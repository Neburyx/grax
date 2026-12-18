//! Failure paths of the owned snapshot read product, observed through `Database` and the delivered
//! read traits only: every failure is typed and returns the lease and registry counts to what
//! they were before it.

use std::ops::Bound;

use grax_core::{MemoryGovernor, NodeId, PropMap};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::{CfId, Database, LogicalValue, WriteLimits};
use crate::kv::{
    owner::LeaseObservation,
    point::PointRead,
    traversal::{SnapshotDiagnostics, SnapshotTraversal, TraversalBound, TraversalBounds},
    write::WriteSession,
};
use crate::{IndexReadProduct, StorageError, TopologyReadProduct, TraversalScanProduct};

fn owned_db(tag: &str, limits: WriteLimits) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        Database::create_with_limits(path, limits)
    })
    .unwrap()
}

/// Two nodes joined by one edge, so every cursor constructor has something to open.
fn populate(db: &Database) -> NodeId {
    let a = db.create_node(vec![], PropMap::new()).unwrap();
    let b = db.create_node(vec![], PropMap::new()).unwrap();
    let ty = db.begin_write().unwrap();
    let ty_id = ty.intern_reltype("KNOWS").unwrap();
    ty.commit().unwrap();
    db.create_edge(a, b, ty_id, PropMap::new()).unwrap();
    a
}

fn nothing_held(db: &Database) {
    assert_eq!(db.open_read_txn_count(), 0);
    let seen = db.lease_observation_for_test();
    assert_eq!(seen.live_leases, 0);
    assert_eq!(seen.engine_snapshots, 0);
}

#[test]
fn admission_refusal_at_the_cap_opens_no_lease_and_frees_on_release() {
    let limits = WriteLimits {
        max_open_read_txns: 2,
        ..WriteLimits::default()
    };
    let owned = owned_db("failure-admission-cap", limits);
    let db = owned.handle();

    let parent = db.snapshot_read().unwrap();
    let second = db.begin_read().unwrap();
    let held = db.lease_observation_for_test();
    assert_eq!(held.live_leases, 2);
    assert_eq!(held.engine_snapshots, 2);

    assert!(matches!(db.snapshot_read(), Err(StorageError::Busy { .. })));
    assert!(matches!(db.begin_read(), Err(StorageError::Busy { .. })));
    assert_eq!(
        db.lease_observation_for_test(),
        held,
        "a refusal happens before the engine is touched"
    );
    assert_eq!(db.open_read_txn_count(), 2);

    drop(second);
    assert_eq!(db.lease_observation_for_test().live_leases, 1);
    assert_eq!(db.open_read_txn_count(), 1);
    drop(parent);
    nothing_held(db);
    assert_eq!(db.lease_observation_for_test().leases_opened, 2);
    owned.close().unwrap();
}

/// Runs `failing` with one product held, then checks the hold is exactly what it was.
fn failing_beside_a_parent(
    tag: &str,
    failing: impl FnOnce(&Database, &crate::SnapshotRead, NodeId),
) {
    let owned = owned_db(tag, WriteLimits::default());
    let db = owned.handle();
    let node = populate(db);
    let parent = db.snapshot_read().unwrap();
    let held: LeaseObservation = db.lease_observation_for_test();
    assert_eq!(held.live_leases, 1);
    assert_eq!(held.engine_snapshots, 1);

    failing(db, &parent, node);

    assert_eq!(db.lease_observation_for_test(), held);
    assert_eq!(db.open_read_txn_count(), 1);
    drop(parent);
    nothing_held(db);
    owned.close().unwrap();
}

#[test]
fn unsupported_families_fail_typed_and_leave_the_parent_alone() {
    failing_beside_a_parent("failure-unsupported", |_, parent, _| {
        let lease = parent.lease();
        let traversal = lease.traverse(CfId::LabelFwd, TraversalBounds::UNBOUNDED);
        assert!(matches!(traversal, Err(StorageError::Codec(_))));
        assert!(matches!(
            lease.entry_count(CfId::LabelFwd),
            Err(StorageError::Codec(_))
        ));
        assert!(matches!(
            lease.family_stored_bytes(CfId::LabelFwd),
            Err(StorageError::Codec(_))
        ));
    });
}

#[test]
fn wrong_kind_bounds_and_keys_fail_typed_and_leave_the_parent_alone() {
    failing_beside_a_parent("failure-wrong-kind", |_, parent, node| {
        let lease = parent.lease();
        let wrong_bound = TraversalBounds {
            start: TraversalBound::Included(LogicalValue::Utf8("not an id")),
            end: TraversalBound::Unbounded,
        };
        assert!(matches!(
            lease.traverse(CfId::Nodes, wrong_bound),
            Err(StorageError::Codec(_))
        ));
        assert!(matches!(
            lease.point_get(CfId::Nodes, LogicalValue::Utf8("not an id")),
            Err(StorageError::Codec(_))
        ));
        let stored = std::cell::Cell::new(None);
        let refused = lease.inspect_point(CfId::Nodes, LogicalValue::U64(node.get()), |value| {
            stored.set(Some(value.is_some()));
            Err::<(), _>(StorageError::Io("from the closure".to_owned()))
        });
        assert_eq!(
            stored.get(),
            Some(true),
            "the closure saw the stored record"
        );
        assert!(matches!(&refused, Err(StorageError::Io(text)) if text == "from the closure"));
    });
}

#[test]
fn a_stored_record_that_cannot_be_decoded_is_a_typed_error_and_leaks_nothing() {
    let owned = owned_db("failure-undecodable-record", WriteLimits::default());
    let db = owned.handle();
    let node = populate(db);
    {
        let w = db.begin_write().unwrap();
        w.session()
            .blind_put(
                CfId::Nodes,
                LogicalValue::U64(node.get()),
                LogicalValue::Bytes(b"\xff\xff\xff not a node record"),
            )
            .unwrap();
        w.commit().unwrap();
    }
    let parent = db.snapshot_read().unwrap();
    let held = db.lease_observation_for_test();
    assert_eq!((held.live_leases, held.engine_snapshots), (1, 1));
    assert_eq!(db.open_read_txn_count(), 1);

    let result = parent.node(node, db.database_id());
    assert!(matches!(result, Err(StorageError::Codec(_))), "{result:?}");

    assert_eq!(db.lease_observation_for_test(), held);
    assert_eq!(db.open_read_txn_count(), 1);
    drop(parent);
    nothing_held(db);
    owned.close().unwrap();
}

#[test]
fn a_refused_cursor_reservation_in_each_constructor_releases_its_traversal() {
    failing_beside_a_parent("failure-cursor-reservation", |_, parent, _| {
        let refusing = MemoryGovernor::new(0);
        let governor = Some(&refusing);
        let unbounded = (Bound::Unbounded, Bound::Unbounded);
        let refusals = [
            parent.label_cursor(1, governor).err(),
            parent
                .prop_index_cursor(unbounded.0, unbounded.1, governor)
                .err(),
            parent.out_cursor(1, None, governor).err(),
            parent.in_cursor(1, None, governor).err(),
            parent.all_nodes_cursor(governor).err(),
        ];
        for refusal in refusals {
            assert!(
                matches!(refusal, Some(StorageError::Resource(_))),
                "{refusal:?}"
            );
        }
        assert_eq!(refusing.in_use(), 0);
    });
}
