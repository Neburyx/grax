//! The owned snapshot read product observed through `Database` and the delivered read traits only:
//! failures are typed and return the lease and registry counts to what they were, and one held
//! product serves the database consumers and its cursors from one state.

use std::ops::Bound;

use grax_core::{EdgeId, LabelId, MemoryGovernor, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::{consistency_in, index_ddl_rows_in, CfId, Database, LogicalValue, WriteLimits};
use crate::kv::{
    owner::LeaseObservation,
    point::PointRead,
    traversal::{SnapshotDiagnostics, SnapshotTraversal, TraversalBound, TraversalBounds},
    write::WriteSession,
};
use crate::{
    tables, IndexReadProduct, SegmentOutcome, SnapshotRead, StorageError, TopologyReadProduct,
    TraversalScanProduct,
};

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

/// The ids the fixture allocates. Nodes and edges are numbered in creation order from zero.
struct Fixture {
    person: LabelId,
    age: PropKeyId,
    rank: PropKeyId,
    /// `(index id, generation)` of the two indexes: the first is built, the second is not.
    indexes: [(u32, u32); 2],
    jobs: [u32; 2],
}

fn int(value: i64) -> Value {
    Value::Int(value)
}

fn person_props(age: i64, rank: i64, age_key: PropKeyId, rank_key: PropKeyId) -> PropMap {
    PropMap::from([(age_key, int(age)), (rank_key, int(rank))])
}

fn drive_to_completion(db: &Database, job: u32) {
    let job = crate::prop_index::IndexJobId(job);
    loop {
        match db.run_index_job_segment(job, 100).unwrap() {
            SegmentOutcome::Progressed => {}
            SegmentOutcome::Completed => return,
            SegmentOutcome::NoOp => panic!("the job has nothing left to do before it completed"),
        }
    }
}

fn interned(db: &Database, f: impl FnOnce(&crate::WriteTxn<'_>)) {
    let w = db.begin_write().unwrap();
    f(&w);
    w.commit().unwrap();
}

/// Three Person nodes (ages 10, 20, 30), two KNOWS edges and a KNOWS self-loop; the age index built,
/// the rank index registered but not built.
fn state_a(db: &Database) -> Fixture {
    let (mut person, mut knows, mut age, mut rank) =
        (LabelId(0), RelTypeId(0), PropKeyId(0), PropKeyId(0));
    interned(db, |w| {
        person = w.intern_label("Person").unwrap();
        knows = w.intern_reltype("KNOWS").unwrap();
        age = w.intern_propkey("age").unwrap();
        rank = w.intern_propkey("rank").unwrap();
    });
    let nodes: Vec<NodeId> = (1..=3)
        .map(|i| {
            db.create_node(vec![person], person_props(10 * i, i, age, rank))
                .unwrap()
        })
        .collect();
    for (src, dst) in [(0, 1), (1, 2), (2, 2)] {
        db.create_edge(nodes[src], nodes[dst], knows, PropMap::new())
            .unwrap();
    }
    let first = db.create_index_named("Person", "age").unwrap();
    drive_to_completion(db, first.job_id.get());
    let second = db.create_index_named("Person", "rank").unwrap();
    let id = |r: &crate::prop_index::IndexRegistration| {
        (r.record.index_id.get(), r.record.generation.get())
    };
    Fixture {
        person,
        age,
        rank,
        indexes: [id(&first), id(&second)],
        jobs: [first.job_id.get(), second.job_id.get()],
    }
}

/// Two more Person nodes, LIKES edges, one changed age, the self-loop deleted, a new label and the
/// rank index built.
fn state_b(db: &Database, f: &Fixture) {
    let (age, rank) = (f.age, f.rank);
    let n4 = db
        .create_node(vec![f.person], person_props(40, 4, age, rank))
        .unwrap();
    db.create_node(vec![f.person], person_props(50, 5, age, rank))
        .unwrap();
    let mut likes = RelTypeId(0);
    interned(db, |w| likes = w.intern_reltype("LIKES").unwrap());
    db.create_edge(NodeId(0), NodeId(2), likes, PropMap::new())
        .unwrap();
    db.create_edge(n4, NodeId(0), likes, PropMap::new())
        .unwrap();
    db.set_node_prop(NodeId(0), age, int(15)).unwrap();
    db.delete_edge(EdgeId(2)).unwrap();
    interned(db, |w| {
        w.intern_label("Admin").unwrap();
    });
    drive_to_completion(db, f.jobs[1]);
}

fn drain<I: Iterator<Item = Result<T, StorageError>>, T>(cursor: I) -> Vec<T> {
    cursor.collect::<Result<Vec<_>, _>>().unwrap()
}

/// The bounds of the entries of the first index whose value lies in `low..=high`.
fn age_range(f: &Fixture, low: i64, high: i64) -> (Vec<u8>, Vec<u8>) {
    let (id, generation) = f.indexes[0];
    let key = |age: i64, node: u64| {
        tables::k_prop_index(
            id,
            generation,
            &crate::order_key::encode(&int(age)).unwrap(),
            node,
        )
    };
    (key(low, 0), key(high, u64::MAX))
}

/// Runs `call` and returns its result, asserting it opened exactly one lease.
fn opening_one_lease<T>(db: &Database, call: impl FnOnce() -> T) -> T {
    let before = db.lease_observation_for_test().leases_opened;
    let result = call();
    assert_eq!(db.lease_observation_for_test().leases_opened, before + 1);
    result
}

#[test]
fn the_index_ddl_listing_reads_through_one_product_it_opens_or_is_given() {
    let owned = owned_db("helper-index-ddl", WriteLimits::default());
    let db = owned.handle();
    let f = state_a(db);
    let held = db.snapshot_read().unwrap();
    state_b(db, &f);
    let fresh = db.snapshot_read().unwrap();
    let before = db.lease_observation_for_test();

    let in_held = index_ddl_rows_in(held.lease()).unwrap();
    let in_fresh = index_ddl_rows_in(fresh.lease()).unwrap();
    assert_eq!(
        db.lease_observation_for_test(),
        before,
        "the helper opens nothing"
    );
    assert_ne!(in_held, in_fresh, "the job row of the second index changed");
    assert_eq!(in_held.definitions, in_fresh.definitions);

    let public = opening_one_lease(db, || db.index_ddl_rows_for_test().unwrap());
    assert_eq!(public, in_fresh);

    drop((held, fresh));
    nothing_held(db);
    owned.close().unwrap();
}

#[test]
fn the_integrity_check_reads_one_product_it_opens_or_is_given() {
    let owned = owned_db("helper-integrity", WriteLimits::default());
    let db = owned.handle();
    let f = state_a(db);
    let held = db.snapshot_read().unwrap();
    state_b(db, &f);
    let fresh_before_corruption = db.snapshot_read().unwrap();
    let consistent = opening_one_lease(db, || db.verify_consistency_for_test());
    let before_helper = db.lease_observation_for_test();
    let from_helper = consistency_in(fresh_before_corruption.lease());
    assert_eq!(
        db.lease_observation_for_test(),
        before_helper,
        "the helper opens nothing"
    );
    assert!(consistent.is_ok() && from_helper.is_ok());
    {
        let w = db.begin_write().unwrap();
        w.session()
            .blind_put(
                CfId::Meta,
                LogicalValue::Utf8(tables::M_NODE_COUNT),
                LogicalValue::Bytes(&99u64.to_be_bytes()),
            )
            .unwrap();
        w.commit().unwrap();
    }
    let fresh = db.snapshot_read().unwrap();
    let before = db.lease_observation_for_test();
    assert_eq!(db.open_read_txn_count(), 3);

    consistency_in(held.lease()).unwrap();
    consistency_in(fresh_before_corruption.lease()).unwrap();
    assert!(matches!(
        consistency_in(fresh.lease()),
        Err(StorageError::Corrupt(_))
    ));
    assert_eq!(
        db.lease_observation_for_test(),
        before,
        "the helper opens nothing"
    );
    assert_eq!(db.open_read_txn_count(), 3);

    let public = opening_one_lease(db, || db.verify_consistency_for_test());
    assert!(matches!(public, Err(StorageError::Corrupt(_))));

    drop((held, fresh_before_corruption, fresh));
    nothing_held(db);
    owned.close().unwrap();
}

#[test]
fn cursors_from_one_product_share_its_state_and_release_in_order() {
    let owned = owned_db("one-product-cursors", WriteLimits::default());
    let db = owned.handle();
    let f = state_a(db);
    let held = db.snapshot_read().unwrap();
    let transaction = db.begin_read().unwrap();
    state_b(db, &f);
    let fresh = db.snapshot_read().unwrap();

    let (ages_low, ages_high) = (age_range(&f, 10, 12), age_range(&f, 20, 40));
    let range = |product: &SnapshotRead, (low, high): &(Vec<u8>, Vec<u8>)| {
        product
            .prop_index_cursor(Bound::Included(low), Bound::Included(high), None)
            .unwrap()
    };
    let person = f.person.get();
    // The current state, read from a product opened after the later commits.
    assert_eq!(
        drain(fresh.out_cursor(0, None, None).unwrap()),
        [(0, 1, 0), (3, 2, 1)]
    );
    assert_eq!(
        drain(fresh.in_cursor(2, None, None).unwrap()),
        [(1, 1, 0), (3, 0, 1)]
    );
    assert_eq!(
        drain(fresh.label_cursor(person, None).unwrap()),
        [0, 1, 2, 3, 4]
    );
    assert_eq!(
        drain(fresh.all_nodes_cursor(None).unwrap()),
        [0, 1, 2, 3, 4]
    );
    assert_eq!(drain(range(&fresh, &ages_low)), Vec::<u64>::new());
    assert_eq!(drain(range(&fresh, &ages_high)), [1, 2, 3]);

    let opened = db.lease_observation_for_test();
    assert_eq!((opened.live_leases, opened.engine_snapshots), (3, 3));
    assert_eq!(db.open_read_txn_count(), 3);
    let out = held.out_cursor(0, None, None).unwrap();
    let incoming = held.in_cursor(2, None, None).unwrap();
    let labelled = held.label_cursor(person, None).unwrap();
    let nodes = held.all_nodes_cursor(None).unwrap();
    let low = range(&held, &ages_low);
    let high = range(&held, &ages_high);
    assert_eq!(
        db.lease_observation_for_test(),
        opened,
        "cursors open no lease"
    );
    assert_eq!(db.open_read_txn_count(), 3);

    drop((held, transaction, fresh));
    let held_by_cursors = db.lease_observation_for_test();
    assert_eq!(
        (
            held_by_cursors.live_leases,
            held_by_cursors.engine_snapshots
        ),
        (1, 1)
    );
    assert_eq!(db.open_read_txn_count(), 1);

    // The state the held product was opened at, including the self-loop deleted since.
    assert_eq!(
        std::thread::spawn(move || drain(out)).join().unwrap(),
        [(0, 1, 0)]
    );
    assert_eq!(
        std::thread::spawn(move || drain(incoming)).join().unwrap(),
        [(1, 1, 0), (2, 2, 0)]
    );
    assert_eq!(
        std::thread::spawn(move || drain(labelled)).join().unwrap(),
        [0, 1, 2]
    );
    assert_eq!(
        std::thread::spawn(move || drain(nodes)).join().unwrap(),
        [0, 1, 2]
    );
    assert_eq!(std::thread::spawn(move || drain(low)).join().unwrap(), [0]);

    let last = db.lease_observation_for_test();
    assert_eq!((last.live_leases, last.engine_snapshots), (1, 1));
    assert_eq!(
        db.open_read_txn_count(),
        1,
        "the last cursor still holds the lease"
    );
    assert_eq!(
        std::thread::spawn(move || drain(high)).join().unwrap(),
        [1, 2]
    );

    nothing_held(db);
    assert_eq!(
        db.lease_observation_for_test().leases_opened,
        opened.leases_opened
    );
    owned.close().unwrap();
}
