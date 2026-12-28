//! The owned snapshot read product observed through `Database` and the delivered read traits only:
//! failures are typed and return the lease and registry counts to what they were, and one held
//! product serves the database consumers and its cursors from one state.

use std::{
    mem::size_of,
    ops::Bound,
    time::{Duration, Instant},
};

use grax_core::{EdgeId, LabelId, MemoryGovernor, NodeId, PropKeyId, PropMap, RelTypeId, Value};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

use super::{
    any_catalog_row_in_state, consistency_in, due_index_jobs_in, index_ddl_rows_in,
    terminal_index_job_count, CfId, Database, DictKind, LogicalValue, MeasurementAvailability,
    MemoryOwner, Reservation, SnapshotLease, WriteLimits,
};
use crate::kv::{
    batch::MutationBatch,
    owner::LeaseObservation,
    point::{PointRead, ValueGuard},
    traversal::{
        OwnedTraversal, SnapshotDiagnostics, SnapshotTraversal, TraversalBound, TraversalBounds,
    },
    write::WriteSession,
};
use crate::{
    prop_index::IndexState, tables, AdjShare, GraphStats, IndexReadProduct, RefCatalog,
    SegmentOutcome, SnapshotRead, StorageError, StoreGraphStats, TopologyReadProduct,
    TraversalScanProduct,
};
use crate::{Catalog, QueryReadProduct};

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
#[derive(Clone)]
struct Fixture {
    person: LabelId,
    knows: RelTypeId,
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
        knows,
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

fn rows(lease: &SnapshotLease, family: CfId) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut cursor = lease.traverse(family, TraversalBounds::UNBOUNDED).unwrap();
    let mut out = Vec::new();
    while let Some(entry) = cursor.next_entry().unwrap() {
        out.push((entry.key().to_vec(), entry.value().to_vec()));
    }
    out
}

fn dictionary(product: &SnapshotRead, kind: DictKind, names: &[&str]) -> String {
    format!(
        "{:?}",
        names
            .iter()
            .map(|name| product.dict_id_raw(kind, name).unwrap())
            .collect::<Vec<_>>()
    )
}

/// What one family contributes to the observation: its rows and count where the lease reads them,
/// else the product accessors that read it.
fn family_name(family: CfId) -> &'static str {
    family.descriptor().name
}

fn family_digest(product: &SnapshotRead, f: &Fixture, family: CfId) -> String {
    let lease = product.lease();
    match family {
        CfId::LabelFwd => dictionary(product, DictKind::Label, &["Person", "Admin"]),
        CfId::ReltypeFwd => dictionary(product, DictKind::RelType, &["KNOWS", "LIKES"]),
        CfId::PropkeyFwd => dictionary(product, DictKind::PropKey, &["age", "rank"]),
        CfId::StatLabelCount => {
            // Only labels with nodes have a row, so the interned but unused label adds none.
            assert_eq!(lease.entry_count(family).unwrap(), 1);
            let admin = product.dict_id_raw(DictKind::Label, "Admin").unwrap();
            format!(
                "{:?}",
                [Some(f.person.get()), admin]
                    .map(|id| id.map(|id| product.label_cardinality(LabelId(id)).unwrap()))
            )
        }
        CfId::IndexNextGeneration => format!(
            "{:?}",
            f.indexes.map(|(id, _)| lease
                .point_get(family, LogicalValue::U32(id))
                .unwrap()
                .map(|guard| guard.as_bytes().to_vec()))
        ),
        CfId::StatIndexEntryCount | CfId::StatIndexDistinctCount => format!(
            "{:?}",
            f.indexes
                .map(|(id, generation)| if family == CfId::StatIndexEntryCount {
                    product.index_entry_count(id, generation).unwrap()
                } else {
                    product.index_distinct_count(id, generation).unwrap()
                })
        ),
        _ => {
            let stored = rows(lease, family);
            // Five families can be traversed but not counted; the other thirteen must agree.
            let uncountable = [
                CfId::StatIndexValueCount,
                CfId::Meta,
                CfId::PropIndex,
                CfId::IndexCatalog,
                CfId::IndexJobs,
            ];
            if uncountable.contains(&family) {
                assert!(matches!(
                    lease.entry_count(family),
                    Err(StorageError::Codec(_))
                ));
            } else {
                assert_eq!(
                    stored.len() as u64,
                    lease.entry_count(family).unwrap(),
                    "{family:?}"
                );
            }
            format!("{stored:?}")
        }
    }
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

type Observed = Vec<(&'static str, String)>;

fn put(out: &mut Observed, name: &'static str, shown: impl std::fmt::Debug) {
    out.push((name, format!("{shown:?}")));
}

fn value<'a>(observed: &'a Observed, name: &str) -> &'a str {
    &observed.iter().find(|(n, _)| *n == name).unwrap().1
}

/// A node reduced to comparable fields: hydrated values have no equality of their own.
/// `(id, label ids, (property key, shown value) pairs)`.
type NodeFields = (u64, Vec<u32>, Vec<(u32, String)>);

fn node_fields(node: Option<crate::NodeSnapshot>) -> Option<NodeFields> {
    node.map(|n| {
        let labels = n.labels.iter().map(|l| l.get()).collect();
        let props = n
            .props
            .iter()
            .map(|(k, v)| (k.get(), format!("{v:?}")))
            .collect();
        (n.id.get(), labels, props)
    })
}

fn edge_fields(edge: Option<crate::EdgeSnapshot>) -> Option<(u64, u32, u64, u64)> {
    edge.map(|e| {
        assert!(
            e.props.is_empty(),
            "the fixture's edges carry no properties"
        );
        (e.id.get(), e.ty.get(), e.src.get(), e.dst.get())
    })
}

/// Everything the product and the database consumers report about one held product. It opens
/// nothing, and asserts so: the lease counts and the registry are the same when it returns.
fn observe(db: &Database, product: &SnapshotRead, f: &Fixture) -> Observed {
    let (leases, registered) = (db.lease_observation_for_test(), db.open_read_txn_count());
    let mut out: Observed = Vec::new();
    let lease = product.lease();
    let id = db.database_id();
    assert_eq!(lease.commit_seq(), product.commit_seq().unwrap());
    put(&mut out, "commit_seq", lease.commit_seq());
    for family in CfId::ALL {
        out.push((family_name(family), family_digest(product, f, family)));
    }
    let stats = StoreGraphStats::new(product);
    let likes = RefCatalog::new(product).reltype_id("LIKES").unwrap();
    assert_eq!(
        product.node_count().unwrap(),
        lease.entry_count(CfId::Nodes).unwrap()
    );
    assert_eq!(
        product.edge_count().unwrap(),
        lease.entry_count(CfId::Edges).unwrap()
    );
    assert_eq!(
        product.avg_degree(None).unwrap(),
        stats.avg_degree(None).unwrap()
    );
    put(
        &mut out,
        "node 0",
        node_fields(product.node(NodeId(0), id).unwrap()),
    );
    put(
        &mut out,
        "node 3",
        node_fields(product.node(NodeId(3), id).unwrap()),
    );
    put(
        &mut out,
        "edge 2",
        edge_fields(product.edge(EdgeId(2), id).unwrap()),
    );
    put(
        &mut out,
        "edge 3",
        edge_fields(product.edge(EdgeId(3), id).unwrap()),
    );
    for n in [0, 3] {
        let bytes = QueryReadProduct::peek_node_extra_bytes(product, NodeId(n), id).unwrap();
        put(
            &mut out,
            if n == 0 {
                "node 0 extra"
            } else {
                "node 3 extra"
            },
            bytes,
        );
    }
    for e in [2, 3] {
        let bytes = QueryReadProduct::peek_edge_extra_bytes(product, EdgeId(e), id).unwrap();
        put(
            &mut out,
            if e == 2 {
                "edge 2 extra"
            } else {
                "edge 3 extra"
            },
            bytes,
        );
    }
    put(&mut out, "node_count", stats.node_count().unwrap());
    put(&mut out, "edge_count", product.edge_count().unwrap());
    put(
        &mut out,
        "person",
        stats.label_cardinality(f.person).unwrap(),
    );
    put(&mut out, "knows", stats.reltype_count(f.knows).unwrap());
    put(&mut out, "likes id", likes);
    put(
        &mut out,
        "likes",
        likes.map_or(0, |ty| stats.reltype_count(ty).unwrap()),
    );
    put(&mut out, "avg_degree", stats.avg_degree(None).unwrap());
    put(
        &mut out,
        "max_degree",
        stats.max_degree_upper_bound().unwrap(),
    );
    put(
        &mut out,
        "admin",
        product.dict_id_raw(DictKind::Label, "Admin").unwrap(),
    );
    put(
        &mut out,
        "label 1",
        product.dict_name_raw(DictKind::Label, 1).unwrap(),
    );
    put(
        &mut out,
        "reltype 1",
        product.dict_name_raw(DictKind::RelType, 1).unwrap(),
    );
    put(
        &mut out,
        "topology",
        (
            product.degree(0, 0, None).unwrap(),
            product.self_loop_degree(2, None).unwrap(),
            product.pair(0, 2, None, true).unwrap(),
        ),
    );
    let definition = |prop: PropKeyId| {
        product
            .index_definition(f.person.get(), prop.get())
            .unwrap()
    };
    put(
        &mut out,
        "definition",
        [definition(f.age), definition(f.rank)],
    );
    let states: Vec<_> = f
        .indexes
        .iter()
        .map(|&(index, generation)| {
            product
                .index_catalog(index, generation)
                .unwrap()
                .map(|r| r.state)
        })
        .collect();
    put(&mut out, "catalog states", states);
    let statuses: Vec<_> = f
        .jobs
        .iter()
        .map(|&job| product.index_job(job).unwrap().map(|j| j.status))
        .collect();
    put(&mut out, "job statuses", statuses);
    let mut reservation: Reservation = db.governor().try_reserve(MemoryOwner::Query, 0).unwrap();
    let definitions = product.list_index_definitions(&mut reservation).unwrap();
    put(
        &mut out,
        "definitions",
        definitions
            .iter()
            .map(|d| (d.prop.get(), d.state))
            .collect::<Vec<_>>(),
    );
    put(
        &mut out,
        "labels",
        product.list_labels(&mut reservation).unwrap(),
    );
    put(
        &mut out,
        "reltypes",
        product.list_relationship_types(&mut reservation).unwrap(),
    );
    put(
        &mut out,
        "propkeys",
        product.list_property_keys(&mut reservation).unwrap(),
    );
    let projection = product
        .index_job_projection(f.jobs[1], &mut reservation)
        .unwrap();
    put(
        &mut out,
        "projection",
        projection.map(|p| (p.label_name, p.property_name, p.record.status)),
    );
    put(&mut out, "due", due_index_jobs_in(lease).unwrap());
    put(&mut out, "ddl", index_ddl_rows_in(lease).unwrap());
    put(
        &mut out,
        "terminal jobs",
        terminal_index_job_count(lease, None).unwrap(),
    );
    put(
        &mut out,
        "building",
        any_catalog_row_in_state(lease, IndexState::Building, None).unwrap(),
    );
    put(
        &mut out,
        "space",
        Database::logical_space_report(lease).unwrap(),
    );
    put(&mut out, "consistency", consistency_in(lease));
    put(
        &mut out,
        "label cursor",
        drain(product.label_cursor(f.person.get(), None).unwrap()),
    );
    put(
        &mut out,
        "out cursor",
        drain(product.out_cursor(0, None, None).unwrap()),
    );
    put(
        &mut out,
        "in cursor",
        drain(product.in_cursor(2, None, None).unwrap()),
    );
    put(
        &mut out,
        "node cursor",
        drain(product.all_nodes_cursor(None).unwrap()),
    );
    for (name, (low, high)) in [
        ("ages 10-12", age_range(f, 10, 12)),
        ("ages 20-40", age_range(f, 20, 40)),
    ] {
        let cursor = product.prop_index_cursor(Bound::Included(&low), Bound::Included(&high), None);
        put(&mut out, name, drain(cursor.unwrap()));
    }
    assert_eq!(
        db.lease_observation_for_test(),
        leases,
        "an observation opens no lease"
    );
    assert_eq!(db.open_read_txn_count(), registered);
    out
}

const CHANGED: [CfId; 21] = [
    CfId::Meta,
    CfId::Nodes,
    CfId::Edges,
    CfId::LabelFwd,
    CfId::LabelRev,
    CfId::ReltypeFwd,
    CfId::ReltypeRev,
    CfId::OutAdj,
    CfId::InAdj,
    CfId::OutPair,
    CfId::LabelIndex,
    CfId::Degree,
    CfId::StatLabelCount,
    CfId::StatReltypeCount,
    CfId::SelfLoopDegree,
    CfId::IndexCatalog,
    CfId::PropIndex,
    CfId::StatIndexEntryCount,
    CfId::StatIndexDistinctCount,
    CfId::IndexJobs,
    CfId::StatIndexValueCount,
];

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

#[test]
fn every_consumer_reads_the_one_state_of_a_held_product() {
    let owned = owned_db("one-product-state", WriteLimits::default());
    let db = owned.handle();
    let f = state_a(db);

    // The product outlives the scope that created it, and is the one moved to the worker below.
    let held = {
        let creator = db.clone();
        creator.snapshot_read().unwrap()
    };
    let transaction = db.begin_read().unwrap();
    let before = observe(db, &held, &f);
    assert_eq!(observe(db, transaction.snapshot().unwrap(), &f), before);

    state_b(db, &f);
    let fresh = db.snapshot_read().unwrap();
    assert_eq!(db.lease_observation_for_test().live_leases, 3);
    assert_eq!(db.open_read_txn_count(), 3);
    assert_eq!(observe(db, &held, &f), before);
    assert_eq!(observe(db, transaction.snapshot().unwrap(), &f), before);
    let on_a_worker = {
        let (db, f) = (db.clone(), f.clone());
        std::thread::spawn(move || (observe(&db, &held, &f), held))
    };
    let (seen, held) = on_a_worker.join().unwrap();
    assert_eq!(seen, before);

    let after = observe(db, &fresh, &f);
    for family in CfId::ALL {
        let name = family_name(family);
        assert_eq!(
            value(&before, name) != value(&after, name),
            CHANGED.contains(&family),
            "{name}"
        );
    }
    let sequence = |observed: &Observed| value(observed, "commit_seq").parse::<u64>().unwrap();
    assert_eq!(transaction.commit_seq(), sequence(&before));
    assert!(sequence(&after) > sequence(&before));
    for (name, from, to) in pins(&f) {
        assert_eq!(
            (value(&before, name), value(&after, name)),
            (&*from, &*to),
            "{name}"
        );
    }

    drop((held, transaction, fresh));
    nothing_held(db);
    owned.close().unwrap();
}

#[test]
fn due_jobs_are_read_through_one_product_while_due_and_after_completion() {
    let owned = owned_db("helper-due-jobs", WriteLimits::default());
    let db = owned.handle();
    let f = state_a(db);
    let check = |expected: Vec<crate::prop_index::IndexJobId>| {
        let fresh = db.snapshot_read().unwrap();
        let before = db.lease_observation_for_test();
        assert_eq!(due_index_jobs_in(fresh.lease()).unwrap(), expected);
        assert_eq!(
            db.lease_observation_for_test(),
            before,
            "the helper opens nothing"
        );
        assert_eq!(
            opening_one_lease(db, || db.due_index_jobs().unwrap()),
            expected
        );
    };
    check(vec![crate::prop_index::IndexJobId(f.jobs[1])]);
    drive_to_completion(db, f.jobs[1]);
    check(Vec::new());
    nothing_held(db);
    owned.close().unwrap();
}

#[test]
fn lifecycle_measurements_read_the_logical_report_through_one_lease() {
    let owned = owned_db("helper-lifecycle", WriteLimits::default());
    let db = owned.handle();
    let f = state_a(db);
    state_b(db, &f);
    let measured = opening_one_lease(db, || db.lifecycle_measurements().unwrap());
    let fresh = db.snapshot_read().unwrap();
    let before = db.lease_observation_for_test();
    let logical = Database::logical_space_report(fresh.lease()).unwrap();
    assert_eq!(
        db.lease_observation_for_test(),
        before,
        "the helper opens nothing"
    );
    assert_eq!(measured.logical, logical);
    assert!(matches!(
        measured.backend_stored_bytes,
        MeasurementAvailability::Available(_)
    ));
    assert!(matches!(
        measured.backend_live_bytes,
        MeasurementAvailability::Available(_)
    ));
    assert!(matches!(
        measured.store_file_count,
        MeasurementAvailability::Available(_)
    ));
    assert!(matches!(
        measured.wal_bytes,
        MeasurementAvailability::Available(_)
    ));

    drop(fresh);
    nothing_held(db);
    owned.close().unwrap();
}

/// What each reading reports in the held state and in the current one: `(name, before, after)`.
#[rustfmt::skip]
fn pins(f: &Fixture) -> Vec<(&'static str, String, String)> {
    let due = format!("[IndexJobId({})]", f.jobs[1]);
    let table = [
        ("node 0", r#"Some((0, [0], [(0, "Int(10)"), (1, "Int(1)")]))"#, r#"Some((0, [0], [(0, "Int(15)"), (1, "Int(1)")]))"#),
        ("node 3", "None", r#"Some((3, [0], [(0, "Int(40)"), (1, "Int(4)")]))"#),
        ("edge 2", "Some((2, 0, 2, 2))", "None"),
        ("edge 3", "None", "Some((3, 1, 0, 2))"),
        ("edge 2 extra", "Some(0)", "None"),
        ("edge 3 extra", "None", "Some(0)"),
        ("node_count", "3", "5"),
        ("edge_count", "3", "4"),
        ("person", "3", "5"),
        ("knows", "3", "2"),
        ("likes", "0", "2"),
        ("likes id", "None", "Some(RelTypeId(1))"),
        ("definition", "[Some((IndexId(0), Generation(0))), Some((IndexId(1), Generation(0)))]", "[Some((IndexId(0), Generation(0))), Some((IndexId(1), Generation(0)))]"),
        ("index_next_generation", "[Some([0, 0, 0, 1]), Some([0, 0, 0, 1])]", "[Some([0, 0, 0, 1]), Some([0, 0, 0, 1])]"),
        ("space", "SpaceReport { node_records: 51, edge_records: 36, b_adjacency: 168, e_pair_index: 84, degree_counters: 125, label_index: 36, stats_meta: 330, prop_index: 168 }", "SpaceReport { node_records: 85, edge_records: 48, b_adjacency: 224, e_pair_index: 112, degree_counters: 168, label_index: 60, stats_meta: 342, prop_index: 560 }"),
        ("avg_degree", "1.0", "0.8"),
        ("max_degree", "6", "10"),
        ("admin", "None", "Some(1)"),
        ("label 1", "None", r#"Some("Admin")"#),
        ("reltype 1", "None", r#"Some("LIKES")"#),
        ("topology", "(1, 1, [])", "(2, 0, [(3, 1)])"),
        ("stat_label_count", "[Some(3), None]", "[Some(5), Some(0)]"),
        ("stat_index_entry_count", "[3, 0]", "[5, 5]"),
        ("stat_index_distinct_count", "[3, 0]", "[5, 5]"),
        ("catalog states", "[Some(Online), Some(Building)]", "[Some(Online), Some(Online)]"),
        ("job statuses", "[Some(Online), Some(Building)]", "[Some(Online), Some(Online)]"),
        ("definitions", "[(0, Online), (1, Building)]", "[(0, Online), (1, Online)]"),
        ("labels", r#"["Person"]"#, r#"["Person", "Admin"]"#),
        ("reltypes", r#"["KNOWS"]"#, r#"["KNOWS", "LIKES"]"#),
        ("propkeys", r#"["age", "rank"]"#, r#"["age", "rank"]"#),
        ("projection", r#"Some(("Person", "rank", Building))"#, r#"Some(("Person", "rank", Online))"#),
        ("terminal jobs", "1", "2"),
        ("building", "true", "false"),
        ("consistency", "Ok(())", "Ok(())"),
        ("label cursor", "[0, 1, 2]", "[0, 1, 2, 3, 4]"),
        ("out cursor", "[(0, 1, 0)]", "[(0, 1, 0), (3, 2, 1)]"),
        ("in cursor", "[(1, 1, 0), (2, 2, 0)]", "[(1, 1, 0), (3, 0, 1)]"),
        ("node cursor", "[0, 1, 2]", "[0, 1, 2, 3, 4]"),
        ("ages 10-12", "[0]", "[]"),
        ("ages 20-40", "[1, 2]", "[1, 2, 3]"),
    ];
    let mut out: Vec<_> = table
        .map(|(name, before, after)| (name, before.to_owned(), after.to_owned()))
        .into();
    // Label slots plus a key and a value slot for each of the two properties; integers add nothing.
    let node = size_of::<LabelId>() + 2 * (size_of::<PropKeyId>() + size_of::<Value>());
    out.push(("node 0 extra", format!("Some({node})"), format!("Some({node})")));
    out.push(("node 3 extra", "None".to_owned(), format!("Some({node})")));
    // The definitions and the first job row stay put; only the second index's job row changes.
    let ddl = |second: &str| format!("IndexDdlRowsForTest {{ definitions: [([0, 0, 0, 0, 0, 0, 0, 0], [0, 0, 0, 0, 0, 0, 0, 0]), ([0, 0, 0, 0, 0, 0, 0, 1], [0, 0, 0, 1, 0, 0, 0, 0])], jobs: [(0, [0, 0, 0, 0, 0, 1, 0, 1, 2]), (1, {second})] }}");
    out.push(("ddl", ddl("[0, 1, 0, 0, 1, 0, 0, 0]"), ddl("[0, 1, 0, 0, 1, 1, 0, 1, 4]")));
    out.push(("due", due, "[]".to_owned()));
    out
}

type Row = (CfId, Vec<u8>, Vec<u8>);

fn order_key(value: Value) -> Vec<u8> {
    crate::order_key::encode(&value).unwrap()
}

fn counter(value: u64) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}

fn with_key_len(key: &[u8], len: usize) -> Vec<u8> {
    let mut out = key.to_vec();
    out.resize(len, 0);
    out
}

/// A database holding one real edge whose store also holds `rows`, written behind the product so
/// the neutral writers cannot refuse a malformed key.
fn planted_db(tag: &str, rows: &[Row]) -> OwnedTemporaryDatabase<Database> {
    let authority = TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
    OwnedTemporaryDatabase::create(&authority, |path| {
        let db = Database::create_with_limits(path, WriteLimits::default())?;
        populate(&db);
        drop(db);
        crate::kv::plant_rows_for_test(path, rows);
        Database::open_with_limits(path, WriteLimits::default())
    })
    .unwrap()
}

/// The error is read while the cursor is still held: whether a failed cursor releases early is not
/// part of what these tests pin.
macro_rules! cursor_fails_after {
    ($db:expr, $ok_before:expr, |$parent:ident| $open:expr) => {{
        let db: &Database = $db;
        let $parent = db.snapshot_read().unwrap();
        let mut cursor = $open.unwrap();
        let ok_before: usize = $ok_before;
        for _ in 0..ok_before {
            let entry = cursor.next();
            assert!(matches!(entry, Some(Ok(_))), "{entry:?}");
        }
        let hit = cursor.next();
        assert!(matches!(hit, Some(Err(StorageError::Codec(_)))), "{hit:?}");
        drop(cursor);
        drop($parent);
        nothing_held(db);
    }};
}

macro_rules! scalar_fails {
    ($db:expr, |$parent:ident| $call:expr) => {{
        let db: &Database = $db;
        let $parent = db.snapshot_read().unwrap();
        let result = $call;
        assert!(matches!(result, Err(StorageError::Codec(_))), "{result:?}");
        drop($parent);
        nothing_held(db);
    }};
}

#[test]
fn malformed_adjacency_keys_and_values_are_decode_errors_in_both_directions() {
    let valid_key = tables::k_out(1000, 1, 99);
    let faults: [(Vec<u8>, Vec<u8>, usize); 4] = [
        (tables::k_out(1000, 1, 5)[..19].to_vec(), counter(7), 0),
        (tables::k_out(1000, 1, 5)[..13].to_vec(), counter(7), 0),
        (with_key_len(&tables::k_out(1000, 1, 12), 21), counter(7), 0),
        (tables::k_out(1000, 1, 5).to_vec(), vec![0; 7], 0),
    ];
    for (family, tag) in [(CfId::OutAdj, "out"), (CfId::InAdj, "in")] {
        for (index, (key, value, ok_before)) in faults.iter().enumerate() {
            let rows = [
                (family, key.clone(), value.clone()),
                (family, valid_key.to_vec(), counter(2)),
            ];
            let owned = planted_db(&format!("malformed-adjacency-{tag}-{index}"), &rows);
            let db = owned.handle();
            let ok_before = *ok_before;
            if family == CfId::OutAdj {
                cursor_fails_after!(db, ok_before, |parent| parent.out_cursor(1000, None, None));
            } else {
                cursor_fails_after!(db, ok_before, |parent| parent.in_cursor(1000, None, None));
            }
            owned.close().unwrap();
        }
    }
}

#[test]
fn malformed_label_keys_are_decode_errors() {
    let valid = tables::k_label(999, u64::MAX).to_vec();
    for (index, (key, ok_before)) in [
        (tables::k_label(999, 1 << 56 | 5)[..11].to_vec(), 0),
        (tables::k_label(999, 1 << 56 | 5)[..6].to_vec(), 0),
        (with_key_len(&tables::k_label(999, 12), 13), 0),
    ]
    .into_iter()
    .enumerate()
    {
        let rows = [
            (CfId::LabelIndex, key, Vec::new()),
            (CfId::LabelIndex, valid.clone(), Vec::new()),
        ];
        let owned = planted_db(&format!("malformed-label-{index}"), &rows);
        let db = owned.handle();
        cursor_fails_after!(db, ok_before, |parent| parent.label_cursor(999, None));
        owned.close().unwrap();
    }
}

#[test]
fn malformed_node_keys_are_decode_errors() {
    for (index, (key, ok_before)) in [(vec![0u8; 7], 0), (vec![0u8; 9], 1)]
        .into_iter()
        .enumerate()
    {
        let owned = planted_db(
            &format!("malformed-node-{index}"),
            &[(CfId::Nodes, key, vec![0xAB; 8])],
        );
        let db = owned.handle();
        cursor_fails_after!(db, ok_before, |parent| parent.all_nodes_cursor(None));
        owned.close().unwrap();
    }
}

#[test]
fn property_index_keys_shorter_than_their_fixed_parts_are_decode_errors() {
    for len in [0usize, 7, 8, 16, 17] {
        let rows = [
            (CfId::PropIndex, vec![0u8; len], Vec::new()),
            (
                CfId::PropIndex,
                tables::k_prop_index(1, 1, &order_key(Value::Bool(true)), 7),
                Vec::new(),
            ),
        ];
        let owned = planted_db(&format!("malformed-prop-index-{len}"), &rows);
        let db = owned.handle();
        cursor_fails_after!(db, 0, |parent| {
            parent.prop_index_cursor(Bound::Unbounded, Bound::Unbounded, None)
        });
        owned.close().unwrap();
    }
}

#[test]
fn property_index_keys_of_the_shortest_length_and_longer_decode() {
    let mut keyed = [
        (
            tables::k_prop_index(0, 0, &order_key(Value::Bool(false)), 3),
            3u64,
        ),
        (
            tables::k_prop_index(0, 0, &order_key(Value::Int(42)), 42),
            42,
        ),
        (
            tables::k_prop_index(0, 0, &order_key(Value::Str("a longer key".into())), 77),
            77,
        ),
    ];
    assert_eq!(keyed[0].0.len(), 18);
    let rows: Vec<Row> = keyed
        .iter()
        .map(|(key, _)| (CfId::PropIndex, key.clone(), Vec::new()))
        .collect();
    keyed.sort();
    let expected: Vec<u64> = keyed.iter().map(|(_, node)| *node).collect();
    let owned = planted_db("valid-prop-index-lengths", &rows);
    let db = owned.handle();
    let parent = db.snapshot_read().unwrap();
    let scan = |lo, hi| {
        parent
            .prop_index_cursor(lo, hi, None)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    assert_eq!(scan(Bound::Unbounded, Bound::Unbounded), expected);
    let (lo, hi) = ([0u8; 4], [0u8, 0, 0, 1]);
    assert_eq!(
        scan(Bound::Included(&lo[..]), Bound::Excluded(&hi[..])),
        expected
    );
    drop(parent);
    nothing_held(db);
    owned.close().unwrap();
}

#[test]
fn malformed_pair_keys_are_decode_errors_in_both_directions() {
    let valid = tables::k_pair(1000, 2000, 1, 99).to_vec();
    for (index, key) in [
        tables::k_pair(1000, 2000, 1, 5)[..27].to_vec(),
        with_key_len(&tables::k_pair(1000, 2000, 1, 12), 29),
    ]
    .into_iter()
    .enumerate()
    {
        let rows = [
            (CfId::OutPair, key, Vec::new()),
            (CfId::OutPair, valid.clone(), Vec::new()),
        ];
        let owned = planted_db(&format!("malformed-pair-{index}"), &rows);
        let db = owned.handle();
        scalar_fails!(db, |parent| parent.pair(1000, 2000, None, true));
        scalar_fails!(db, |parent| parent.pair(2000, 1000, None, false));
        owned.close().unwrap();
    }
}

#[test]
fn malformed_index_definition_keys_are_decode_errors() {
    for (index, key) in [vec![1u8; 7], vec![1u8; 9]].into_iter().enumerate() {
        let rows = [
            (CfId::IndexByDefinition, key, vec![0; 8]),
            (CfId::IndexByDefinition, vec![2u8; 8], vec![0; 8]),
        ];
        let owned = planted_db(&format!("malformed-index-definition-{index}"), &rows);
        let db = owned.handle();
        scalar_fails!(db, |parent| {
            let mut reservation = db.governor().try_reserve(MemoryOwner::Query, 0).unwrap();
            parent.list_index_definitions(&mut reservation)
        });
        owned.close().unwrap();
    }
}

#[test]
fn malformed_degree_keys_are_decode_errors_in_the_integrity_check_and_the_untyped_sums() {
    let valid = tables::k_degree(1000, 0, u32::MAX).to_vec();
    for (index, key) in [
        tables::k_degree(1000, 0, 5)[..8].to_vec(),
        tables::k_degree(1000, 0, 1 << 24 | 5)[..12].to_vec(),
        with_key_len(&tables::k_degree(1000, 0, 12), 14),
    ]
    .into_iter()
    .enumerate()
    {
        let rows = [
            (CfId::Degree, key, counter(1)),
            (CfId::Degree, valid.clone(), counter(1)),
        ];
        let owned = planted_db(&format!("malformed-degree-{index}"), &rows);
        let db = owned.handle();
        let checked = db.verify_consistency_for_test();
        assert!(
            matches!(checked, Err(StorageError::Codec(_))),
            "{checked:?}"
        );
        nothing_held(db);
        if index > 0 {
            scalar_fails!(db, |parent| parent.degree(1000, 0, None));
        }
        owned.close().unwrap();
    }
}

#[test]
fn malformed_self_loop_degree_keys_are_decode_errors_in_the_untyped_sum() {
    let valid = tables::k_node_ty(1000, u32::MAX).to_vec();
    for (index, key) in [
        tables::k_node_ty(1000, 1 << 24 | 5)[..11].to_vec(),
        with_key_len(&tables::k_node_ty(1000, 12), 13),
    ]
    .into_iter()
    .enumerate()
    {
        let rows = [
            (CfId::SelfLoopDegree, key, counter(1)),
            (CfId::SelfLoopDegree, valid.clone(), counter(1)),
        ];
        let owned = planted_db(&format!("malformed-self-loop-{index}"), &rows);
        let db = owned.handle();
        scalar_fails!(db, |parent| parent.self_loop_degree(1000, None));
        owned.close().unwrap();
    }
}

#[test]
fn counters_with_a_malformed_value_are_decode_errors_when_read_by_exact_key() {
    let rows = [
        (
            CfId::Degree,
            tables::k_degree(1000, 0, 7).to_vec(),
            vec![0; 7],
        ),
        (
            CfId::Degree,
            tables::k_degree(1000, 0, 99).to_vec(),
            counter(1),
        ),
        (
            CfId::SelfLoopDegree,
            tables::k_node_ty(1000, 7).to_vec(),
            vec![0; 9],
        ),
        (
            CfId::SelfLoopDegree,
            tables::k_node_ty(1000, 99).to_vec(),
            counter(1),
        ),
    ];
    let owned = planted_db("malformed-counter-values", &rows);
    let db = owned.handle();
    scalar_fails!(db, |parent| parent.degree(1000, 0, Some(7)));
    scalar_fails!(db, |parent| parent.degree(1000, 0, None));
    scalar_fails!(db, |parent| parent.self_loop_degree(1000, Some(7)));
    scalar_fails!(db, |parent| parent.self_loop_degree(1000, None));
    owned.close().unwrap();
}

const CURSOR_CHARGE: usize = crate::NEIGHBOR_CURSOR_BYTES;

/// How many leases the database has ever opened.
fn opened_so_far(db: &Database) -> u64 {
    db.lease_observation_for_test().leases_opened
}

/// Valid rows for every public cursor kind: three out and three in edges for node 1000, three nodes
/// for label 999 and three property entries. Cursors over node 1001, label 998 and a generation
/// nobody wrote are empty. A test that needs a malformed row adds it before these in key order and
/// keeps these as the valid rows that follow it.
fn lifecycle_rows() -> Vec<Row> {
    let mut rows = Vec::new();
    for edge in 1..=3u64 {
        rows.push((
            CfId::OutAdj,
            tables::k_out(1000, 1, edge).to_vec(),
            counter(2000 + edge),
        ));
        rows.push((
            CfId::InAdj,
            tables::k_out(1000, 1, edge).to_vec(),
            counter(3000 + edge),
        ));
        rows.push((
            CfId::LabelIndex,
            tables::k_label(999, edge).to_vec(),
            Vec::new(),
        ));
        rows.push((
            CfId::PropIndex,
            tables::k_prop_index(1, 1, &order_key(Value::Int(edge as i64)), edge),
            Vec::new(),
        ));
    }
    rows
}

fn observed(db: &Database, live: u64, governor: &MemoryGovernor, charged: usize, opened: u64) {
    let seen = db.lease_observation_for_test();
    assert_eq!((seen.live_leases, seen.engine_snapshots), (live, live));
    assert_eq!(seen.leases_opened, opened, "no cursor opens a lease");
    assert_eq!(db.open_read_txn_count(), live);
    assert_eq!(
        oldest_age(db).is_some(),
        live > 0,
        "the oldest read age is reported exactly while a registration is live"
    );
    assert_eq!(governor.in_use_by(MemoryOwner::Query), charged);
}

/// The registry's oldest-read age, read directly: no public accessor exists yet.
fn oldest_age(db: &Database) -> Option<Duration> {
    db.core.txn_registry.oldest_read_age()
}

/// Reads `expected` entries, expects the cursor to still hold everything, then expects the next
/// poll to release everything while the cursor is still held, and later polls and the drop to
/// change nothing.
macro_rules! drains_and_releases_while_held {
    ($db:expr, $expected:expr, |$parent:ident, $governor:ident| $open:expr) => {
        drains_and_releases_while_held!($db, $expected, plus 0, |$parent, $governor| $open)
    };
    ($db:expr, $expected:expr, plus $extra:expr, |$parent:ident, $governor:ident| $open:expr) => {{
        let db: &Database = $db;
        let $governor = MemoryGovernor::new(1 << 20);
        let $parent = db.snapshot_read().unwrap();
        let opened = opened_so_far(db);
        let extra: usize = $extra;
        let mut cursor = $open.unwrap();
        drop($parent);
        observed(db, 1, &$governor, CURSOR_CHARGE + extra, opened);
        let expected: usize = $expected;
        for _ in 0..expected {
            let entry = cursor.next();
            assert!(matches!(entry, Some(Ok(_))), "{entry:?}");
        }
        observed(db, 1, &$governor, CURSOR_CHARGE + extra, opened);
        assert!(cursor.next().is_none());
        observed(db, 0, &$governor, 0, opened);
        for _ in 0..3 {
            assert!(cursor.next().is_none());
        }
        observed(db, 0, &$governor, 0, opened);
        drop(cursor);
        observed(db, 0, &$governor, 0, opened);
    }};
}

/// Drops a cursor after `advance` entries, on this thread or another, and expects baseline.
macro_rules! early_drop_releases {
    ($db:expr, $advance:expr, $thread:expr, |$parent:ident, $governor:ident| $open:expr) => {{
        let db: &Database = $db;
        let $governor = MemoryGovernor::new(1 << 20);
        let $parent = db.snapshot_read().unwrap();
        let opened = opened_so_far(db);
        let mut cursor = $open.unwrap();
        drop($parent);
        let advance: usize = $advance;
        for _ in 0..advance {
            assert!(matches!(cursor.next(), Some(Ok(_))));
        }
        observed(db, 1, &$governor, CURSOR_CHARGE, opened);
        if $thread {
            std::thread::spawn(move || drop(cursor)).join().unwrap();
        } else {
            drop(cursor);
        }
        observed(db, 0, &$governor, 0, opened);
    }};
}

#[test]
fn every_public_cursor_releases_when_drained_while_still_held() {
    let owned = planted_db("cursor-drained", &lifecycle_rows());
    let db = owned.handle();
    drains_and_releases_while_held!(db, 3, |p, g| p.out_cursor(1000, None, Some(&g)));
    drains_and_releases_while_held!(db, 3, |p, g| p.in_cursor(1000, None, Some(&g)));
    drains_and_releases_while_held!(db, 3, |p, g| p.label_cursor(999, Some(&g)));
    drains_and_releases_while_held!(db, 2, |p, g| p.all_nodes_cursor(Some(&g)));
    drains_and_releases_while_held!(db, 3, |p, g| {
        p.prop_index_cursor(Bound::Unbounded, Bound::Unbounded, Some(&g))
    });
    owned.close().unwrap();
}

#[test]
fn every_public_cursor_over_an_empty_range_releases_at_its_first_poll() {
    let owned = planted_db("cursor-empty", &lifecycle_rows());
    let db = owned.handle();
    drains_and_releases_while_held!(db, 0, |p, g| p.out_cursor(1001, None, Some(&g)));
    drains_and_releases_while_held!(db, 0, |p, g| p.in_cursor(1001, None, Some(&g)));
    drains_and_releases_while_held!(db, 0, |p, g| p.label_cursor(998, Some(&g)));
    let (lo, hi) = (tables::k_gen(9, 9), tables::k_gen(9, 10));
    // Its two copied endpoints are part of the charge.
    drains_and_releases_while_held!(db, 0, plus 16, |p, g| {
        p.prop_index_cursor(Bound::Included(&lo[..]), Bound::Excluded(&hi[..]), Some(&g))
    });
    owned.close().unwrap();

    let empty = owned_db("cursor-empty-nodes", WriteLimits::default());
    drains_and_releases_while_held!(empty.handle(), 0, |p, g| p.all_nodes_cursor(Some(&g)));
    empty.close().unwrap();
}

#[test]
fn a_public_cursor_dropped_early_releases_on_either_thread() {
    let owned = planted_db("cursor-early-drop", &lifecycle_rows());
    let db = owned.handle();
    for advance in [0, 1] {
        for thread in [false, true] {
            early_drop_releases!(db, advance, thread, |p, g| p.out_cursor(
                1000,
                None,
                Some(&g)
            ));
            early_drop_releases!(db, advance, thread, |p, g| p.in_cursor(
                1000,
                None,
                Some(&g)
            ));
            early_drop_releases!(db, advance, thread, |p, g| p.label_cursor(999, Some(&g)));
            early_drop_releases!(db, advance, thread, |p, g| p.all_nodes_cursor(Some(&g)));
            early_drop_releases!(db, advance, thread, |p, g| {
                p.prop_index_cursor(Bound::Unbounded, Bound::Unbounded, Some(&g))
            });
        }
    }
    owned.close().unwrap();
}

#[test]
fn a_drained_cursor_leaves_its_unfinished_sibling_holding_the_snapshot_and_its_charge() {
    let owned = planted_db("cursor-sibling", &lifecycle_rows());
    let db = owned.handle();
    let governor = MemoryGovernor::new(1 << 20);
    let parent = db.snapshot_read().unwrap();
    let opened = opened_so_far(db);
    let mut drained = parent.out_cursor(1000, None, Some(&governor)).unwrap();
    let mut sibling = parent.label_cursor(999, Some(&governor)).unwrap();
    drop(parent);
    observed(db, 1, &governor, 2 * CURSOR_CHARGE, opened);

    assert_eq!(
        drained
            .by_ref()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .len(),
        3
    );
    observed(db, 1, &governor, CURSOR_CHARGE, opened);
    assert!(matches!(sibling.next(), Some(Ok(_))));
    assert!(drained.next().is_none());
    observed(db, 1, &governor, CURSOR_CHARGE, opened);
    assert_eq!(
        sibling
            .by_ref()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .len(),
        2
    );
    observed(db, 0, &governor, 0, opened);
    drop((drained, sibling));
    observed(db, 0, &governor, 0, opened);
    owned.close().unwrap();
}

#[test]
fn seven_cursors_on_seven_threads_share_one_snapshot_until_each_finishes() {
    use std::sync::{Arc, Barrier};
    let owned = planted_db("cursor-seven", &lifecycle_rows());
    let db = owned.handle();
    let governor = Arc::new(MemoryGovernor::new(1 << 20));
    let parent = db.snapshot_read().unwrap();
    let opened = opened_so_far(db);
    let g = Some(&*governor);
    let unbounded = (Bound::Unbounded, Bound::Unbounded);
    let cursors: Vec<Box<dyn FnOnce() -> usize + Send>> = vec![
        boxed(parent.out_cursor(1000, None, g).unwrap()),
        boxed(parent.in_cursor(1000, None, g).unwrap()),
        boxed(parent.label_cursor(999, g).unwrap()),
        boxed(parent.all_nodes_cursor(g).unwrap()),
        boxed(
            parent
                .prop_index_cursor(unbounded.0, unbounded.1, g)
                .unwrap(),
        ),
        boxed(parent.out_cursor(1000, Some(1), g).unwrap()),
        boxed(parent.label_cursor(999, g).unwrap()),
    ];
    drop(parent);
    observed(db, 1, &governor, 7 * CURSOR_CHARGE, opened);

    let barrier = Arc::new(Barrier::new(cursors.len()));
    let threads: Vec<_> = cursors
        .into_iter()
        .map(|drain| {
            let (barrier, db) = (Arc::clone(&barrier), db.clone());
            std::thread::spawn(move || {
                barrier.wait();
                let seen = db.lease_observation_for_test();
                barrier.wait();
                assert_eq!(seen.live_leases, 1);
                drain()
            })
        })
        .collect();
    let counts: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(counts, [3, 3, 3, 2, 3, 3, 3]);
    observed(db, 0, &governor, 0, opened);
    owned.close().unwrap();
}

fn boxed<T: 'static>(
    cursor: impl Iterator<Item = Result<T, StorageError>> + Send + 'static,
) -> Box<dyn FnOnce() -> usize + Send> {
    Box::new(move || cursor.map(|entry| entry.map(|_| ()).unwrap()).count())
}

#[test]
fn a_panic_while_cursors_are_held_releases_them_on_unwind() {
    let owned = planted_db("cursor-unwind", &lifecycle_rows());
    let db = owned.handle();
    let governor = MemoryGovernor::new(1 << 20);
    let intended = |payload: Box<dyn std::any::Any + Send>, text: &str| {
        assert_eq!(payload.downcast_ref::<&str>().copied(), Some(text));
    };

    let parent = db.snapshot_read().unwrap();
    let opened = opened_so_far(db);
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut cursor = parent.out_cursor(1000, None, Some(&governor)).unwrap();
        let _sibling = parent.label_cursor(999, Some(&governor)).unwrap();
        assert!(matches!(cursor.next(), Some(Ok(_))));
        observed(db, 1, &governor, 2 * CURSOR_CHARGE, opened);
        panic!("a cursor holder panicked");
    }));
    intended(unwound.unwrap_err(), "a cursor holder panicked");
    observed(db, 1, &governor, 0, opened);
    drop(parent);
    observed(db, 0, &governor, 0, opened);

    let parent = db.snapshot_read().unwrap();
    let opened = opened_so_far(db);
    let mut cursor = parent.in_cursor(1000, None, Some(&governor)).unwrap();
    let sibling = parent.label_cursor(999, Some(&governor)).unwrap();
    drop(parent);
    let worker_db = db.clone();
    let worker_governor = governor.clone();
    let panicked = std::thread::spawn(move || {
        assert!(matches!(cursor.next(), Some(Ok(_))));
        observed(&worker_db, 1, &worker_governor, 2 * CURSOR_CHARGE, opened);
        let _held = cursor;
        panic!("a worker panicked");
    })
    .join();
    intended(panicked.unwrap_err(), "a worker panicked");
    observed(db, 1, &governor, CURSOR_CHARGE, opened);
    drop(sibling);
    observed(db, 0, &governor, 0, opened);
    owned.close().unwrap();
}

/// A valid encoded node record carrying `labels`.
fn node_value(labels: &[u32]) -> Vec<u8> {
    crate::record::encode(&crate::record::NodeRecord {
        labels: labels.iter().map(|label| LabelId(*label)).collect(),
        props: Default::default(),
    })
    .unwrap()
}

/// A larger store for commits made after a cursor exists: a hub (node 2000) with five out and five
/// in edges, label 2000 with five nodes, five property entries and five node rows beside the two
/// real nodes. Ids step by ten so a later commit can insert inside every range.
fn witness_rows() -> Vec<Row> {
    let mut rows = Vec::new();
    for id in [10u64, 20, 30, 40, 50] {
        rows.push((
            CfId::OutAdj,
            tables::k_out(2000, 1, id).to_vec(),
            counter(5000 + id),
        ));
        rows.push((
            CfId::InAdj,
            tables::k_out(2000, 1, id).to_vec(),
            counter(6000 + id),
        ));
        rows.push((
            CfId::LabelIndex,
            tables::k_label(2000, id).to_vec(),
            Vec::new(),
        ));
        rows.push((CfId::Nodes, id.to_be_bytes().to_vec(), node_value(&[])));
        rows.push((
            CfId::PropIndex,
            tables::k_prop_index(1, 1, &order_key(Value::Int(id as i64)), id),
            Vec::new(),
        ));
    }
    rows
}

/// Commits `puts` and `deletes` through the write boundary's mutation batch.
fn commit_rows(db: &Database, puts: &[Row], deletes: &[(CfId, Vec<u8>)]) {
    fn key(family: CfId, bytes: &[u8]) -> LogicalValue<'_> {
        match family {
            CfId::Nodes => LogicalValue::U64(u64::from_be_bytes(bytes.try_into().unwrap())),
            _ => LogicalValue::Bytes(bytes),
        }
    }
    fn value(family: CfId, bytes: &[u8]) -> LogicalValue<'_> {
        match family {
            CfId::OutAdj | CfId::InAdj => {
                LogicalValue::U64(u64::from_be_bytes(bytes.try_into().unwrap()))
            }
            CfId::LabelIndex | CfId::PropIndex => LogicalValue::Unit,
            _ => LogicalValue::Bytes(bytes),
        }
    }
    let write = db.begin_write().unwrap();
    {
        let mut batch = write.session().mutation_batch().unwrap();
        for (family, k, v) in puts {
            batch
                .blind_put(*family, key(*family, k), value(*family, v))
                .unwrap();
        }
        for (family, k) in deletes {
            batch.blind_delete(*family, key(*family, k)).unwrap();
        }
    }
    write.commit().unwrap();
}

/// A cursor derived before a commit yields exactly the ordered result it was derived over, read
/// from the start or after a partial advance, while a product opened after the commit sees the
/// change; no lease is opened by deriving or consuming the held cursor.
macro_rules! commit_leaves_the_cursor_pinned {
    ($tag:expr, $read_first:expr, $puts:expr, $deletes:expr, $old:expr, $new:expr,
     |$p:ident| $open:expr) => {{
        let owned = planted_db($tag, &witness_rows());
        let db = owned.handle();
        let $p = db.snapshot_read().unwrap();
        let opened = opened_so_far(db);
        let mut held = $open.unwrap();
        let pinned = $open.unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        drop($p);
        assert_eq!(pinned, $old);
        let mut seen = Vec::new();
        let read_first: usize = $read_first;
        for _ in 0..read_first {
            seen.push(held.next().unwrap().unwrap());
        }
        commit_rows(db, $puts, $deletes);
        for entry in held.by_ref() {
            seen.push(entry.unwrap());
        }
        assert_eq!(seen, $old, "{} after {read_first}", $tag);
        assert_eq!(opened_so_far(db), opened);
        let $p = db.snapshot_read().unwrap();
        let fresh = $open.unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(fresh, $new, "{} fresh", $tag);
        assert_eq!(
            opened_so_far(db),
            opened + 1,
            "the fresh product opens one lease"
        );
        drop($p);
        drop(held);
        nothing_held(db);
        owned.close().unwrap();
    }};
}

#[test]
fn a_commit_after_construction_cannot_change_any_cursors_range() {
    for read_first in [0usize, 2] {
        commit_leaves_the_cursor_pinned!(
            "pinned-out",
            read_first,
            &[
                (
                    CfId::OutAdj,
                    tables::k_out(2000, 1, 25).to_vec(),
                    counter(7025)
                ),
                (
                    CfId::OutAdj,
                    tables::k_out(2000, 1, 40).to_vec(),
                    counter(7040)
                ),
            ],
            &[(CfId::OutAdj, tables::k_out(2000, 1, 50).to_vec())],
            [
                (10, 5010, 1),
                (20, 5020, 1),
                (30, 5030, 1),
                (40, 5040, 1),
                (50, 5050, 1)
            ],
            [
                (10, 5010, 1),
                (20, 5020, 1),
                (25, 7025, 1),
                (30, 5030, 1),
                (40, 7040, 1)
            ],
            |p| p.out_cursor(2000, None, None)
        );
        commit_leaves_the_cursor_pinned!(
            "pinned-in",
            read_first,
            &[
                (
                    CfId::InAdj,
                    tables::k_out(2000, 1, 25).to_vec(),
                    counter(7025)
                ),
                (
                    CfId::InAdj,
                    tables::k_out(2000, 1, 60).to_vec(),
                    counter(7060)
                ),
            ],
            &[
                (CfId::InAdj, tables::k_out(2000, 1, 30).to_vec()),
                (CfId::InAdj, tables::k_out(2000, 1, 50).to_vec()),
            ],
            [
                (10, 6010, 1),
                (20, 6020, 1),
                (30, 6030, 1),
                (40, 6040, 1),
                (50, 6050, 1)
            ],
            [
                (10, 6010, 1),
                (20, 6020, 1),
                (25, 7025, 1),
                (40, 6040, 1),
                (60, 7060, 1)
            ],
            |p| p.in_cursor(2000, None, None)
        );
        commit_leaves_the_cursor_pinned!(
            "pinned-label",
            read_first,
            &[(
                CfId::LabelIndex,
                tables::k_label(2000, 25).to_vec(),
                Vec::new()
            )],
            &[(CfId::LabelIndex, tables::k_label(2000, 50).to_vec())],
            [10, 20, 30, 40, 50],
            [10, 20, 25, 30, 40],
            |p| p.label_cursor(2000, None)
        );
        commit_leaves_the_cursor_pinned!(
            "pinned-nodes",
            read_first,
            &[
                (CfId::Nodes, 25u64.to_be_bytes().to_vec(), node_value(&[1])),
                (CfId::Nodes, 40u64.to_be_bytes().to_vec(), node_value(&[1])),
            ],
            &[(CfId::Nodes, 50u64.to_be_bytes().to_vec())],
            [0, 1, 10, 20, 30, 40, 50],
            [0, 1, 10, 20, 25, 30, 40],
            |p| p.all_nodes_cursor(None)
        );
        commit_leaves_the_cursor_pinned!(
            "pinned-prop-index",
            read_first,
            &[(
                CfId::PropIndex,
                tables::k_prop_index(1, 1, &order_key(Value::Int(25)), 25),
                Vec::new()
            )],
            &[(
                CfId::PropIndex,
                tables::k_prop_index(1, 1, &order_key(Value::Int(50)), 50)
            )],
            [10, 20, 30, 40, 50],
            [10, 20, 25, 30, 40],
            |p| p.prop_index_cursor(Bound::Unbounded, Bound::Unbounded, None)
        );
    }
}

/// The first decode error is returned once and finishes the cursor with the parent already dropped:
/// everything is released while the cursor is held, the valid rows planted after the bad one stay
/// unread, and later polls and the drop change nothing. A sibling keeps exactly one lease and its
/// own charge until it finishes.
macro_rules! first_error_finishes_the_cursor {
    ($bad:expr, |$p:ident, $g:ident| $open:expr, |$q:ident, $h:ident| $sibling:expr) => {{
        let mut rows = lifecycle_rows();
        rows.push($bad);
        let owned = planted_db("first-error", &rows);
        let db = owned.handle();
        let governor = MemoryGovernor::new(1 << 20);

        let $p = db.snapshot_read().unwrap();
        let $g = Some(&governor);
        let opened = opened_so_far(db);
        let mut cursor = $open.unwrap();
        drop($p);
        observed(db, 1, &governor, CURSOR_CHARGE, opened);
        let first = cursor.next();
        assert!(
            matches!(first, Some(Err(StorageError::Codec(_)))),
            "{first:?}"
        );
        observed(db, 0, &governor, 0, opened);
        for _ in 0..3 {
            assert!(cursor.next().is_none());
        }
        observed(db, 0, &governor, 0, opened);
        drop(cursor);
        observed(db, 0, &governor, 0, opened);

        let $q = db.snapshot_read().unwrap();
        let $h = Some(&governor);
        let opened = opened_so_far(db);
        let mut cursor = {
            let $p = &$q;
            let $g = $h;
            $open.unwrap()
        };
        let mut sibling = $sibling.unwrap();
        drop($q);
        observed(db, 1, &governor, 2 * CURSOR_CHARGE, opened);
        let first = cursor.next();
        assert!(
            matches!(first, Some(Err(StorageError::Codec(_)))),
            "{first:?}"
        );
        observed(db, 1, &governor, CURSOR_CHARGE, opened);
        for _ in 0..3 {
            assert!(cursor.next().is_none());
        }
        observed(db, 1, &governor, CURSOR_CHARGE, opened);
        drop(cursor);
        observed(db, 1, &governor, CURSOR_CHARGE, opened);
        for _ in 0..3 {
            assert!(matches!(sibling.next(), Some(Ok(_))));
        }
        observed(db, 1, &governor, CURSOR_CHARGE, opened);
        assert!(sibling.next().is_none());
        observed(db, 0, &governor, 0, opened);
        drop(sibling);
        observed(db, 0, &governor, 0, opened);
        owned.close().unwrap();
    }};
}

#[test]
fn the_first_decode_error_finishes_every_public_cursor_while_it_is_held() {
    first_error_finishes_the_cursor!(
        (
            CfId::OutAdj,
            tables::k_out(1000, 1, 0)[..19].to_vec(),
            counter(7)
        ),
        |p, g| p.out_cursor(1000, None, g),
        |q, h| q.label_cursor(999, h)
    );
    first_error_finishes_the_cursor!(
        (CfId::InAdj, tables::k_out(1000, 1, 0).to_vec(), vec![0; 7]),
        |p, g| p.in_cursor(1000, None, g),
        |q, h| q.label_cursor(999, h)
    );
    first_error_finishes_the_cursor!(
        (
            CfId::LabelIndex,
            with_key_len(&tables::k_label(999, 0), 13),
            Vec::new()
        ),
        |p, g| p.label_cursor(999, g),
        |q, h| q.out_cursor(1000, None, h)
    );
    first_error_finishes_the_cursor!(
        (CfId::Nodes, vec![0u8; 7], vec![0xAB; 8]),
        |p, g| p.all_nodes_cursor(g),
        |q, h| q.out_cursor(1000, None, h)
    );
    first_error_finishes_the_cursor!(
        (CfId::PropIndex, vec![0u8; 10], Vec::new()),
        |p, g| p.prop_index_cursor(Bound::Unbounded, Bound::Unbounded, g),
        |q, h| q.out_cursor(1000, None, h)
    );
}

#[test]
fn a_damaged_table_finishes_a_public_cursor_at_its_first_engine_error() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("damaged-table").unwrap());
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        drop(Database::create_with_limits(path, WriteLimits::default())?);
        let rows: Vec<Row> = (1..=300u64)
            .map(|id| (CfId::Nodes, id.to_be_bytes().to_vec(), vec![0xAB; 100]))
            .collect();
        crate::kv::plant_rows_for_test(path, &rows);
        crate::kv::damage_nodes_tables_for_test(path);
        Database::open_uncompacted_for_test(path, true)
    })
    .unwrap();
    let db = owned.handle();
    let governor = MemoryGovernor::new(1 << 20);
    let parent = db.snapshot_read().unwrap();
    let opened = opened_so_far(db);
    let mut cursor = parent.all_nodes_cursor(Some(&governor)).unwrap();
    drop(parent);
    observed(db, 1, &governor, CURSOR_CHARGE, opened);
    let first = cursor.next();
    assert!(
        matches!(&first, Some(Err(error @ StorageError::Corrupt(_)))
            if error.code() == grax_core::ErrorCode::Corruption),
        "{first:?}"
    );
    observed(db, 0, &governor, 0, opened);
    for _ in 0..3 {
        assert!(cursor.next().is_none());
    }
    observed(db, 0, &governor, 0, opened);
    drop(cursor);
    observed(db, 0, &governor, 0, opened);
    owned.close().unwrap();
}

#[test]
fn a_refused_endpoint_charge_opens_no_native_iterator_in_any_snapshot_constructor() {
    let owned = planted_db("refused-endpoint-charge", &lifecycle_rows());
    let db = owned.handle();
    let big = vec![0x55u8; 8192];
    let below_the_fixed_charge = MemoryGovernor::new(CURSOR_CHARGE - 1);
    let fits_only_the_fixed_charge = MemoryGovernor::new(CURSOR_CHARGE + 100);
    let nothing = MemoryGovernor::new(0);
    let parent = db.snapshot_read().unwrap();
    let (opened, iterators) = (opened_so_far(db), db.iterators_opened_for_test());

    fn refused<T>(result: Result<T, StorageError>) -> bool {
        matches!(result, Err(StorageError::Resource(_)))
    }
    // Refused even by the old fixed charge, so only a reservation made before the endpoint is copied
    // or the iterator opened leaves the counter unchanged.
    assert!(refused(parent.prop_index_cursor(
        Bound::Included(&big[..]),
        Bound::Unbounded,
        Some(&below_the_fixed_charge),
    )));
    assert!(refused(parent.prop_index_cursor(
        Bound::Unbounded,
        Bound::Excluded(&big[..]),
        Some(&below_the_fixed_charge),
    )));
    assert_eq!(
        db.iterators_opened_for_test(),
        iterators,
        "a refusal opens no iterator"
    );
    for result in [
        parent.out_cursor(1000, None, Some(&nothing)).map(drop),
        parent.in_cursor(1000, None, Some(&nothing)).map(drop),
        parent.label_cursor(999, Some(&nothing)).map(drop),
        parent.all_nodes_cursor(Some(&nothing)).map(drop),
        parent
            .prop_index_cursor(Bound::Unbounded, Bound::Unbounded, Some(&nothing))
            .map(drop),
    ] {
        assert!(refused(result));
    }
    assert_eq!(
        db.iterators_opened_for_test(),
        iterators,
        "a refusal opens no iterator"
    );
    observed(db, 1, &below_the_fixed_charge, 0, opened);
    observed(db, 1, &nothing, 0, opened);

    // The raised admission boundary: the old fixed charge would admit these.
    assert!(refused(parent.prop_index_cursor(
        Bound::Included(&big[..]),
        Bound::Unbounded,
        Some(&fits_only_the_fixed_charge),
    )));
    assert!(refused(parent.prop_index_cursor(
        Bound::Unbounded,
        Bound::Excluded(&big[..]),
        Some(&fits_only_the_fixed_charge),
    )));
    observed(db, 1, &fits_only_the_fixed_charge, 0, opened);

    let admitted = parent
        .out_cursor(1000, None, Some(&fits_only_the_fixed_charge))
        .unwrap();
    assert_eq!(
        db.iterators_opened_for_test(),
        iterators + 1,
        "the counter sees an open"
    );
    drop(admitted);
    drop(parent);
    owned.close().unwrap();
}

#[test]
fn endpoint_charges_are_checked_not_wrapped_or_saturated() {
    use std::ops::Bound::{Excluded, Included, Unbounded};
    assert_eq!(crate::endpoint_len(Included(&[1, 2, 3])), 3);
    assert_eq!(crate::endpoint_len(Excluded(&[4])), 1);
    assert_eq!(crate::endpoint_len(Unbounded), 0);

    let governor = MemoryGovernor::new(usize::MAX);
    let charge = |lo, hi| crate::charge_for(lo, hi, &governor);
    assert_eq!(charge(0, 0).unwrap(), CURSOR_CHARGE);
    assert_eq!(charge(3, 1).unwrap(), CURSOR_CHARGE + 4);
    let exact = usize::MAX - CURSOR_CHARGE;
    assert_eq!(charge(exact, 0).unwrap(), usize::MAX);
    assert_eq!(charge(0, exact).unwrap(), usize::MAX);
    assert_eq!(charge(exact / 2, exact - exact / 2).unwrap(), usize::MAX);
    for (lo, hi) in [
        (exact + 1, 0),
        (0, exact + 1),
        (usize::MAX, 0),
        (usize::MAX, usize::MAX),
        (usize::MAX / 2 + 1, usize::MAX / 2 + 1),
        (exact, 1),
    ] {
        let refused = charge(lo, hi);
        assert!(
            matches!(refused, Err(StorageError::Resource(_))),
            "{lo} + {hi}: {refused:?}"
        );
    }

    // An exactly representable charge is admitted by a governor with the largest ceiling and
    // released in full; the unrepresentable one never reaches the governor.
    let admitted = crate::reserve_cursor(Some(&governor), charge(exact, 0).unwrap()).unwrap();
    assert_eq!(governor.in_use_by(MemoryOwner::Query), usize::MAX);
    drop(admitted);
    assert_eq!(governor.in_use_by(MemoryOwner::Query), 0);
    assert_eq!(governor.in_use(), 0);
}

#[test]
fn a_property_index_cursor_charges_4096_plus_its_endpoints_until_it_finishes() {
    let owned = planted_db("endpoint-charge", &lifecycle_rows());
    let db = owned.handle();
    let (lo, hi) = (tables::k_gen(1, 1), tables::k_gen(1, 2));
    let cases = [
        (Bound::Included(&lo[..]), Bound::Excluded(&hi[..]), 16),
        (Bound::Excluded(&lo[..]), Bound::Unbounded, 8),
        (Bound::Unbounded, Bound::Unbounded, 0),
        // The engine's bound for an included end is one byte longer.
        (Bound::Included(&lo[..]), Bound::Included(&hi[..]), 17),
    ];
    for (start, end, endpoint) in cases {
        let required = CURSOR_CHARGE + endpoint;
        let governor = MemoryGovernor::new(1 << 20);
        let parent = db.snapshot_read().unwrap();
        let opened = opened_so_far(db);
        let mut cursor = parent
            .prop_index_cursor(start, end, Some(&governor))
            .unwrap();
        drop(parent);
        observed(db, 1, &governor, required, opened);
        for _ in 0..3 {
            assert!(matches!(cursor.next(), Some(Ok(_))));
            observed(db, 1, &governor, required, opened);
        }
        assert!(cursor.next().is_none());
        observed(db, 0, &governor, 0, opened);
        for _ in 0..3 {
            assert!(cursor.next().is_none());
        }
        observed(db, 0, &governor, 0, opened);
        drop(cursor);
        observed(db, 0, &governor, 0, opened);

        let parent = db.snapshot_read().unwrap();
        let opened = opened_so_far(db);
        let early = parent
            .prop_index_cursor(start, end, Some(&governor))
            .unwrap();
        drop(parent);
        observed(db, 1, &governor, required, opened);
        drop(early);
        observed(db, 0, &governor, 0, opened);

        // Admission is exactly the required charge.
        let exact = MemoryGovernor::new(required);
        let parent = db.snapshot_read().unwrap();
        let opened = opened_so_far(db);
        let admitted = parent.prop_index_cursor(start, end, Some(&exact)).unwrap();
        observed(db, 1, &exact, required, opened);
        drop(admitted);
        observed(db, 1, &exact, 0, opened);
        if endpoint > 0 {
            let short = MemoryGovernor::new(required - 1);
            let refused = parent.prop_index_cursor(start, end, Some(&short)).err();
            assert!(
                matches!(refused, Some(StorageError::Resource(_))),
                "{refused:?}"
            );
            observed(db, 1, &short, 0, opened);
        }
        drop(parent);
    }
    owned.close().unwrap();

    let mut rows = lifecycle_rows();
    rows.push((CfId::PropIndex, vec![0u8; 10], Vec::new()));
    let owned = planted_db("endpoint-charge-error", &rows);
    let db = owned.handle();
    let governor = MemoryGovernor::new(1 << 20);
    let parent = db.snapshot_read().unwrap();
    let opened = opened_so_far(db);
    let start = [0u8];
    let mut cursor = parent
        .prop_index_cursor(
            Bound::Included(&start[..]),
            Bound::Unbounded,
            Some(&governor),
        )
        .unwrap();
    drop(parent);
    observed(db, 1, &governor, CURSOR_CHARGE + 1, opened);
    assert!(matches!(cursor.next(), Some(Err(StorageError::Codec(_)))));
    observed(db, 0, &governor, 0, opened);
    for _ in 0..3 {
        assert!(cursor.next().is_none());
    }
    observed(db, 0, &governor, 0, opened);
    drop(cursor);
    observed(db, 0, &governor, 0, opened);
    owned.close().unwrap();
}

#[test]
fn a_local_property_index_cursor_charges_its_endpoints_until_the_wrapper_drops() {
    let owned = planted_db("endpoint-charge-local", &lifecycle_rows());
    let db = owned.handle();
    let (lo, hi) = (tables::k_gen(1, 1), tables::k_gen(1, 2));
    let governor = MemoryGovernor::new(1 << 20);
    let write = db.begin_write().unwrap();
    let local = write.local_read();
    let mut cursor = local
        .prop_index_cursor(
            Bound::Included(&lo[..]),
            Bound::Excluded(&hi[..]),
            Some(&governor),
        )
        .unwrap();
    let required = CURSOR_CHARGE + 16;
    assert_eq!(governor.in_use_by(MemoryOwner::Query), required);
    assert!(matches!(cursor.next(), Some(Ok(_))));
    assert_eq!(governor.in_use_by(MemoryOwner::Query), required);
    for _ in 0..2 {
        assert!(matches!(cursor.next(), Some(Ok(_))));
    }
    // A transaction-local cursor keeps its reservation until the wrapper is dropped.
    assert!(cursor.next().is_none());
    assert_eq!(governor.in_use_by(MemoryOwner::Query), required);
    drop(cursor);
    assert_eq!(governor.in_use_by(MemoryOwner::Query), 0);

    let exact = MemoryGovernor::new(required);
    let admitted = local
        .prop_index_cursor(
            Bound::Included(&lo[..]),
            Bound::Excluded(&hi[..]),
            Some(&exact),
        )
        .unwrap();
    assert_eq!(exact.in_use_by(MemoryOwner::Query), required);
    drop(admitted);
    assert_eq!(exact.in_use_by(MemoryOwner::Query), 0);
    let short = MemoryGovernor::new(required - 1);
    let refused = local
        .prop_index_cursor(
            Bound::Included(&lo[..]),
            Bound::Excluded(&hi[..]),
            Some(&short),
        )
        .err();
    assert!(
        matches!(refused, Some(StorageError::Resource(_))),
        "{refused:?}"
    );
    assert_eq!(short.in_use_by(MemoryOwner::Query), 0);
    let included = local
        .prop_index_cursor(
            Bound::Included(&lo[..]),
            Bound::Included(&hi[..]),
            Some(&governor),
        )
        .unwrap();
    assert_eq!(governor.in_use_by(MemoryOwner::Query), required + 1);
    drop(included);
    drop(write);
    owned.close().unwrap();
}

#[test]
fn a_cursor_without_a_governor_is_unchanged() {
    let owned = planted_db("no-governor", &lifecycle_rows());
    let db = owned.handle();
    let parent = db.snapshot_read().unwrap();
    let big = vec![0x55u8; 1 << 16];
    let nodes = parent
        .prop_index_cursor(Bound::Included(&big[..]), Bound::Unbounded, None)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(nodes.is_empty());
    let all = parent
        .prop_index_cursor(Bound::Unbounded, Bound::Unbounded, None)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(all, [1, 2, 3]);
    drop(parent);
    nothing_held(db);
    owned.close().unwrap();
}

#[test]
fn a_public_property_index_cursor_returns_exactly_the_listed_keys_for_every_endpoint_form() {
    use Value::{Bool, Float, Int};
    let text = |value: &str| Value::Str(value.into());
    let key = |index: u32, generation: u32, value: &Value, node: u64| {
        tables::k_prop_index(index, generation, &order_key(value.clone()), node)
    };
    // In semantic order, so each range below is a span of positions in this list.
    let listed: Vec<(u32, u32, Value, u64)> = vec![
        (7, 8, text("z"), 100),
        (7, 9, Bool(false), 10),
        (7, 9, Bool(false), 12),
        (7, 9, Bool(true), 13),
        (7, 9, Float(f64::NEG_INFINITY), 14),
        (7, 9, Int(i64::MIN), 15),
        (7, 9, Int(-1), 16),
        (7, 9, Int(0), 0),
        (7, 9, Int(0), u64::MAX),
        (7, 9, Int(1), 19),
        (7, 9, Int(i64::MAX), 20),
        (7, 9, Float(f64::INFINITY), 21),
        (7, 9, Float(f64::NAN), 22),
        (7, 9, text(""), 23),
        (7, 9, text("a"), 24),
        (7, 9, text("a"), 25),
        (7, 9, text("a\0"), 26),
        (7, 9, text("aa"), 27),
        (7, 9, text("b"), 28),
        (7, 9, text("carry"), 0xff),
        (7, 9, text("carry"), 0x100),
        (7, 10, Bool(false), 31),
        (7, u32::MAX, text("x"), 32),
        (8, 0, Bool(false), 33),
    ];
    let stored: Vec<Vec<u8>> = listed
        .iter()
        .map(|(index, generation, value, node)| key(*index, *generation, value, *node))
        .collect();
    assert!(
        stored.windows(2).all(|pair| pair[0] < pair[1]),
        "listed in key order"
    );
    let nodes: Vec<u64> = listed.iter().map(|(_, _, _, node)| *node).collect();
    let distinct: std::collections::BTreeSet<_> = nodes.iter().collect();
    assert_eq!(distinct.len(), nodes.len(), "every row has its own node id");
    let rows: Vec<Row> = stored
        .iter()
        .rev()
        .map(|key| (CfId::PropIndex, key.clone(), Vec::new()))
        .collect();

    let complete = |value: Value, node| key(7, 9, &value, node);
    let generation = |index, generation| tables::k_gen(index, generation).to_vec();
    let under = |prefix: Vec<u8>| [generation(7, 9), prefix].concat();
    let domain = |value: Value| {
        (
            under(crate::order_key::type_domain_lower(&value).unwrap()),
            under(crate::order_key::type_domain_upper(&value).unwrap()),
        )
    };
    let (bool_lo, bool_hi) = domain(Bool(false));
    let (number_lo, number_hi) = domain(Int(0));
    let (string_lo, string_hi) = domain(text(""));
    let prefix_lo = under(crate::order_key::encode_string_prefix("a"));
    let prefix_hi = crate::order_key::successor(&prefix_lo).unwrap();
    let (generation_lo, generation_hi) = (generation(7, 9), generation(7, 10));
    let (rollover_lo, rollover_hi) = (generation(7, u32::MAX), generation(8, 0));
    let zero_lo = complete(Int(0), 0);
    let zero_hi = complete(Float(-0.0), u64::MAX);
    let false_lo = complete(Bool(false), 10);
    let false_hi = complete(Bool(false), 12);
    let nul = complete(text("a\0"), 26);
    let carry_lo = complete(text("carry"), 0xff);
    let carry_hi = complete(text("carry"), 0x100);
    // Complete keys that are stored nowhere: between `Int(0)` nodes 0 and `u64::MAX`.
    let absent = complete(Int(0), 1);
    let minus_one = complete(Int(-1), 16);
    let one = complete(Int(1), 19);

    let owned = planted_db("prop-index-endpoint-matrix", &rows);
    let db = owned.handle();
    fn inc(key: &[u8]) -> Bound<&[u8]> {
        Bound::Included(key)
    }
    fn exc(key: &[u8]) -> Bound<&[u8]> {
        Bound::Excluded(key)
    }
    let un = Bound::Unbounded;
    let cases = [
        ("unbounded", un, un, 0..24),
        (
            "target generation",
            inc(&generation_lo),
            exc(&generation_hi),
            1..21,
        ),
        ("bool type domain", inc(&bool_lo), exc(&bool_hi), 1..4),
        (
            "number type domain",
            inc(&number_lo),
            exc(&number_hi),
            4..13,
        ),
        (
            "string type domain",
            inc(&string_lo),
            exc(&string_hi),
            13..21,
        ),
        ("string prefix", inc(&prefix_lo), exc(&prefix_hi), 14..18),
        (
            "numeric equality node extrema",
            inc(&zero_lo),
            inc(&zero_hi),
            7..9,
        ),
        ("exclusive endpoints", exc(&zero_lo), exc(&zero_hi), 0..0),
        ("lower only included", inc(&zero_lo), un, 7..24),
        ("lower only excluded", exc(&zero_lo), un, 8..24),
        ("upper only included", un, inc(&zero_hi), 0..9),
        ("upper only excluded", un, exc(&zero_hi), 0..8),
        ("singleton embedded NUL", inc(&nul), inc(&nul), 16..17),
        ("equal excluded empty", exc(&nul), inc(&nul), 0..0),
        ("adjacent-node gap", exc(&false_lo), exc(&false_hi), 0..0),
        ("node byte carry", inc(&carry_lo), inc(&carry_hi), 19..21),
        ("reversed", inc(&zero_hi), inc(&zero_lo), 0..0),
        ("absent key as included lower", inc(&absent), un, 8..24),
        ("absent key as excluded lower", exc(&absent), un, 8..24),
        ("absent key as included upper", un, inc(&absent), 0..8),
        ("absent key as excluded upper", un, exc(&absent), 0..8),
        (
            "absent included lower to stored",
            inc(&absent),
            inc(&one),
            8..10,
        ),
        (
            "stored to absent excluded upper",
            inc(&zero_lo),
            exc(&absent),
            7..8,
        ),
        ("absent on both sides", inc(&absent), exc(&absent), 0..0),
        (
            "excluded lower included upper",
            exc(&minus_one),
            inc(&one),
            7..10,
        ),
        (
            "excluded stored lower included stored upper",
            exc(&zero_lo),
            inc(&zero_hi),
            8..9,
        ),
        (
            "adjacent generation rollover",
            inc(&rollover_lo),
            exc(&rollover_hi),
            22..23,
        ),
    ];
    // Ungoverned, then governed with room for every endpoint, which exercises the endpoint charge.
    let governor = MemoryGovernor::new(1 << 20);
    for governed in [None, Some(&governor)] {
        for (name, start, end, span) in cases.clone() {
            let parent = db.snapshot_read().unwrap();
            let got = parent
                .prop_index_cursor(start, end, governed)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(got, nodes[span], "{name}");
        }
        assert_eq!(governor.in_use_by(MemoryOwner::Query), 0);
    }
    nothing_held(db);
    owned.close().unwrap();
}

#[test]
fn a_cursor_keeps_the_oldest_read_age_after_its_read_txn_closes_and_drops() {
    let owned = owned_db("age-after-handle", WriteLimits::default());
    let db = owned.handle();
    populate(db);
    assert_eq!(oldest_age(db), None);

    for close_before_drop in [true, false] {
        let mut txn = db.begin_read().unwrap();
        let mut cursor = txn.snapshot().unwrap().all_nodes_cursor(None).unwrap();
        assert!(oldest_age(db).is_some());
        if close_before_drop {
            txn.close();
            assert!(
                oldest_age(db).is_some(),
                "closing the handle keeps the cursor's share"
            );
            assert_eq!(db.open_read_txn_count(), 1);
        }
        drop(txn);
        assert!(
            oldest_age(db).is_some(),
            "dropping the handle keeps the cursor's share"
        );
        assert_eq!(db.open_read_txn_count(), 1);
        // The share is given up at the poll that reports the end, not at the last row.
        for row in 0..2 {
            let entry = cursor.next();
            assert!(matches!(entry, Some(Ok(_))), "row {row}: {entry:?}");
            assert!(oldest_age(db).is_some(), "row {row} keeps the age");
            assert_eq!(db.open_read_txn_count(), 1);
        }
        assert!(cursor.next().is_none());
        assert_eq!(oldest_age(db), None);
        assert_eq!(db.open_read_txn_count(), 0);
        assert!(cursor.next().is_none());
        assert_eq!(oldest_age(db), None);
        drop(cursor);
        assert_eq!(oldest_age(db), None);
    }
    owned.close().unwrap();
}

/// Reads the age with the instants bracketing the observation, retrying until the observation is
/// shorter than the gap between the two registrations, which is what makes the two readers' possible
/// age ranges disjoint.
fn observe_with_gap(db: &Database, gap: Duration) -> (Instant, Duration, Instant) {
    for _ in 0..1000 {
        let before = Instant::now();
        let age = oldest_age(db).expect("a reader is registered");
        let after = Instant::now();
        if after.saturating_duration_since(before) < gap {
            return (before, age, after);
        }
    }
    panic!("the process was descheduled around every observation");
}

#[test]
fn the_oldest_read_age_follows_the_older_of_two_readers() {
    let owned = owned_db("age-two-readers", WriteLimits::default());
    let db = owned.handle();

    let a1 = Instant::now();
    let first = db.begin_read().unwrap();
    let b1 = Instant::now();
    std::thread::sleep(Duration::from_millis(50));
    let a2 = Instant::now();
    let second = db.begin_read().unwrap();
    let b2 = Instant::now();
    assert!(b1 < a2);
    let gap = a2.saturating_duration_since(b1);

    // Each entry's age lies within [observed - end of its registration, observed_end - start of it].
    // The observation is shorter than the gap, so the older reader's lowest possible age is above
    // the younger reader's highest: only the older reader's age can satisfy the lower bound.
    let (o1, both, o2) = observe_with_gap(db, gap);
    assert!(both >= o1.saturating_duration_since(b1), "{both:?}");
    assert!(both <= o2.saturating_duration_since(a1), "{both:?}");
    assert!(o2.saturating_duration_since(a2) < o1.saturating_duration_since(b1));

    drop(first);
    let (p1, alone, p2) = observe_with_gap(db, gap);
    assert!(alone >= p1.saturating_duration_since(b2), "{alone:?}");
    assert!(
        alone <= p2.saturating_duration_since(a2),
        "the older reader's age must be gone: {alone:?}"
    );
    assert_eq!(db.open_read_txn_count(), 1);

    drop(second);
    assert_eq!(oldest_age(db), None);
    owned.close().unwrap();
}

#[test]
fn a_failed_open_leaves_no_oldest_read_age() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("age-failed-open").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        drop(Database::create_with_limits(path, WriteLimits::default())?);
        // Every commit re-derives the sequence, so only a raw write leaves it malformed.
        crate::kv::plant_rows_for_test(
            path,
            &[(
                CfId::Meta,
                tables::M_COMMIT_SEQ.as_bytes().to_vec(),
                b"bad".to_vec(),
            )],
        );
        Database::open_with_limits(path, WriteLimits::default())
    })
    .unwrap();
    let db = owned.handle();
    for attempt in 0..4 {
        let error = if attempt % 2 == 0 {
            db.snapshot_read().map(drop)
        } else {
            db.begin_read().map(drop)
        };
        assert!(matches!(error, Err(StorageError::Corrupt(_))), "{error:?}");
        assert_eq!(oldest_age(db), None);
        assert_eq!(db.open_read_txn_count(), 0);
    }
    owned.close().unwrap();
}

#[test]
fn a_refused_admission_adds_no_registration_to_the_oldest_read_age() {
    let limits = WriteLimits {
        max_open_read_txns: 1,
        ..WriteLimits::default()
    };
    let owned = owned_db("age-refused", limits);
    let db = owned.handle();

    let a = Instant::now();
    let held = db.begin_read().unwrap();
    let b = Instant::now();
    std::thread::sleep(Duration::from_millis(50));
    let gap = Instant::now().saturating_duration_since(b);

    // A registration created or restarted by a refusal would start after the gap, so its age could
    // not reach `observed - b`; the observation is shorter than the gap, which keeps the two apart.
    for refused in 0..2 {
        let error = if refused == 0 {
            db.begin_read().map(drop)
        } else {
            db.snapshot_read().map(drop)
        };
        assert!(matches!(error, Err(StorageError::Busy { .. })), "{error:?}");
        assert_eq!(db.open_read_txn_count(), 1);
        let (o1, age, o2) = observe_with_gap(db, gap);
        assert!(age >= o1.saturating_duration_since(b), "{age:?}");
        assert!(age <= o2.saturating_duration_since(a), "{age:?}");
    }

    drop(held);
    assert_eq!(oldest_age(db), None);
    owned.close().unwrap();
}

#[test]
fn a_write_handle_never_counts_toward_the_oldest_read_age() {
    let owned = owned_db("age-write-handle", WriteLimits::default());
    let db = owned.handle();

    let writer = db.begin_write().unwrap();
    assert!(db.write_txn_active());
    assert_eq!(oldest_age(db), None);
    let reader = db.begin_read().unwrap();
    assert!(oldest_age(db).is_some());
    drop(reader);
    assert_eq!(oldest_age(db), None);
    assert!(db.write_txn_active());
    drop(writer);
    assert!(!db.write_txn_active());
    owned.close().unwrap();
}

/// The ids of [`indexed_db`] that its rows are keyed by.
struct Seeded {
    a: u64,
    b: u64,
    edge: u64,
    index: (u32, u32),
    building: (u32, u32),
    removed: (u32, u32),
}

const LABEL: u32 = 7;
const PROP: u32 = 3;
const TY: u32 = 1;

/// Two labelled nodes, an edge and a self loop, one online index, one still building and one built,
/// dropped and cleaned up.
fn seed_indexes(db: &Database) -> Seeded {
    let node = |value: i64| {
        let props = PropMap::from([(PropKeyId(PROP), Value::Int(value))]);
        db.create_node(vec![LabelId(LABEL)], props).unwrap()
    };
    let (a, b) = (node(1), node(2));
    let edge = db.create_edge(a, b, RelTypeId(TY), PropMap::new()).unwrap();
    db.create_edge(a, a, RelTypeId(TY), PropMap::new()).unwrap();
    let finish = |job| {
        while db.run_index_job_segment(job, 100).unwrap() == SegmentOutcome::Progressed {}
    };
    let definition = |prop| {
        let view = db.snapshot_read().unwrap();
        let (id, generation) = view.index_definition(LABEL, prop).unwrap().unwrap();
        (id.get(), generation.get())
    };
    finish(db.create_index(LabelId(LABEL), PropKeyId(PROP)).unwrap());
    let index = definition(PROP);
    finish(
        db.create_index(LabelId(LABEL), PropKeyId(PROP + 1))
            .unwrap(),
    );
    let removed = definition(PROP + 1);
    finish(db.drop_index(LabelId(LABEL), PropKeyId(PROP + 1)).unwrap());
    db.create_index(LabelId(LABEL + 1), PropKeyId(PROP))
        .unwrap();
    let view = db.snapshot_read().unwrap();
    let (id, generation) = view.index_definition(LABEL + 1, PROP).unwrap().unwrap();
    assert!(view.index_catalog(removed.0, removed.1).unwrap().is_none());
    drop(view);
    Seeded {
        a: a.get(),
        b: b.get(),
        edge: edge.get(),
        index,
        building: (id.get(), generation.get()),
        removed,
    }
}

#[test]
fn the_integrity_check_fails_on_one_missing_or_extra_row_of_every_derived_family() {
    /// `None` removes the row; a row with no value is put with an empty one.
    type Change = Option<Vec<u8>>;
    let gone: Change = None;
    let unit: Change = Some(Vec::new());
    let holds = |number| -> Change { Some(counter(number)) };
    let cases = |s: &Seeded| -> Vec<(CfId, Vec<u8>, Change, &'static str)> {
        let bytes = |key: &[u8]| key.to_vec();
        let number = |key: u32| key.to_be_bytes().to_vec();
        let (id, generation) = s.index;
        let one = order_key(Value::Int(1));
        let nine = order_key(Value::Int(9));
        let entry = |(id, generation): (u32, u32), value: &[u8], node| {
            tables::k_prop_index(id, generation, value, node)
        };
        let value_row = |(id, generation): (u32, u32), value: &[u8]| {
            [&tables::k_gen(id, generation)[..], value].concat()
        };
        let generation_row = |(id, generation): (u32, u32)| bytes(&tables::k_gen(id, generation));
        let (a, b, edge) = (s.a, s.b, s.edge);
        vec![
            (
                CfId::OutAdj,
                bytes(&tables::k_out(a, TY, edge)),
                gone.clone(),
                "is missing",
            ),
            (
                CfId::OutAdj,
                bytes(&tables::k_out(b, TY, edge)),
                holds(a),
                "belongs to no record",
            ),
            (
                CfId::InAdj,
                bytes(&tables::k_out(b, TY, edge)),
                gone.clone(),
                "is missing",
            ),
            (
                CfId::InAdj,
                bytes(&tables::k_out(a, TY, edge + 9)),
                holds(b),
                "belongs to no record",
            ),
            (
                CfId::OutPair,
                bytes(&tables::k_pair(a, b, TY, edge)),
                gone.clone(),
                "is missing",
            ),
            (
                CfId::OutPair,
                bytes(&tables::k_pair(b, a, TY, edge)),
                unit.clone(),
                "belongs to no record",
            ),
            (
                CfId::LabelIndex,
                bytes(&tables::k_label(LABEL, a)),
                gone.clone(),
                "is missing",
            ),
            (
                CfId::LabelIndex,
                bytes(&tables::k_label(LABEL + 9, a)),
                unit.clone(),
                "belongs to no record",
            ),
            (
                CfId::Degree,
                bytes(&tables::k_degree(a, 0, TY)),
                gone.clone(),
                "is missing",
            ),
            (
                CfId::Degree,
                bytes(&tables::k_degree(b, 0, TY)),
                holds(1),
                "belongs to no record",
            ),
            (
                CfId::SelfLoopDegree,
                bytes(&tables::k_node_ty(a, TY)),
                gone.clone(),
                "is missing",
            ),
            (
                CfId::SelfLoopDegree,
                bytes(&tables::k_node_ty(b, TY)),
                holds(1),
                "belongs to no record",
            ),
            (
                CfId::StatLabelCount,
                number(LABEL),
                gone.clone(),
                "stat_label_count rows",
            ),
            (
                CfId::StatLabelCount,
                number(LABEL + 9),
                holds(1),
                "stat_label_count rows",
            ),
            (
                CfId::StatReltypeCount,
                number(TY),
                gone.clone(),
                "is missing",
            ),
            (
                CfId::StatReltypeCount,
                number(TY + 9),
                holds(1),
                "belongs to no record",
            ),
            (
                CfId::PropIndex,
                entry(s.index, &one, a),
                gone.clone(),
                "is missing",
            ),
            (
                CfId::PropIndex,
                entry(s.index, &nine, a),
                unit.clone(),
                "belongs to no record",
            ),
            (
                CfId::PropIndex,
                entry(s.building, &nine, a),
                unit.clone(),
                "of building index",
            ),
            (
                CfId::PropIndex,
                entry((999, 999), &nine, a),
                unit.clone(),
                "has no generation",
            ),
            (
                CfId::StatIndexValueCount,
                value_row(s.index, &one),
                gone.clone(),
                "is missing",
            ),
            (
                CfId::StatIndexValueCount,
                value_row(s.index, &nine),
                holds(1),
                "belongs to no record",
            ),
            (
                CfId::StatIndexValueCount,
                value_row(s.removed, &one),
                holds(1),
                "has no generation",
            ),
            (
                CfId::StatIndexEntryCount,
                generation_row((id, generation)),
                gone.clone(),
                "entry_count of index",
            ),
            (
                CfId::StatIndexEntryCount,
                generation_row(s.removed),
                holds(1),
                "of removed generation",
            ),
            (
                CfId::StatIndexDistinctCount,
                generation_row((id, generation)),
                gone.clone(),
                "distinct_count of index",
            ),
            (
                CfId::StatIndexDistinctCount,
                generation_row(s.removed),
                holds(1),
                "of removed generation",
            ),
            (
                CfId::IndexByDefinition,
                bytes(&tables::k_index_def(LABEL, PROP)),
                gone.clone(),
                "online with no definition",
            ),
        ]
    };

    let count = cases(&seed_indexes(
        owned_db("consistency-count", WriteLimits::default()).handle(),
    ))
    .len();
    for number in 0..count {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("consistency-row-{number}")).unwrap(),
        );
        let mut planted = None;
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let db = Database::create_with_limits(path, WriteLimits::default())?;
            let seeded = seed_indexes(&db);
            db.verify_consistency_for_test()?;
            drop(db);
            let (family, key, change, said) = cases(&seeded).swap_remove(number);
            match change {
                Some(value) => crate::kv::plant_rows_for_test(path, &[(family, key, value)]),
                None => crate::kv::remove_row_for_test(path, family, &key),
            }
            planted = Some((family, said));
            Database::open_with_limits(path, WriteLimits::default())
        })
        .unwrap();
        let (family, said) = planted.expect("a row was planted");

        let checked = owned.handle().verify_consistency_for_test();
        assert!(
            matches!(&checked, Err(StorageError::Corrupt(message)) if message.contains(said)),
            "case {number}, {family:?}: expected {said:?}, got {checked:?}"
        );
        owned.close().unwrap();
    }
}

/// Two properties of a node, and how many gets reached the engine for them.
fn two_property_reads(view: &SnapshotRead, node: NodeId) -> u64 {
    use rocksdb::perf::{set_perf_stats, PerfContext, PerfMetric, PerfStatsLevel};
    set_perf_stats(PerfStatsLevel::EnableCount);
    let mut context = PerfContext::default();
    context.reset();
    for key in [1, 2] {
        QueryReadProduct::node_property(view, node, grax_core::PropKeyId(key))
            .unwrap()
            .unwrap();
    }
    context.metric(PerfMetric::GetFromMemtableCount)
}

#[test]
fn a_record_up_to_the_limit_is_read_from_the_engine_once() {
    let owned = owned_db("record-slots", WriteLimits::default());
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let node_of = |length: usize| {
        let text = Value::Str("x".repeat(length));
        db.create_node(vec![], PropMap::from([(grax_core::PropKeyId(1), text)]))
            .unwrap()
    };
    let (kept, long) = (node_of(2_000), node_of(2_048));
    let view = db.snapshot_read().unwrap();
    assert_eq!(two_property_reads(&view, kept), 1);
    assert_eq!(view.records_held_for_test(), 1);
    assert_eq!(two_property_reads(&view, long), 2);
    assert_eq!(view.records_held_for_test(), 1);

    // A held record answers no more than the engine would.
    db.force_read_failures_for_test(true);
    let read = QueryReadProduct::node_property(&view, kept, grax_core::PropKeyId(1));
    assert!(matches!(read, Err(StorageError::Io(_))), "{read:?}");
    assert!(QueryReadProduct::node(&view, kept, db.database_id()).is_err());
}

#[test]
fn a_label_test_keeps_the_record_for_the_property_read_after_it() {
    let owned = owned_db("label-slots", WriteLimits::default());
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let (label, other) = (grax_core::LabelId(1), grax_core::LabelId(2));
    let key = grax_core::PropKeyId(1);
    let props = PropMap::from([(key, Value::Int(7))]);
    let node = db.create_node(vec![label], props.clone()).unwrap();
    let view = db.snapshot_read().unwrap();
    let before = view.node_reads_for_test();
    let has = |id, label| QueryReadProduct::node_has_label(&view, id, label).unwrap();
    assert_eq!(has(node, label), Some(true));
    assert_eq!(has(node, other), Some(false));
    let found = QueryReadProduct::node_property(&view, node, key).unwrap();
    assert!(matches!(found, Some(Some(Value::Int(7)))), "{found:?}");
    assert_eq!(view.node_reads_for_test() - before, 1);
    assert_eq!(has(NodeId(node.0 + 1), label), None);

    // A write reads its own pending node.
    let writing = db.begin_write().unwrap();
    let pending = writing.create_node(vec![label], props).unwrap();
    let read = writing.local_read();
    let pending = QueryReadProduct::node_has_label(&read, pending, label);
    assert_eq!(pending.unwrap(), Some(true));

    // A held record answers no more than the engine would.
    db.force_read_failures_for_test(true);
    let read = QueryReadProduct::node_has_label(&view, node, label);
    assert!(matches!(read, Err(StorageError::Io(_))), "{read:?}");
}

#[test]
fn a_write_answers_a_label_test_from_what_it_has_changed() {
    let owned = owned_db("label-pending", WriteLimits::default());
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let label = grax_core::LabelId(1);
    let relabelled = db.create_node(vec![label], PropMap::new()).unwrap();
    let deleted = db.create_node(vec![label], PropMap::new()).unwrap();
    let writing = db.begin_write().unwrap();
    let has = |node| {
        let read = writing.local_read();
        QueryReadProduct::node_has_label(&read, node, label).unwrap()
    };
    assert_eq!((has(relabelled), has(deleted)), (Some(true), Some(true)));
    writing.remove_label(relabelled, label).unwrap();
    writing.delete_node(deleted).unwrap();
    assert_eq!((has(relabelled), has(deleted)), (Some(false), None));
}

type Rows = Vec<(u64, u64, u32)>;

/// The outgoing rows of `node` through the iterator `share` holds.
fn shared_rows(view: &SnapshotRead, share: &mut AdjShare, node: NodeId, ty: Option<u32>) -> Rows {
    view.shared_cursor(share, true, node.0, ty, None)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// The same through an iterator of its own.
fn own_rows(view: &SnapshotRead, node: NodeId, ty: Option<u32>) -> Rows {
    let cursor = view.out_cursor(node.0, ty, None).unwrap();
    cursor.collect::<Result<_, _>>().unwrap()
}

/// How often `read` sought, and how many removed records it passed over.
fn moves(read: impl FnOnce()) -> (u64, u64) {
    use rocksdb::perf::{set_perf_stats, PerfContext, PerfMetric, PerfStatsLevel};
    set_perf_stats(PerfStatsLevel::EnableCount);
    let mut context = PerfContext::default();
    context.reset();
    read();
    (
        context.metric(PerfMetric::SeekOnMemtableCount),
        context.metric(PerfMetric::InternalDeleteSkippedCount),
    )
}

/// Nodes with the given numbers of outgoing relationships, their types alternating.
fn sources(db: &Database, degrees: &[usize]) -> Vec<(NodeId, Vec<EdgeId>)> {
    let writing = db.begin_write().unwrap();
    let to = writing.create_node(vec![], PropMap::new()).unwrap();
    let made = degrees
        .iter()
        .map(|degree| {
            let from = writing.create_node(vec![], PropMap::new()).unwrap();
            let edges = (0..*degree).map(|i| {
                let ty = RelTypeId(i as u32 % 2);
                writing.create_edge(from, to, ty, PropMap::new()).unwrap()
            });
            (from, edges.collect())
        })
        .collect();
    writing.commit().unwrap();
    made
}

#[test]
fn sources_share_one_iterator_in_any_order_and_get_their_own_rows() {
    let owned = owned_db("shared-adjacency", WriteLimits::default());
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let degrees: Vec<usize> = (0..40).map(|i| i % 4).collect();
    let nodes: Vec<NodeId> = sources(db, &degrees).iter().map(|s| s.0).collect();
    let view = db.snapshot_read().unwrap();
    let absent = NodeId(nodes[39].0 + 9);
    let ascending = || nodes.iter().copied();
    for ty in [None, Some(0), Some(1)] {
        let mut share = AdjShare::default();
        let order = ascending()
            .chain([absent, absent])
            .chain(ascending().rev())
            .chain(ascending().flat_map(|node| [node, node]))
            .chain(ascending().step_by(7));
        for node in order {
            let found = shared_rows(&view, &mut share, node, ty);
            assert_eq!(found, own_rows(&view, node, ty), "{node} {ty:?}");
        }
    }

    // One seek at the start of the shared iterator and one for the first source's own.
    let mut share = AdjShare::default();
    let shared = moves(|| {
        for node in ascending() {
            shared_rows(&view, &mut share, node, None);
        }
    });
    let own = moves(|| {
        for node in ascending() {
            own_rows(&view, node, None);
        }
    });
    assert_eq!(own.0, 40);
    assert!(shared.0 <= 3, "{shared:?}");
}

#[test]
fn removed_relationships_neither_end_a_source_early_nor_cost_more_than_a_bounded_walk() {
    let owned = owned_db("shared-removed", WriteLimits::default());
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    // A source, a long range to remove, one more source; then two sources to remove from.
    let made = sources(db, &[4, 4, 1000, 4, 600, 600]);
    let writing = db.begin_write().unwrap();
    let removed = made[2].1.iter();
    // Edge ids ascend within a type, so these are runs of keys: the first 200 and a middle 200.
    let by_key = |of: usize| {
        let mut edges = made[of].1.clone();
        edges.sort_by_key(|edge| {
            (
                made[of].1.iter().position(|e| e == edge).unwrap() % 2,
                edge.0,
            )
        });
        edges
    };
    let (front, middle) = (by_key(4), by_key(5));
    for edge in removed.chain(&front[..200]).chain(&middle[200..400]) {
        writing.delete_edge(*edge).unwrap();
    }
    writing.commit().unwrap();
    let view = db.snapshot_read().unwrap();
    let node = |of: usize| made[of].0;

    // Between two sources: the first's end is found through a bounded iterator.
    let mut share = AdjShare::default();
    shared_rows(&view, &mut share, node(0), None);
    let mut found = Vec::new();
    let shared = moves(|| {
        for of in [1, 3] {
            found.push(shared_rows(&view, &mut share, node(of), None));
        }
    });
    let own = moves(|| {
        for of in [1, 3] {
            own_rows(&view, node(of), None);
        }
    });
    assert_eq!(
        found,
        [
            own_rows(&view, node(1), None),
            own_rows(&view, node(3), None)
        ]
    );
    assert!(shared.1 > 0, "{shared:?}");
    assert!(shared.1 <= own.1 + 129, "{shared:?} {own:?}");

    // Inside a source's rows, before its first and between two.
    for of in [4, 5] {
        let mut share = AdjShare::default();
        shared_rows(&view, &mut share, node(0), None);
        let mut found = Vec::new();
        let skipped = moves(|| found = shared_rows(&view, &mut share, node(of), None));
        assert_eq!(found.len(), 400, "source {of}");
        assert_eq!(found, own_rows(&view, node(of), None), "source {of}");
        assert!(skipped.1 > 128, "it gave up: {skipped:?}");
    }
}

#[test]
fn a_share_is_charged_for_its_cursor_once_and_for_its_iterator_once() {
    let owned = owned_db("shared-charge", WriteLimits::default());
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let made = sources(db, &[2, 2, 2]);
    let view = db.snapshot_read().unwrap();
    // Room for two of the four a pair of shares asks for, and one more.
    let governor = MemoryGovernor::new(3 * 4096);
    let held = || governor.in_use_by(MemoryOwner::Query);
    let open = |share: &mut AdjShare, of: usize| {
        view.shared_cursor(share, true, made[of].0 .0, None, Some(&governor))
    };

    let (mut outer, mut inner) = (AdjShare::default(), AdjShare::default());
    let mut first = open(&mut outer, 0).unwrap();
    assert!(first.next().is_some());
    assert_eq!(held(), 4096);
    // A cursor open meanwhile, as under a nested expansion, has a charge of its own.
    open(&mut inner, 0).unwrap().for_each(drop);
    assert_eq!(held(), 2 * 4096);
    drop(first);
    for of in [1, 2, 0] {
        open(&mut outer, of).unwrap().for_each(drop);
        assert_eq!(held(), 3 * 4096, "cursor open or not");
    }
    assert!(matches!(
        open(&mut inner, 1),
        Err(StorageError::Resource(_))
    ));
    drop(outer);
    assert_eq!(held(), 4096);
    drop(inner);
    assert_eq!(held(), 0);
}

#[test]
fn a_shared_iterator_reports_a_failed_read_and_is_let_go_with_its_share() {
    let owned = owned_db("shared-release", WriteLimits::default());
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let made = sources(db, &[2, 2]);
    let governor = MemoryGovernor::new(1 << 20);
    let held = || governor.in_use_by(MemoryOwner::Query);
    let view = db.snapshot_read().unwrap();
    let mut share = AdjShare::default();
    let mut open = |node: NodeId| {
        view.shared_cursor(&mut share, true, node.0, None, Some(&governor))
            .unwrap()
    };
    open(made[0].0).for_each(drop);

    let mut failing = open(made[1].0);
    assert!(matches!(failing.next(), Some(Ok(_))));
    db.force_read_failures_for_test(true);
    let next = failing.next();
    assert!(matches!(next, Some(Err(StorageError::Io(_)))), "{next:?}");
    assert!(failing.next().is_none());
    db.force_read_failures_for_test(false);
    drop(failing);

    // Left early, then kept by the share alone.
    assert!(open(made[1].0).next().is_some());
    drop(view);
    assert_eq!(db.lease_observation_for_test().live_leases, 1);
    assert!(held() > 0);
    drop(share);
    assert_eq!(db.lease_observation_for_test().live_leases, 0);
    assert_eq!(held(), 0);
}

#[test]
fn a_share_used_for_both_directions_gives_each_its_own_rows() {
    let owned = owned_db("shared-directions", WriteLimits::default());
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let writing = db.begin_write().unwrap();
    let [seven, eight, nine] = [(); 3].map(|()| {
        let props = PropMap::new();
        writing.create_node(vec![], props).unwrap()
    });
    let ty = RelTypeId(0);
    let out = writing
        .create_edge(seven, eight, ty, PropMap::new())
        .unwrap();
    let inc = writing
        .create_edge(nine, seven, ty, PropMap::new())
        .unwrap();
    writing.commit().unwrap();
    let view = db.snapshot_read().unwrap();
    let mut share = AdjShare::default();
    let mut rows = |outgoing| -> Rows {
        let cursor = view.shared_cursor(&mut share, outgoing, seven.0, None, None);
        cursor.unwrap().collect::<Result<_, _>>().unwrap()
    };
    let (out, inc) = ([(out.0, eight.0, ty.0)], [(inc.0, nine.0, ty.0)]);
    for outgoing in [true, true, false, false, true, false] {
        assert_eq!(rows(outgoing), if outgoing { out } else { inc });
    }
}

#[test]
fn a_source_left_part_read_or_at_the_end_of_the_family_is_read_again_in_full() {
    let owned = owned_db("shared-again", WriteLimits::default());
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    // The last node: its rows are the last of the family.
    let (node, edges) = sources(db, &[0, 3]).pop().unwrap();
    let view = db.snapshot_read().unwrap();
    // Types alternate, so by key: edges 0 and 2 of type 0, then edge 1 of type 1.
    let all = [edges[0], edges[2], edges[1]].map(|edge| edge.0);
    let typed = |ty| own_rows(&view, node, Some(ty));
    for read in 0..=4 {
        let mut share = AdjShare::default();
        // The first source reads through its own iterator: warm the share.
        shared_rows(&view, &mut share, node, None);
        for ty in [None, Some(0), Some(1)] {
            // Dropped before a row, on each row, and after it ran off the family's end.
            let mut left = view
                .shared_cursor(&mut share, true, node.0, None, None)
                .unwrap();
            for _ in 0..read {
                left.next();
            }
            drop(left);
            if let Some(ty) = ty {
                let found = shared_rows(&view, &mut share, node, Some(ty));
                assert_eq!(found, typed(ty), "after {read} rows, type {ty}");
            }
            let found = shared_rows(&view, &mut share, node, None);
            let found: Vec<u64> = found.iter().map(|row| row.0).collect();
            assert_eq!(found, all, "after {read} rows, then {ty:?}");
        }
    }
}

#[test]
fn a_kept_iterator_counts_among_the_open_snapshots() {
    let limits = WriteLimits {
        max_open_read_txns: 1,
        ..WriteLimits::default()
    };
    let owned = owned_db("shared-counted", limits);
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let made = sources(db, &[2, 2]);
    let view = db.snapshot_read().unwrap();
    let mut share = AdjShare::default();
    for (node, _) in &made {
        shared_rows(&view, &mut share, *node, None);
    }
    drop(view);
    let refused = db.snapshot_read().err();
    assert!(refused.is_some(), "the kept iterator holds the one place");
    drop(share);
    assert!(db.snapshot_read().is_ok());
}

#[test]
fn ascending_node_reads_go_through_one_iterator_which_is_let_go() {
    use rocksdb::perf::{set_perf_stats, PerfContext, PerfMetric, PerfStatsLevel};
    let owned = owned_db("ascending-reads", WriteLimits::default());
    let borrowed = owned.borrow();
    let db = borrowed.handle();
    let key = grax_core::PropKeyId(1);
    let ids: Vec<NodeId> = (0..400)
        .map(|i| {
            db.create_node(vec![], PropMap::from([(key, Value::Int(i))]))
                .unwrap()
        })
        .collect();
    let deleted = |i: usize| i % 7 == 3;
    for i in (0..400).filter(|i| deleted(*i)) {
        db.delete_node(ids[i]).unwrap();
    }
    let view = db.snapshot_read().unwrap();
    // Committed after the view was taken: its iterator must see none of it.
    let writing = db.begin_write().unwrap();
    for i in (0..400).filter(|i| !deleted(*i) && i % 5 == 0) {
        writing.set_node_prop(ids[i], key, Value::Int(-1)).unwrap();
    }
    for i in (0..400).filter(|i| !deleted(*i) && i % 5 == 1) {
        writing.delete_node(ids[i]).unwrap();
    }
    writing.commit().unwrap();
    let read = |i: usize| {
        let found = QueryReadProduct::node_property(&view, ids[i], key).unwrap();
        let expected = (!deleted(i)).then_some(Some(i as i64));
        let found = found.map(|value| match value {
            Some(Value::Int(v)) => Some(v),
            _ => None,
        });
        assert_eq!(found, expected, "node {i}");
    };
    let open = || view.record_iterator_open_for_test();

    set_perf_stats(PerfStatsLevel::EnableCount);
    let mut context = PerfContext::default();
    context.reset();
    read(0);
    read(1);
    assert!(!open());
    (2..300).for_each(read);
    assert!(open());
    let gets = context.metric(PerfMetric::GetFromMemtableCount);
    assert!(gets <= 3, "gets: {gets}");

    // A held iterator answers no more than the engine would.
    db.force_read_failures_for_test(true);
    let failed = QueryReadProduct::node_property(&view, ids[301], key);
    assert!(matches!(failed, Err(StorageError::Io(_))), "{failed:?}");
    db.force_read_failures_for_test(false);

    read(5);
    assert!(!open(), "an earlier node ends the run");
    (6..100).for_each(read);
    assert!(open());
    QueryReadProduct::scan_ended(&view);
    assert!(!open(), "so does the end of the scan");

    // Nodes far apart: seeking stops paying, and it is some time before the next attempt.
    let before = db.iterators_opened_for_test();
    (100..340).step_by(10).for_each(read);
    assert!(!open());
    assert_eq!(db.iterators_opened_for_test(), before + 1);
    QueryReadProduct::forget_records(&view);
    assert!(!open());

    // A record too long to keep, asked for twice before the scan moves on.
    let text = |i: usize| format!("{i}{}", "x".repeat(3000));
    let long: Vec<NodeId> = (0..10)
        .map(|i| {
            let props = PropMap::from([(key, Value::Str(text(i)))]);
            db.create_node(vec![], props).unwrap()
        })
        .collect();
    let view = db.snapshot_read().unwrap();
    context.reset();
    for (i, id) in long.iter().enumerate().flat_map(|pair| [pair; 2]) {
        let found = QueryReadProduct::node_property(&view, *id, key).unwrap();
        assert!(
            matches!(&found, Some(Some(Value::Str(s))) if *s == text(i)),
            "node {i}"
        );
    }
    assert!(view.record_iterator_open_for_test());
    let gets = context.metric(PerfMetric::GetFromMemtableCount);
    assert!(gets <= 6, "gets: {gets}");
}

/// Records 1 to 300 in one table file, their contents too mixed to shrink, with one byte of its
/// middle damaged. With `overwritten` every record is written again afterwards: a point read is
/// then answered by the newer copy, and only an iterator, which merges both, meets the damage.
fn damaged_middle(path: &std::path::Path, overwritten: bool) {
    drop(Database::create_with_limits(path, WriteLimits::default()).unwrap());
    let mut state = 1u64;
    let mut letter = move || {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        char::from(b'!' + (state >> 57) as u8 % 90)
    };
    let rows: Vec<Row> = (1..=300u64)
        .map(|id| {
            let text = Value::Str((0..1000).map(|_| letter()).collect());
            let record = crate::record::NodeRecord {
                labels: vec![],
                props: PropMap::from([(PropKeyId(1), text)]),
            };
            let value = crate::record::encode(&record).unwrap();
            (CfId::Nodes, id.to_be_bytes().to_vec(), value)
        })
        .collect();
    crate::kv::plant_rows_for_test(path, &rows);
    crate::kv::damage_nodes_tables_at_for_test(path, 150_000);
    if overwritten {
        crate::kv::plant_rows_for_test(path, &rows);
    }
}

#[test]
fn an_engine_error_under_the_iterator_is_the_reads_result_and_is_latched() {
    let open = |overwritten| {
        let target = TemporaryDatabaseTarget::reserve("iterator-error").unwrap();
        OwnedTemporaryDatabase::create(&TemporaryCleanupAuthority::new(target), |path| {
            damaged_middle(path, overwritten);
            Database::open_uncompacted_for_test(path, true)
        })
        .unwrap()
    };
    let read = |view: &SnapshotRead, id: u64| {
        QueryReadProduct::node_property(view, NodeId(id), PropKeyId(1)).map(drop)
    };
    // The last record before the damaged block.
    let owned = open(false);
    let view = owned.handle().snapshot_read().unwrap();
    let damaged = (1..=300).find(|id| read(&view, *id).is_err()).unwrap();
    let last_good = damaged - 1;
    drop(view);
    owned.close().unwrap();

    let approaches: [(&str, Vec<u64>, u64); 3] = [
        ("opening", vec![last_good - 1, last_good], last_good + 3),
        ("step", (last_good - 3..=last_good).collect(), last_good + 1),
        (
            "seek",
            (last_good - 103..=last_good - 100).collect(),
            last_good + 3,
        ),
    ];
    for (name, before, beyond) in approaches {
        let owned = open(true);
        let db = owned.handle();
        let view = db.snapshot_read().unwrap();
        for id in before {
            read(&view, id).expect(name);
        }
        db.create_node(vec![], PropMap::new()).expect(name);
        let failed = read(&view, beyond);
        assert!(
            matches!(failed, Err(StorageError::Corrupt(_))),
            "{name}: {failed:?}"
        );
        assert!(!view.record_iterator_open_for_test(), "{name}");
        let refused = db.create_node(vec![], PropMap::new());
        assert!(
            matches!(refused, Err(StorageError::WriteRefused { .. })),
            "{name}: {refused:?}"
        );
        drop(view);
        owned.close().unwrap();
    }
}
