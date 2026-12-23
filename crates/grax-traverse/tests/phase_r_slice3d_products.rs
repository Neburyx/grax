//! `phase_r_slice3d_products`: the operators over explicit
//! read products, on real persisted state.
//!
//! Tier 3 coverage: (snapshot and local scans with literal
//! ordered ids, pending create and delete visibility, unchanged snapshot registration, a typed
//! governor refusal; `Expand` over explicit snapshot and local topologies; `ApplySeek` with a lazy
//! callback over the product's label cursor, without `grax-index`; `SetProp::Replace` over an
//! explicit `LocalRead`) and (one test, one
//! authority, owned database and borrowed view; every product ended before the checked close).

use std::cell::Cell;

use grax_core::{
    Direction, EdgeId, LabelId, MemoryGovernor, MemoryOwner, NodeId, PropKeyId, PropMap, RelTypeId,
    Value,
};
use grax_storage::{
    CommitOutcome, IndexReadProduct, MaintenanceProgress, QueryReadProduct, StorageError,
};
use grax_storage::{Database, LocalRead};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{StoreProductTopology, Topology, TopologyError};
use grax_traverse::{
    AllNodesScan, AppliedSeekFn, ApplySeek, Caps, EvalCell, ExecCtx, Expand, Frame, LabelScan,
    NoProfile, NodesByIds, OpId, Operator, SetItemSpec, SetProp, TraverseError,
};

const PERSON: LabelId = LabelId(1);
const KNOWS: RelTypeId = RelTypeId(1);

fn ctx(gov: &MemoryGovernor) -> ExecCtx<'_, NoProfile> {
    ExecCtx::new(&NoProfile, gov, Caps::default())
}

/// The ids an `AllNodesScan` (no label) or a `LabelScan` over `read` binds, in order.
fn scan<R: QueryReadProduct>(read: &R, label: Option<LabelId>) -> Vec<u64> {
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ctx(&gov);
    let mut op: Box<dyn Operator<NoProfile> + '_> = match label {
        Some(label) => Box::new(LabelScan::new(OpId(0), read, label, 0)),
        None => Box::new(AllNodesScan::new(OpId(0), read, 0)),
    };
    let mut frame = Frame::new(1, 0);
    let mut ids = Vec::new();
    while op.next(&mut frame, &ctx).expect("scan") {
        ids.push(frame.node_at(0).expect("a node").get());
    }
    ids
}

/// `Expand(Outgoing)` from `from`: its `(node, edge)` rows in order, or its error.
fn expand<T: Topology>(topo: &T, from: NodeId) -> Result<Vec<(u64, u64)>, TraverseError> {
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ctx(&gov);
    let mut op = Expand::new(
        OpId(1),
        Box::new(NodesByIds::new(OpId(0), vec![from], 0)),
        topo,
        0,
        1,
        2,
        Direction::Outgoing,
        Some(KNOWS),
    );
    let mut frame = Frame::new(3, 8);
    let mut rows = Vec::new();
    while op.next(&mut frame, &ctx)? {
        match (frame.get(1), frame.get(2)) {
            (EvalCell::NodeRef(n), EvalCell::EdgeRef(e)) => rows.push((n.get(), e.get())),
            other => panic!("unexpected cells {other:?}"),
        }
    }
    assert!(matches!(op.next(&mut frame, &ctx), Ok(false)), "fused");
    Ok(rows)
}

fn props_of(read: &impl QueryReadProduct, id: NodeId, db: grax_core::DatabaseId) -> String {
    let node = QueryReadProduct::node(read, id, db)
        .expect("read")
        .expect("present");
    format!("{:?}", node.props)
}

fn text(s: &str) -> Value {
    Value::Str(s.into())
}

#[test]
fn explicit_snapshot_and_local_products() {
    let target = TemporaryDatabaseTarget::reserve("slice3d-products").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |p| Database::create(p)).expect("db");
    let db = owned.handle();
    let dbid = db.database_id();
    let person = |name: &str| {
        let props = PropMap::from([(PropKeyId(0), text(name))]);
        db.create_node(vec![PERSON], props).expect("person")
    };
    let (p0, p1, p2) = (person("p0"), person("p1"), person("p2"));
    let x = db.create_node(Vec::new(), PropMap::new()).expect("x");
    let knows = |a, b| db.create_edge(a, b, KNOWS, PropMap::new()).expect("knows");
    let (e1, e2) = (knows(p0, p1), knows(p0, p2));
    assert_eq!(
        [p0, p1, p2, x],
        [NodeId(0), NodeId(1), NodeId(2), NodeId(3)]
    );
    assert_eq!([e1, e2], [EdgeId(0), EdgeId(1)]);

    // The explicit snapshot: one registered read.
    let snap = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    assert_eq!(db.open_read_txn_count(), 1);
    assert_eq!(scan(snap.read(), None), [0, 1, 2, 3]);
    assert_eq!(scan(snap.read(), Some(PERSON)), [0, 1, 2]);

    // The explicit local read sees the write's pending create and delete; the snapshot does not,
    // and the local read registers no read.
    let write = db.begin_write().expect("write");
    let p4 = write
        .create_node(vec![PERSON], PropMap::new())
        .expect("pending person");
    write.delete_node(x).expect("pending delete");
    let e4 = write
        .create_edge(p0, p4, KNOWS, PropMap::new())
        .expect("pending edge");
    assert_eq!((p4, e4), (NodeId(4), EdgeId(2)));
    let local = StoreProductTopology::new(write.local_read());
    assert_eq!(scan(local.read(), None), [0, 1, 2, 4]);
    assert_eq!(scan(local.read(), Some(PERSON)), [0, 1, 2, 4]);
    assert_eq!(scan(snap.read(), None), [0, 1, 2, 3]);
    assert_eq!(db.open_read_txn_count(), 1);

    // A typed governor refusal: the topology's cursor charge, owner `Query`.
    let starved = StoreProductTopology::with_governor(write.local_read(), MemoryGovernor::new(0));
    match expand(&starved, p0) {
        Err(TraverseError::Topology(TopologyError::Storage(StorageError::Resource(limit)))) => {
            assert_eq!(limit.owner, MemoryOwner::Query);
        }
        other => panic!("expected a governor refusal, got {other:?}"),
    }
    drop(starved);

    // `Expand`: the pending edge is seen through the local topology only.
    assert_eq!(expand(&snap, p0).expect("snapshot"), [(1, 0), (2, 1)]);
    assert_eq!(expand(&local, p0).expect("local"), [(1, 0), (2, 1), (4, 2)]);

    // `ApplySeek`: the seek is a lazy callback over the local product's label cursor; it is called
    // once per driving row, only when the operator first runs.
    let calls = Cell::new(0);
    let seek: AppliedSeekFn<'_, NoProfile> = Box::new(|_, ctx| {
        calls.set(calls.get() + 1);
        let cursor = local
            .read()
            .label_cursor(PERSON.get(), Some(ctx.governor))?;
        Ok(Box::new(cursor.map(|id| Ok(NodeId(id?)))))
    });
    let driving = Box::new(LabelScan::new(OpId(0), snap.read(), PERSON, 0));
    let mut apply = ApplySeek::new(OpId(1), driving, 1, seek, None);
    assert_eq!(calls.get(), 0, "building the operator calls nothing");
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ctx(&gov);
    let mut frame = Frame::new(2, 0);
    let mut pairs = Vec::new();
    while apply.next(&mut frame, &ctx).expect("apply") {
        assert_eq!(
            calls.get(),
            3,
            "one call per driving row, all before the first row"
        );
        let pair = (
            frame.node_at(0).expect("driving"),
            frame.node_at(1).expect("candidate"),
        );
        pairs.push((pair.0.get(), pair.1.get()));
    }
    let expected: Vec<(u64, u64)> = [0, 1, 2]
        .into_iter()
        .flat_map(|d| [0, 1, 2, 4].map(|c| (d, c)))
        .collect();
    assert_eq!(pairs, expected, "driving order, then candidate order");
    drop(apply);

    // The write read: `Replace` over the explicit `LocalRead` clears a key that is pending only.
    write
        .set_node_prop(p0, PropKeyId(9), Value::Int(9))
        .expect("pending key");
    let local_read: &LocalRead<'_> = local.read();
    let items = vec![SetItemSpec::Replace {
        slot: 0,
        props: vec![(
            PropKeyId(0),
            Box::new(|_: &Frame| Ok(EvalCell::Value(text("a")))) as _,
        )],
    }];
    let mut set = SetProp::new(
        OpId(2),
        Box::new(NodesByIds::new(OpId(0), vec![p0], 0)),
        items,
        &write,
        local_read,
        dbid,
    );
    let mut frame = Frame::new(1, 0);
    assert!(set.next(&mut frame, &ctx).expect("set"));
    assert!(!set.next(&mut frame, &ctx).expect("end"));
    drop(set);
    let replaced = PropMap::from([(PropKeyId(0), text("a"))]);
    assert_eq!(props_of(local_read, p0, dbid), format!("{replaced:?}"));
    let seeded = PropMap::from([(PropKeyId(0), text("p0"))]);
    assert_eq!(props_of(snap.read(), p0, dbid), format!("{seeded:?}"));

    // Rollback: the historical snapshot is unchanged, and so is the store.
    drop(local);
    write.rollback();
    assert_eq!(scan(snap.read(), None), [0, 1, 2, 3]);
    assert_eq!(props_of(snap.read(), p0, dbid), format!("{seeded:?}"));
    let after = db.snapshot_read().expect("a fresh snapshot");
    assert_eq!(scan(&after, Some(PERSON)), [0, 1, 2]);
    assert_eq!(expand(&snap, p0).expect("snapshot"), [(1, 0), (2, 1)]);
    drop((after, snap));
    assert_eq!(db.open_read_txn_count(), 0);
    owned.close().expect("checked close");
}

/// A partial completion is a storage failure like any other on the write path: wrapped whole, with
/// its cause's code.
#[test]
fn a_partial_completion_is_wrapped_with_its_causes_code() {
    let failure = StorageError::PartialCompletion {
        done: MaintenanceProgress::Pruned(3),
        outcome: CommitOutcome::Unknown,
        cause: Box::new(StorageError::NoSpace),
    };
    let mapped = grax_traverse::map_write_error(failure);
    assert_eq!(mapped.code(), grax_core::ErrorCode::IoError);
    assert!(matches!(
        mapped,
        TraverseError::Storage(StorageError::PartialCompletion { .. })
    ));
}
