//! The shortest-path surface (inventory §1c, `ShortestPath` row).
//!
//! No consumer builds `ShortestPath` yet (inventory §3.2), so the owner's OV-5 shape, as the V3b
//! division fixes it, is the contract that V7's `Plan::shortest_path` must follow:
//! - `ShortestPath::new(id, child, topology, from, to, path_slot, direction, rel_type, max)`, generic
//!   over `T: Topology + ?Sized` (F2).
//! - `from` and `to` are input slots, both read per input row and never written; a non-node in
//!   either is `SlotNotNode(slot)`. Only `path_slot` is written (F3).
//! - Per input row, at most one path: the fewest relationships (at most `max`, itself capped by
//!   `max_path_len`) in `direction`, optionally of one type, found breadth-first; ties go to the
//!   neighbor the topology yields first. `from == to` is the zero-hop path; no path, no row (D-2,
//!   D-3). Edges are in walk order from `from`, never reversed (D-1).
//! - A relationship already bound in the uniqueness scope is not walked; the path's relationships
//!   are bound on the trail while its row is live (D-4).
//! - The frontier is charged to `MemoryOwner::Query` and released before each row returns (D-5).
//!
//! A missing member, bound or signature is a compile error here; behaviour is proven by the
//! operator's own tests.

use grax_core::{
    DatabaseId, Direction, EdgeId, MemoryGovernor, NodeId, PropMap, RelTypeId, ResultCell,
};
use grax_storage::{Database, QueryReadProduct, SnapshotRead};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{StoreProductTopology, Topology, TopologyImpl};
use grax_traverse::{
    AllNodesScan, Caps, CollectProfile, EvalCell, ExecCtx, Expand, Frame, MaterializeResults,
    NoProfile, NodesByIds, OpId, Operator, ProfileSink, Project, ProjectFn, ShortestPath, Timed,
    TraverseError,
};

type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

/// Every operator optionally under `Timed`, as the expansion surface builds them.
fn maybe_timed<'t, P: ProfileSink + 't>(
    timed: bool,
    id: OpId,
    op: BoxedOp<'t, P>,
) -> BoxedOp<'t, P> {
    if timed {
        Box::new(Timed::new(id, op))
    } else {
        op
    }
}

/// OV-5: `ShortestPath::new(id, child, topology, from, to, path_slot, direction, rel_type, max)`,
/// generic over `T: Topology + ?Sized` and boxed into value position like every operator.
#[allow(clippy::too_many_arguments)]
fn shortest_path<'t, P: ProfileSink + 't, T: Topology + ?Sized>(
    timed: bool,
    id: OpId,
    child: BoxedOp<'t, P>,
    topology: &'t T,
    from: usize,
    to: usize,
    path_slot: usize,
    direction: Direction,
    rel_type: Option<RelTypeId>,
    max: usize,
) -> BoxedOp<'t, P> {
    maybe_timed(
        timed,
        id,
        Box::new(ShortestPath::new(
            id, child, topology, from, to, path_slot, direction, rel_type, max,
        )),
    )
}

/// The path edges per row: `to` (slot 1) is bound once before the drive, and the child binds each
/// of `froms` into slot 0.
fn path_edges<T: Topology + ?Sized>(
    topology: &T,
    froms: Vec<NodeId>,
    to: NodeId,
) -> Vec<Vec<EdgeId>> {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(3);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let mut frame = Frame::new(3, 64);
    let mut bind_to = NodesByIds::new(OpId(0), vec![to], 1);
    assert!(Operator::next(&mut bind_to, &mut frame, &ctx).expect("bind to"));
    let child: BoxedOp<'_, CollectProfile> = Box::new(NodesByIds::new(OpId(1), froms, 0));
    let out = Direction::Outgoing;
    let t0 = Some(RelTypeId(0));
    let mut op = shortest_path(false, OpId(2), child, topology, 0, 1, 2, out, t0, 64);
    let mut out = Vec::new();
    while op.next(&mut frame, &ctx).expect("drive") {
        match frame.get(2) {
            EvalCell::PathRef { edges, .. } => out.push(edges.clone()),
            other => panic!("not a path: {other:?}"),
        }
    }
    out
}

#[test]
fn shortest_path_shape() {
    let target = TemporaryDatabaseTarget::reserve("mirror-shortest").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let a = db.create_node(Vec::new(), PropMap::new()).expect("node");
    let b = db.create_node(Vec::new(), PropMap::new()).expect("node");
    let c = db.create_node(Vec::new(), PropMap::new()).expect("node");
    let ab = db
        .create_edge(a, b, RelTypeId(0), PropMap::new())
        .expect("a->b");
    let bc = db
        .create_edge(b, c, RelTypeId(0), PropMap::new())
        .expect("b->c");
    let store: StoreProductTopology<SnapshotRead> =
        StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    assert_eq!(path_edges(&store, vec![a, c], c), [vec![ab, bc], vec![]]);
}

/// The path's edges as a list, in walk order.
fn path_column<'t, P: ProfileSink + 't>(
    timed: bool,
    id: OpId,
    op: BoxedOp<'t, P>,
    path_slot: usize,
    column: usize,
) -> BoxedOp<'t, P> {
    let item: ProjectFn<'t> = Box::new(move |frame: &Frame| match frame.get(path_slot) {
        EvalCell::PathRef { edges, .. } => Ok(EvalCell::List(
            edges.iter().copied().map(EvalCell::EdgeRef).collect(),
        )),
        _ => Err(TraverseError::Dangling("shortest path slot")),
    });
    maybe_timed(
        timed,
        id,
        Box::new(Project::new(id, op, vec![(column, item)])),
    )
}

/// scan(x) → `Expand` (x)-[e]->(y), binding `to` → `ShortestPath` x ⇒ y (at most 2 relationships)
/// → the path's edges, every operator through `maybe_timed`, into `MaterializeResults`. `e` is in
/// the uniqueness scope, so each path must avoid the relationship that bound its `to`.
fn compile<'t, P: ProfileSink + 't, R: QueryReadProduct, T: Topology + ?Sized>(
    view: &'t R,
    topology: &'t T,
    db: DatabaseId,
    timed: bool,
) -> MaterializeResults<'t, P, R> {
    let out = Direction::Outgoing;
    let scan = maybe_timed(
        timed,
        OpId(0),
        Box::new(AllNodesScan::new(OpId(0), view, 0)),
    );
    let hop = maybe_timed(
        timed,
        OpId(1),
        Box::new(Expand::new(OpId(1), scan, topology, 0, 1, 2, out, None)),
    );
    let path = shortest_path(timed, OpId(2), hop, topology, 0, 1, 3, out, None, 2);
    let named = path_column(timed, OpId(3), path, 3, 4);
    MaterializeResults::from_product(OpId(4), named, view, db, vec![4], Frame::new(5, 8))
}

/// Each row's single column as edge ids.
fn edge_lists(batch: &grax_core::RowBatch) -> Vec<Vec<EdgeId>> {
    let edges = |cell: &ResultCell| match cell {
        ResultCell::List(items) => items
            .iter()
            .map(|item| match item {
                ResultCell::Edge(edge) => edge.id,
                other => panic!("not an edge: {other:?}"),
            })
            .collect(),
        other => panic!("not a list: {other:?}"),
    };
    batch.rows().iter().map(|row| edges(&row[0])).collect()
}

/// The batches per timed arm, then a `NoProfile` run.
fn run_flow<T: Topology + ?Sized>(
    view: &SnapshotRead,
    topology: &T,
    db: DatabaseId,
) -> Vec<Vec<Vec<EdgeId>>> {
    let mut runs = Vec::new();
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(5);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let batch = compile(view, topology, db, timed)
            .into_batch(&ctx)
            .expect("drive");
        runs.push(edge_lists(&batch));
        assert_eq!(profile.rows_for(OpId(1)), 4, "one row per relationship");
        assert_eq!(profile.rows_for(OpId(2)), 2);
        drop(batch);
        assert_eq!(gov.in_use(), 0, "every charge released");
    }
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let mat = compile::<NoProfile, _, _>(view, topology, db, false);
    runs.push(edge_lists(&mat.into_batch(&ctx).expect("drive")));
    runs
}

#[test]
fn compile_flow_runs_over_both_backings() {
    let target = TemporaryDatabaseTarget::reserve("mirror-shortest-flow").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let [a, b, c] = [(); 3].map(|_| db.create_node(Vec::new(), PropMap::new()).expect("node"));
    let rel = |from, to| {
        db.create_edge(from, to, RelTypeId(0), PropMap::new())
            .expect("edge")
    };
    let (ab, ac, cb, bc) = (rel(a, b), rel(a, c), rel(c, b), rel(b, c));
    // a→b bound: a⇒b goes round through c; a→c bound: through b; b→c and c→b bound: no other way.
    let expected = vec![vec![vec![ac, cb], vec![ab, bc]]; 3];

    let view = db.snapshot_read().expect("snapshot");
    let db_id = db.database_id();
    let store: StoreProductTopology<SnapshotRead> =
        StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let selector: TopologyImpl<SnapshotRead> =
        TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    assert_eq!(run_flow(&view, &store, db_id), expected);
    assert_eq!(run_flow(&view, &selector, db_id), expected);
}
