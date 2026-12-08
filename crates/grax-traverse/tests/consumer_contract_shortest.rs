//! The shortest-path surface (inventory §1c, `ShortestPath` row).
//!
//! No consumer builds `ShortestPath` yet (inventory §3.2): the owner's OV-5 signature is the
//! contract, and V7's `Plan::shortest_path` must use the same argument order. A missing member,
//! bound or signature is a compile error here; behaviour is proven by the operator's own tests.

use grax_core::{Direction, EdgeId, MemoryGovernor, NodeId, PropMap, RelTypeId};
use grax_storage::{Database, SnapshotRead};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{StoreProductTopology, Topology};
use grax_traverse::{
    Caps, CollectProfile, EvalCell, ExecCtx, Frame, NodesByIds, OpId, Operator, ProfileSink,
    ShortestPath,
};

type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

/// OV-5: `ShortestPath::new(id, child, topology, from, to, path_slot, direction, rel_type, max)`,
/// generic over `T: Topology + ?Sized` and boxed into value position like every operator.
#[allow(clippy::too_many_arguments)]
fn shortest_path<'t, P: ProfileSink + 't, T: Topology + ?Sized>(
    id: OpId,
    child: BoxedOp<'t, P>,
    topology: &'t T,
    from: usize,
    to: usize,
    path_slot: usize,
    rel_type: Option<RelTypeId>,
    max: usize,
) -> BoxedOp<'t, P> {
    Box::new(ShortestPath::new(
        id,
        child,
        topology,
        from,
        to,
        path_slot,
        Direction::Outgoing,
        rel_type,
        max,
    ))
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
    let mut op = shortest_path(OpId(2), child, topology, 0, 1, 2, Some(RelTypeId(0)), 64);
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
