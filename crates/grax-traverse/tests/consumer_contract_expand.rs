//! The expansion surface (inventory §1c) as `grax-query` builds it.
//!
//! Each shape cites the consumer line it mirrors (`grax-query/src/` unless the path says
//! otherwise). A missing member, bound or signature is a compile error here. Behaviour is proven by
//! each operator's own tests; the assertions here only keep every shape reached from a test.

use grax_core::{Direction, EdgeId, MemoryGovernor, NodeId, PropMap, RelTypeId};
use grax_storage::{Database, SnapshotRead};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{StoreProductTopology, Topology, TopologyImpl};
use grax_traverse::{
    Caps, CollectProfile, EvalCell, ExecCtx, Expand, Frame, NodesByIds, OpId, Operator,
    ProfileSink, Timed,
};

/// `execute.rs:2657`.
type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

/// `execute.rs:2771-2777`.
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

/// The planner's slot newtype (`from.0`, `to.0`).
#[derive(Clone, Copy)]
struct Slot(usize);

/// `execute.rs:4363-4370`.
enum BoundRelType {
    Known(RelTypeId),
    Any,
}

fn rel_ty(rt: &BoundRelType) -> Option<RelTypeId> {
    match rt {
        BoundRelType::Known(id) => Some(*id),
        BoundRelType::Any => None,
    }
}

/// `execute.rs:3038-3049`: `self.maybe_timed(id, Box::new(Expand::new(id, child, self.topology,
/// from.0, to.0, edge_slot, *direction, rel_ty(rel_type))))`, with `T: Topology + ?Sized`
/// (`:2665-2694`).
#[allow(clippy::too_many_arguments)]
fn expand<'t, P: ProfileSink + 't, T: Topology + ?Sized>(
    timed: bool,
    id: OpId,
    child: BoxedOp<'t, P>,
    topology: &'t T,
    from: Slot,
    to: Slot,
    edge_slot: usize,
    direction: &Direction,
    rel_type: &BoundRelType,
) -> BoxedOp<'t, P> {
    maybe_timed(
        timed,
        id,
        Box::new(Expand::new(
            id,
            child,
            topology,
            from.0,
            to.0,
            edge_slot,
            *direction,
            rel_ty(rel_type),
        )),
    )
}

fn drive_one<T: Topology + ?Sized>(
    topology: &T,
    a: NodeId,
    rel_type: &BoundRelType,
) -> Vec<(NodeId, EdgeId)> {
    let mut rows = Vec::new();
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let child: BoxedOp<'_, CollectProfile> = Box::new(NodesByIds::new(OpId(0), vec![a], 0));
        let mut op = expand(
            timed,
            OpId(1),
            child,
            topology,
            Slot(0),
            Slot(1),
            2,
            &Direction::Outgoing,
            rel_type,
        );
        let mut frame = Frame::new(3, 8);
        while op.next(&mut frame, &ctx).expect("pull") {
            match (frame.get(1), frame.get(2)) {
                (EvalCell::NodeRef(n), EvalCell::EdgeRef(e)) => rows.push((*n, *e)),
                other => panic!("unexpected cells {other:?}"),
            }
        }
    }
    rows
}

#[test]
fn expand_shape() {
    let target = TemporaryDatabaseTarget::reserve("mirror-expand").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let a = db.create_node(Vec::new(), PropMap::new()).expect("node");
    let b = db.create_node(Vec::new(), PropMap::new()).expect("node");
    let e = db
        .create_edge(a, b, RelTypeId(4), PropMap::new())
        .expect("edge");

    let store: StoreProductTopology<SnapshotRead> =
        StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let selector: TopologyImpl<SnapshotRead> =
        TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    for rel_type in [BoundRelType::Known(RelTypeId(4)), BoundRelType::Any] {
        assert_eq!(drive_one(&store, a, &rel_type), [(b, e), (b, e)]);
        assert_eq!(drive_one(&selector, a, &rel_type), [(b, e), (b, e)]);
    }
}
