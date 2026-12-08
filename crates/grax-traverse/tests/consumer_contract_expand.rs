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
    Caps, CollectProfile, EvalCell, ExecCtx, Expand, ExpandInto, Frame, IntoTarget, NodesByIds,
    OpId, Operator, ProfileSink, Timed,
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

/// `physical.rs:52` `PhysicalCloseTarget`, the `Slot` arm (`BuildSet` lands with `IntoTarget::Set`).
enum CloseTarget {
    Slot(Slot),
}

/// `execute.rs:3056-3104`: the target becomes `(IntoTarget::Node(s.0), s.0)`, then
/// `self.maybe_timed(id, Box::new(ExpandInto::new(id, child, self.topology, from.0, edge_slot,
/// *direction, rel_ty(rel_type), into_target)))`; `node_slot` feeds the target's checks.
#[allow(clippy::too_many_arguments)]
fn expand_into<'t, P: ProfileSink + 't, T: Topology + ?Sized>(
    timed: bool,
    id: OpId,
    child: BoxedOp<'t, P>,
    topology: &'t T,
    from: Slot,
    target: &CloseTarget,
    edge_slot: usize,
    direction: &Direction,
    rel_type: &BoundRelType,
) -> (BoxedOp<'t, P>, usize) {
    let (into_target, node_slot) = match target {
        CloseTarget::Slot(s) => (IntoTarget::Node(s.0), s.0),
    };
    let op = maybe_timed(
        timed,
        id,
        Box::new(ExpandInto::new(
            id,
            child,
            topology,
            from.0,
            edge_slot,
            *direction,
            rel_ty(rel_type),
            into_target,
        )),
    );
    (op, node_slot)
}

/// a -> b -> a: scan(a), expand to b, close back onto a; the closing edge per timed arm.
fn close_back<T: Topology + ?Sized>(topology: &T, a: NodeId) -> Vec<EdgeId> {
    let mut closing = Vec::new();
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let scan: BoxedOp<'_, CollectProfile> = Box::new(NodesByIds::new(OpId(0), vec![a], 0));
        let out = Direction::Outgoing;
        let any = BoundRelType::Any;
        let child = expand(
            timed,
            OpId(1),
            scan,
            topology,
            Slot(0),
            Slot(1),
            2,
            &out,
            &any,
        );
        let target = CloseTarget::Slot(Slot(0));
        let (mut op, node_slot) = expand_into(
            timed,
            OpId(2),
            child,
            topology,
            Slot(1),
            &target,
            3,
            &out,
            &any,
        );
        assert_eq!(node_slot, 0);
        let mut frame = Frame::new(4, 8);
        while op.next(&mut frame, &ctx).expect("pull") {
            match frame.get(3) {
                EvalCell::EdgeRef(e) => closing.push(*e),
                other => panic!("unexpected cell {other:?}"),
            }
        }
    }
    closing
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

#[test]
fn expand_into_shape() {
    let target = TemporaryDatabaseTarget::reserve("mirror-expand-into").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let a = db.create_node(Vec::new(), PropMap::new()).expect("node");
    let b = db.create_node(Vec::new(), PropMap::new()).expect("node");
    db.create_edge(a, b, RelTypeId(0), PropMap::new())
        .expect("a->b");
    let ba = db
        .create_edge(b, a, RelTypeId(0), PropMap::new())
        .expect("b->a");

    let store: StoreProductTopology<SnapshotRead> =
        StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let selector: TopologyImpl<SnapshotRead> =
        TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    assert_eq!(close_back(&store, a), [ba, ba]);
    assert_eq!(close_back(&selector, a), [ba, ba]);
}
