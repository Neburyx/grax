//! `VarLengthExpand`: the DFS core with `VarTarget::Any` and control in the DFS (V3 division 3a-i,
//! 3a-ii), the `Node` and `Set` terminals (3b) and the two-root depth proof (3c). Integration-level
//! because the local-read case (F1) and the fake topologies belong outside `src/`.

use std::cell::{Cell, RefCell};
use std::mem::size_of;
use std::rc::Rc;
use std::time::{Duration, Instant};

use grax_core::{
    CancellationToken, Deadline, Direction, EdgeId, EdgeRef, MemoryGovernor, MemoryOwner, NodeId,
    PropMap, RelTypeId,
};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{Neighbors, StoreProductTopology, Topology, TopologyError, TopologyImpl};
use grax_traverse::{
    BoundSet, Caps, CollectProfile, Eager, EvalCell, ExecCtx, Expand, Frame, NodesByIds, OpId,
    Operator, Project, ProjectFn, ScopeMark, SingleRow, TraverseError, VarLengthExpand, VarTarget,
};

type Boxed<'t> = Box<dyn Operator<CollectProfile> + 't>;

/// A path as `(nodes, edges)`.
type Path = (Vec<NodeId>, Vec<EdgeId>);

const OUT: Direction = Direction::Outgoing;

fn temp_db(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve a temporary target");
    let authority = TemporaryCleanupAuthority::new(target);
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database")
}

fn node(db: &Database) -> NodeId {
    db.create_node(Vec::new(), PropMap::new()).expect("node")
}

fn edge(db: &Database, from: NodeId, to: NodeId) -> EdgeId {
    db.create_edge(from, to, RelTypeId(0), PropMap::new())
        .expect("edge")
}

fn seed<'t>(ids: Vec<NodeId>) -> Boxed<'t> {
    Box::new(NodesByIds::new(OpId(0), ids, 0))
}

/// An input yielding `ids` into slot 0 and counting its pulls.
struct Counting<'t> {
    input: Boxed<'t>,
    pulls: Rc<Cell<usize>>,
}

impl Operator<CollectProfile> for Counting<'_> {
    fn next(
        &mut self,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, CollectProfile>,
    ) -> Result<bool, TraverseError> {
        self.pulls.set(self.pulls.get() + 1);
        self.input.next(frame, ctx)
    }
}

fn counting<'t>(ids: Vec<NodeId>, pulls: &Rc<Cell<usize>>) -> Boxed<'t> {
    Box::new(Counting {
        input: seed(ids),
        pulls: Rc::clone(pulls),
    })
}

/// `VarLengthExpand` from slot `from` into `to`, binding the path into `to + 1`.
#[allow(clippy::too_many_arguments)]
fn var<'t, T: Topology + ?Sized>(
    input: Boxed<'t>,
    topo: &'t T,
    from: usize,
    to: usize,
    direction: Direction,
    rel_type: Option<RelTypeId>,
    min: usize,
    max: usize,
) -> Boxed<'t> {
    Box::new(VarLengthExpand::new(
        OpId(1),
        input,
        topo,
        from,
        to,
        to + 1,
        direction,
        rel_type,
        min,
        max,
        VarTarget::Any,
    ))
}

/// The path bound at `to + 1`, checked against the k+1 rule and the end bound at `to`.
fn path_of(frame: &Frame, to: usize) -> Path {
    let EvalCell::PathRef { nodes, edges } = frame.get(to + 1) else {
        panic!("slot {} is not a path: {:?}", to + 1, frame.get(to + 1));
    };
    assert_eq!(nodes.len(), edges.len() + 1, "k + 1 nodes");
    let EvalCell::NodeRef(end) = frame.get(to) else {
        panic!("slot {to} is not a node");
    };
    assert_eq!(nodes.last(), Some(end), "`to` is the path's end");
    (nodes.clone(), edges.clone())
}

fn drive<R>(
    op: &mut dyn Operator<CollectProfile>,
    ctx: &ExecCtx<'_, CollectProfile>,
    slots: usize,
    mut read: impl FnMut(&Frame) -> R,
) -> Vec<R> {
    let mut frame = Frame::new(slots, 8);
    let mut rows = Vec::new();
    while op.next(&mut frame, ctx).expect("pull") {
        rows.push(read(&frame));
    }
    rows
}

/// Every path from the `seeds`, with the operator's `(rows, work)`.
fn walk<T: Topology + ?Sized>(
    topo: &T,
    seeds: Vec<NodeId>,
    direction: Direction,
    rel_type: Option<RelTypeId>,
    min: usize,
    max: usize,
) -> (Vec<Path>, (u64, u64)) {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let mut op = var(seed(seeds), topo, 0, 1, direction, rel_type, min, max);
    let paths = drive(op.as_mut(), &ctx, 3, |f| path_of(f, 1));
    let work = (profile.rows_for(OpId(1)), profile.work_for(OpId(1)));
    (paths, work)
}

fn paths<T: Topology + ?Sized>(
    topo: &T,
    from: NodeId,
    direction: Direction,
    min: usize,
    max: usize,
) -> Vec<Path> {
    walk(topo, vec![from], direction, None, min, max).0
}

#[cfg(feature = "control-test")]
fn live() -> usize {
    grax_traverse::cursor_liveness::live_cursors()
}

#[cfg(not(feature = "control-test"))]
fn live() -> usize {
    0
}

/// `neighbors(n)` yields one relationship `n -> n + 1` (id `n`) while `n < len`. Each call records
/// the live-cursor count at the call (always 0 without `control-test`).
struct Chain {
    len: u64,
    calls: RefCell<Vec<usize>>,
}

impl Chain {
    fn new(len: u64) -> Self {
        Self {
            len,
            calls: RefCell::default(),
        }
    }
}

impl Topology for Chain {
    type Neighbors<'read> = Neighbors<'read>;

    fn neighbors(
        &self,
        n: NodeId,
        _: Direction,
        _: Option<RelTypeId>,
    ) -> Result<Neighbors<'_>, TopologyError> {
        self.calls.borrow_mut().push(live());
        let next = (n.0 < self.len).then(|| {
            Ok(EdgeRef {
                edge: EdgeId(n.0),
                other: NodeId(n.0 + 1),
                ty: RelTypeId(0),
                dir: Direction::Outgoing,
            })
        });
        Ok(Neighbors::owned(next.into_iter().collect()))
    }

    fn degree(&self, _: NodeId, _: Direction, _: Option<RelTypeId>) -> Result<u64, TopologyError> {
        Ok(0)
    }

    fn edges_between(
        &self,
        _: NodeId,
        _: NodeId,
        _: Direction,
        _: Option<RelTypeId>,
    ) -> Result<Neighbors<'_>, TopologyError> {
        Ok(Neighbors::owned(Vec::new()))
    }
}

/// Fails to open from `NodeId(2)`; from any other node `n` yields `n -> n + 1` (id `n + 100`), then
/// an error.
struct Failing;

impl Topology for Failing {
    type Neighbors<'read> = Neighbors<'read>;

    fn neighbors(
        &self,
        n: NodeId,
        _: Direction,
        _: Option<RelTypeId>,
    ) -> Result<Neighbors<'_>, TopologyError> {
        if n == NodeId(2) {
            return Err(TopologyError::MissingNode(n));
        }
        let rel = EdgeRef {
            edge: EdgeId(n.0 + 100),
            other: NodeId(n.0 + 1),
            ty: RelTypeId(0),
            dir: Direction::Outgoing,
        };
        Ok(Neighbors::owned(vec![
            Ok(rel),
            Err(TopologyError::MissingNode(n)),
        ]))
    }

    fn degree(&self, _: NodeId, _: Direction, _: Option<RelTypeId>) -> Result<u64, TopologyError> {
        Ok(0)
    }

    fn edges_between(
        &self,
        _: NodeId,
        _: NodeId,
        _: Direction,
        _: Option<RelTypeId>,
    ) -> Result<Neighbors<'_>, TopologyError> {
        Ok(Neighbors::owned(Vec::new()))
    }
}

/// An input that fails on its first pull.
struct FailingInput;

impl Operator<CollectProfile> for FailingInput {
    fn next(
        &mut self,
        _: &mut Frame,
        _: &ExecCtx<'_, CollectProfile>,
    ) -> Result<bool, TraverseError> {
        Err(TraverseError::Dangling("input"))
    }
}

#[test]
fn reaches_multi_hop_neighbors_in_pre_order() {
    let owned = temp_db("varlen-pre-order");
    let db = owned.handle();
    let (a, b, c) = (node(db), node(db), node(db));
    let ab = edge(db, a, b);
    let bc = edge(db, b, c);
    let expected = vec![(vec![a, b], vec![ab]), (vec![a, b, c], vec![ab, bc])];

    let store = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let selector = TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    for (paths, work) in [
        walk(&store, vec![a], OUT, None, 1, 2),
        walk(&selector, vec![a], OUT, None, 1, 2),
    ] {
        assert_eq!(paths, expected, "b before c, edges from a");
        assert_eq!(work, (2, 2), "c is at `max` and is not expanded");
    }
    let typed = walk(&store, vec![a], OUT, Some(RelTypeId(1)), 1, 2);
    assert_eq!(typed, (Vec::new(), (0, 0)), "no relationship of type 1");
}

#[test]
fn zero_hop_comes_first_and_bounds_hold() {
    let owned = temp_db("varlen-bounds");
    let db = owned.handle();
    let (a, b, c) = (node(db), node(db), node(db));
    let ab = edge(db, a, b);
    let bc = edge(db, b, c);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));

    let (zero, work) = walk(&topo, vec![a], OUT, None, 0, 2);
    assert_eq!(
        zero,
        [
            (vec![a], vec![]),
            (vec![a, b], vec![ab]),
            (vec![a, b, c], vec![ab, bc]),
        ]
    );
    assert_eq!(work, (3, 2), "the zero-hop row is a row without work");
    assert_eq!(paths(&topo, a, OUT, 2, 2), [(vec![a, b, c], vec![ab, bc])]);
    assert_eq!(paths(&topo, a, OUT, 0, 0), [(vec![a], vec![])]);

    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let pulls = Rc::default();
    let mut op = var(counting(vec![a], &pulls), &topo, 0, 1, OUT, None, 3, 2);
    let mut frame = Frame::new(3, 8);
    assert!(matches!(op.next(&mut frame, &ctx), Ok(false)), "min > max");
    assert_eq!(pulls.get(), 0, "nothing to emit, so nothing pulled");
    assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
}

#[test]
fn incoming_records_raw_walk_order() {
    let owned = temp_db("varlen-incoming");
    let db = owned.handle();
    let (a, b, c) = (node(db), node(db), node(db));
    let ab = edge(db, a, b);
    let bc = edge(db, b, c);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    assert_eq!(
        paths(&topo, c, Direction::Incoming, 1, 2),
        [(vec![c, b], vec![bc]), (vec![c, b, a], vec![bc, ab])],
        "walk order from `from`, never reversed"
    );
}

#[test]
fn a_cycle_stops_and_upstream_edges_are_not_reused() {
    let owned = temp_db("varlen-unique");
    let db = owned.handle();
    let (a, b) = (node(db), node(db));
    let ab = edge(db, a, b);
    let ba = edge(db, b, a);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));

    let (cycle, work) = walk(&topo, vec![a], OUT, None, 1, 5);
    assert_eq!(
        cycle,
        [(vec![a, b], vec![ab]), (vec![a, b, a], vec![ab, ba])]
    );
    assert_eq!(work, (2, 3), "the path's own `ab` is examined and skipped");

    let from_b = |scoped: bool| {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut upstream: Boxed<'_> = Box::new(Expand::new(
            OpId(2),
            seed(vec![a]),
            &topo,
            0,
            1,
            2,
            OUT,
            None,
        ));
        if scoped {
            upstream = Box::new(ScopeMark::new(OpId(0), upstream));
        }
        let mut op = var(upstream, &topo, 1, 3, Direction::Both, None, 1, 2);
        drive(op.as_mut(), &ctx, 5, |f| path_of(f, 3).1)
    };
    assert_eq!(from_b(false), [vec![ba]], "`ab` is bound upstream");
    assert_eq!(
        from_b(true),
        [vec![ba], vec![ba, ab], vec![ab], vec![ab, ba]],
        "a new scope may reuse `ab`"
    );
}

#[test]
fn the_trail_is_restored_between_rows_and_held_below() {
    let owned = temp_db("varlen-trail");
    let db = owned.handle();
    let (a, b, c) = (node(db), node(db), node(db));
    let ab = edge(db, a, b);
    let bc = edge(db, b, c);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));

    let once = [(vec![a, b], vec![ab]), (vec![a, b, c], vec![ab, bc])];
    let (twice, _) = walk(&topo, vec![a, a], OUT, None, 1, 2);
    assert_eq!(
        twice,
        [once.clone(), once].concat(),
        "popped before the pull"
    );

    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(3);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let path = var(seed(vec![a]), &topo, 0, 1, OUT, None, 1, 1);
    let mut onward = Expand::new(OpId(2), path, &topo, 1, 3, 4, Direction::Both, None);
    let rows = drive(&mut onward, &ctx, 5, |f| match f.get(4) {
        EvalCell::EdgeRef(e) => *e,
        other => panic!("not an edge: {other:?}"),
    });
    assert_eq!(rows, [bc], "the path's `ab` stays bound below it");

    // Through `Eager`, each buffered row keeps its own whole path on the trail.
    let path = var(seed(vec![a]), &topo, 0, 1, OUT, None, 1, 2);
    let eager = Box::new(Eager::new(OpId(2), path));
    let mut onward = Expand::new(OpId(3), eager, &topo, 1, 3, 4, Direction::Both, None);
    let rows = drive(&mut onward, &ctx, 5, |f| {
        let EvalCell::EdgeRef(e) = f.get(4) else {
            panic!("not an edge");
        };
        (path_of(f, 1).1, *e)
    });
    assert_eq!(
        rows,
        [(vec![ab], bc)],
        "`ab`, then `ab` and `bc`, stay bound"
    );
}

#[test]
fn the_cap_is_checked_on_the_first_poll() {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let chain = Chain::new(3);
    let pulls = Rc::default();
    let mut frame = Frame::new(3, 8);
    let mut op = var(
        counting(vec![NodeId(0)], &pulls),
        &chain,
        0,
        1,
        OUT,
        None,
        1,
        65,
    );
    assert!(matches!(
        op.next(&mut frame, &ctx),
        Err(TraverseError::Cap("max_path_len"))
    ));
    assert_eq!(pulls.get(), 0, "before the input is pulled");
    assert!(chain.calls.borrow().is_empty(), "before any stream opens");
    assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
    assert!(matches!(op.next(&mut frame, &ctx), Ok(false)), "fused");

    let (accepted, _) = walk(&chain, vec![NodeId(0)], OUT, None, 1, 64);
    assert_eq!(accepted.len(), 3, "64 is accepted");

    let unbounded = Caps {
        max_path_len: usize::MAX,
        ..Caps::default()
    };
    let ctx = ExecCtx::new(&profile, &gov, unbounded);
    let mut op = var(
        seed(vec![NodeId(0)]),
        &chain,
        0,
        1,
        OUT,
        None,
        1,
        usize::MAX,
    );
    assert!(
        matches!(
            op.next(&mut frame, &ctx),
            Err(TraverseError::Cap("max_path_len"))
        ),
        "a stack that cannot be sized"
    );
    assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
}

#[test]
fn the_stack_is_reserved_for_max_and_released() {
    let chain = Chain::new(1);
    let charge = |max: usize| {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(3, 8);
        let mut op = var(seed(vec![NodeId(0)]), &chain, 0, 1, OUT, None, 1, max);
        assert!(op.next(&mut frame, &ctx).expect("row"));
        let held = gov.in_use_by(MemoryOwner::Query);
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use_by(MemoryOwner::Query), 0, "released at the end");

        let mut op = var(seed(vec![NodeId(0)]), &chain, 0, 1, OUT, None, 1, max);
        assert!(op.next(&mut frame, &ctx).expect("row"));
        drop(op);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), 0, "released on drop");
        held
    };
    let (c1, c2, c3) = (charge(1), charge(2), charge(3));
    assert!(c1 > 0 && c2 > c1, "{c1} {c2}");
    assert_eq!(c3 - c2, c2 - c1, "linear in `max`");
    assert!(
        c2 - c1 > size_of::<EdgeId>() + size_of::<NodeId>(),
        "a level charges its stream too"
    );

    let gov = MemoryGovernor::new(c1 - 1);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let pulls = Rc::default();
    let mut frame = Frame::new(3, 8);
    let mut op = var(
        counting(vec![NodeId(0)], &pulls),
        &chain,
        0,
        1,
        OUT,
        None,
        1,
        1,
    );
    match op.next(&mut frame, &ctx) {
        Err(TraverseError::Resource(limit)) => assert_eq!(limit.owner, MemoryOwner::Query),
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert_eq!(pulls.get(), 0);
    assert!(matches!(op.next(&mut frame, &ctx), Ok(false)), "fused");
}

#[test]
fn a_pending_edge_over_a_local_read() {
    let owned = temp_db("varlen-local");
    let db = owned.handle();
    let (a, b, c, d) = (node(db), node(db), node(db), node(db));
    let e1 = edge(db, a, b);
    let w = db.begin_write().expect("begin write");
    w.delete_edge(e1).expect("pending delete");
    let e2 = w
        .create_edge(a, c, RelTypeId(0), PropMap::new())
        .expect("pending edge");
    let e3 = w
        .create_edge(c, d, RelTypeId(0), PropMap::new())
        .expect("pending edge");

    let expected = [(vec![a, c], vec![e2]), (vec![a, c, d], vec![e2, e3])];
    let store = StoreProductTopology::new(w.local_read());
    assert_eq!(paths(&store, a, OUT, 1, 2), expected);
    assert_eq!(live(), 0);
    let selector = TopologyImpl::store(w.local_read());
    assert_eq!(paths(&selector, a, OUT, 1, 2), expected);
    assert_eq!(live(), 0);
    drop((store, selector));
    w.create_edge(d, a, RelTypeId(0), PropMap::new())
        .expect("next staged mutation");
}

#[test]
fn topology_and_slot_errors_surface_and_fuse() {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let first = |frame: &mut Frame, from: u64, max: usize| {
        let mut op = var(seed(vec![NodeId(from)]), &Failing, 0, 1, OUT, None, 1, max);
        assert!(op.next(frame, &ctx).expect("first row"));
        assert_eq!(path_of(frame, 1).1, [EdgeId(from + 100)]);
        op
    };

    for (from, max, failed_at) in [(1, 3, 2), (0, 1, 0)] {
        let mut frame = Frame::new(3, 8);
        let mut op = first(&mut frame, from, max);
        match op.next(&mut frame, &ctx) {
            Err(TraverseError::Topology(TopologyError::MissingNode(n))) => {
                assert_eq!(n, NodeId(failed_at));
            }
            other => panic!("expected a topology error, got {other:?}"),
        }
        assert_eq!(live(), 0);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
        assert!(matches!(op.next(&mut frame, &ctx), Ok(false)), "fused");
        drop(op);
        // The failed walk's edge left the trail, so the same frame can bind it again.
        drop(first(&mut frame, from, max));
    }

    let mut frame = Frame::new(3, 8);
    let single = Box::new(SingleRow::new(OpId(0)));
    let mut op = var(single, &Failing, 0, 1, OUT, None, 1, 1);
    assert!(matches!(
        op.next(&mut frame, &ctx),
        Err(TraverseError::SlotNotNode(0))
    ));
    assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
    let mut op = var(Box::new(FailingInput), &Failing, 0, 1, OUT, None, 0, 1);
    assert!(matches!(
        op.next(&mut frame, &ctx),
        Err(TraverseError::Dangling("input"))
    ));
    assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
    assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
}

/// `neighbors(n)` yields `adj[n]` as `(edge, other)` pairs; opening `trip`'s stream cancels `token`.
struct Scripted {
    adj: Vec<Vec<(u64, u64)>>,
    trip: NodeId,
    token: CancellationToken,
}

impl Topology for Scripted {
    type Neighbors<'read> = Neighbors<'read>;

    fn neighbors(
        &self,
        n: NodeId,
        _: Direction,
        _: Option<RelTypeId>,
    ) -> Result<Neighbors<'_>, TopologyError> {
        if n == self.trip {
            self.token.cancel();
        }
        let rel = |&(edge, other): &(u64, u64)| {
            Ok(EdgeRef {
                edge: EdgeId(edge),
                other: NodeId(other),
                ty: RelTypeId(0),
                dir: Direction::Outgoing,
            })
        };
        Ok(Neighbors::owned(
            self.adj[n.0 as usize].iter().map(rel).collect(),
        ))
    }

    fn degree(&self, _: NodeId, _: Direction, _: Option<RelTypeId>) -> Result<u64, TopologyError> {
        Ok(0)
    }

    fn edges_between(
        &self,
        _: NodeId,
        _: NodeId,
        _: Direction,
        _: Option<RelTypeId>,
    ) -> Result<Neighbors<'_>, TopologyError> {
        Ok(Neighbors::owned(Vec::new()))
    }
}

fn expired() -> Deadline {
    Deadline::at_instant(
        Instant::now()
            .checked_sub(Duration::from_millis(1))
            .expect("clock is past 1ms"),
    )
}

fn edges_of(frame: &Frame) -> Vec<EdgeId> {
    path_of(frame, 1).1
}

/// After a control error: nothing held, the operator fused, and the same frame walks `topo` from 0
/// again under a fresh context, starting with `first` (the failed walk's edges left the trail).
fn assert_released<T: Topology + ?Sized>(
    op: &mut dyn Operator<CollectProfile>,
    frame: &mut Frame,
    ctx: &ExecCtx<'_, CollectProfile>,
    topo: &T,
    max: usize,
    first: &[EdgeId],
) {
    assert_eq!(
        ctx.governor.in_use_by(MemoryOwner::Query),
        0,
        "stack released"
    );
    assert_eq!(live(), 0, "streams dropped");
    assert!(matches!(op.next(frame, ctx), Ok(false)), "fused");
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let fresh = ExecCtx::new(&profile, &gov, Caps::default());
    let mut again = var(seed(vec![NodeId(0)]), topo, 0, 1, OUT, None, 1, max);
    assert!(again.next(frame, &fresh).expect("row"));
    assert_eq!(edges_of(frame), first, "the trail was popped");
}

#[test]
fn control_is_checked_after_the_first_poll_sequence() {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(cancelled.clone());
    let chain = Chain::new(3);
    let mut frame = Frame::new(3, 8);
    for (min, max, expected) in [
        (1, 65, Some(TraverseError::Cap("max_path_len"))),
        (3, 2, None),
    ] {
        let pulls = Rc::default();
        let mut op = var(
            counting(vec![NodeId(0)], &pulls),
            &chain,
            0,
            1,
            OUT,
            None,
            min,
            max,
        );
        match (op.next(&mut frame, &ctx), expected) {
            (Err(e), Some(want)) => assert_eq!(e.to_string(), want.to_string()),
            (Ok(false), None) => {}
            (other, want) => panic!("{min}..{max}: got {other:?}, want {want:?}"),
        }
        assert_eq!(pulls.get(), 0, "{min}..{max}: decided before the input");
        assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
    }

    let deadline = ExecCtx::new(&profile, &gov, Caps::default()).with_deadline(expired());
    let both = ExecCtx::new(&profile, &gov, Caps::default())
        .with_cancel(cancelled)
        .with_deadline(expired());
    for (ctx, want) in [
        (&ctx, "Cancelled"),
        (&deadline, "DeadlineExceeded"),
        (&both, "Cancelled"),
    ] {
        let pulls = Rc::default();
        let mut op = var(
            counting(vec![NodeId(0)], &pulls),
            &chain,
            0,
            1,
            OUT,
            None,
            1,
            3,
        );
        let err = op.next(&mut frame, ctx).expect_err("the first step fails");
        assert_eq!(format!("{err:?}"), want);
        assert_eq!(pulls.get(), 1, "the root was pulled");
        assert!(chain.calls.borrow().is_empty(), "before any stream opens");
        assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
        assert_eq!(live(), 0);
        assert!(matches!(op.next(&mut frame, ctx), Ok(false)), "fused");
        assert_eq!(pulls.get(), 1, "the input was dropped");
    }
}

#[test]
fn a_pre_cancelled_zero_hop_row_comes_first() {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let token = CancellationToken::new();
    token.cancel();
    let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token);
    let chain = Chain::new(3);
    let mut frame = Frame::new(3, 8);
    let mut op = var(seed(vec![NodeId(0)]), &chain, 0, 1, OUT, None, 0, 2);
    assert!(op.next(&mut frame, &ctx).expect("the zero-hop row"));
    assert_eq!(path_of(&frame, 1), (vec![NodeId(0)], vec![]));
    assert!(matches!(
        op.next(&mut frame, &ctx),
        Err(TraverseError::Cancelled)
    ));
    assert!(chain.calls.borrow().is_empty(), "no step was taken");
    assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
    assert_eq!(live(), 0);
    assert!(matches!(op.next(&mut frame, &ctx), Ok(false)), "fused");
}

#[test]
fn a_cancel_between_rows_stops_the_walk() {
    let token = CancellationToken::new();
    let topo = Scripted {
        adj: vec![vec![(0, 1), (1, 2)], vec![], vec![]],
        trip: NodeId(99),
        token: token.clone(),
    };
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token.clone());
    let mut frame = Frame::new(3, 8);
    let mut op = var(seed(vec![NodeId(0)]), &topo, 0, 1, OUT, None, 1, 1);
    assert!(op.next(&mut frame, &ctx).expect("row"));
    assert_eq!(edges_of(&frame), [EdgeId(0)]);
    token.cancel();
    // The next step is the leaf-at-`max` backtrack, before `e1` is reached.
    assert!(matches!(
        op.next(&mut frame, &ctx),
        Err(TraverseError::Cancelled)
    ));
    assert_released(op.as_mut(), &mut frame, &ctx, &topo, 1, &[EdgeId(0)]);
}

#[test]
fn a_cancel_inside_a_step_is_seen_at_the_next_step() {
    // Node 1's stream trips the token when it opens; the step that opened it then either skips the
    // path's own `e0` or finds node 1 empty and backtracks, and the next step must see the cancel.
    for (adj, work) in [
        (vec![vec![(0, 1)], vec![(0, 0), (1, 2)], vec![]], 2),
        (vec![vec![(0, 1), (1, 2)], vec![], vec![]], 1),
    ] {
        let token = CancellationToken::new();
        let topo = Scripted {
            adj,
            trip: NodeId(1),
            token: token.clone(),
        };
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token);
        let mut frame = Frame::new(3, 8);
        let mut op = var(seed(vec![NodeId(0)]), &topo, 0, 1, OUT, None, 1, 2);
        assert!(op.next(&mut frame, &ctx).expect("row"));
        assert_eq!(edges_of(&frame), [EdgeId(0)]);
        assert!(matches!(
            op.next(&mut frame, &ctx),
            Err(TraverseError::Cancelled)
        ));
        assert_eq!(profile.work_for(OpId(1)), work, "a skipped entry is work");
        assert_released(op.as_mut(), &mut frame, &ctx, &topo, 2, &[EdgeId(0)]);
    }
}

#[cfg(feature = "control-test")]
mod counted {
    use super::*;

    /// Wraps an input, recording `live()` at each pull.
    struct Sampling<'t> {
        input: Boxed<'t>,
        seen: Rc<RefCell<Vec<usize>>>,
    }

    impl Operator<CollectProfile> for Sampling<'_> {
        fn next(
            &mut self,
            frame: &mut Frame,
            ctx: &ExecCtx<'_, CollectProfile>,
        ) -> Result<bool, TraverseError> {
            self.seen.borrow_mut().push(live());
            self.input.next(frame, ctx)
        }
    }

    /// The most streams open at once while walking `Chain(4)` from 0 up to `max`.
    fn peak(max: usize) -> usize {
        let chain = Chain::new(4);
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let seen = Rc::default();
        let input = Box::new(Sampling {
            input: seed(vec![NodeId(0), NodeId(0)]),
            seen: Rc::clone(&seen),
        });
        let mut op = var(input, &chain, 0, 1, OUT, None, 1, max);
        let mut first = true;
        let rows = drive(op.as_mut(), &ctx, 3, |_| {
            if std::mem::take(&mut first) {
                assert_eq!(live(), 1, "one stream at the first row");
            }
        });
        assert_eq!(rows.len(), 8);
        assert_eq!(live(), 0, "released at the end");
        assert_eq!(*seen.borrow(), [0, 0, 0], "no stream at any input pull");
        let opened_over = chain.calls.borrow().iter().copied().max();
        opened_over.expect("streams opened") + 1
    }

    #[test]
    fn one_stream_per_path_node() {
        assert_eq!(peak(4), 4, "depth 4: the leaf at `max` opens nothing");
        assert_eq!(peak(6), 5, "the leaf's own (empty) stream");

        let chain = Chain::new(4);
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut frame = Frame::new(3, 8);
        let mut op = var(seed(vec![NodeId(0)]), &chain, 0, 1, OUT, None, 1, 4);
        for depth in 1..=3 {
            assert!(op.next(&mut frame, &ctx).expect("row"));
            assert_eq!(live(), depth);
        }
        drop(op);
        assert_eq!(live(), 0, "released on drop");
    }
}

/// `VarLengthExpand` from slot `from` into `to` onto `target`, binding the path into `to + 1`.
#[allow(clippy::too_many_arguments)]
fn var_onto<'t, T: Topology + ?Sized>(
    input: Boxed<'t>,
    topo: &'t T,
    from: usize,
    to: usize,
    direction: Direction,
    min: usize,
    max: usize,
    target: VarTarget,
) -> Boxed<'t> {
    Box::new(VarLengthExpand::new(
        OpId(1),
        input,
        topo,
        from,
        to,
        to + 1,
        direction,
        None,
        min,
        max,
        target,
    ))
}

/// Every path from slot 0 onto `target`, ending in `to`, with the operator's `(rows, work)`.
fn walk_onto<'t, T: Topology + ?Sized>(
    topo: &'t T,
    input: Boxed<'t>,
    to: usize,
    direction: Direction,
    min: usize,
    target: VarTarget,
) -> (Vec<Path>, (u64, u64)) {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let mut op = var_onto(input, topo, 0, to, direction, min, 2, target);
    let paths = drive(op.as_mut(), &ctx, 4, |f| path_of(f, to));
    (
        paths,
        (profile.rows_for(OpId(1)), profile.work_for(OpId(1))),
    )
}

/// `ids` into slot 0, with `n` bound in `slot`.
fn bound_at<'t>(ids: Vec<NodeId>, slot: usize, n: NodeId) -> Boxed<'t> {
    let item: ProjectFn<'t> = Box::new(move |_| Ok(EvalCell::NodeRef(n)));
    Box::new(Project::new(OpId(0), seed(ids), vec![(slot, item)]))
}

fn onto_node<T: Topology + ?Sized>(topo: &T, a: NodeId, b: NodeId) -> Vec<(Vec<Path>, (u64, u64))> {
    vec![
        // `phase4_exec.rs:1387-1450`: a repeated variable, so `from`, `to` and the target share a slot.
        walk_onto(topo, seed(vec![a]), 0, OUT, 1, VarTarget::Node(0)),
        walk_onto(topo, seed(vec![a]), 0, OUT, 0, VarTarget::Node(0)),
        walk_onto(topo, bound_at(vec![a], 3, b), 1, OUT, 1, VarTarget::Node(3)),
        walk_onto(topo, bound_at(vec![a], 3, b), 1, OUT, 0, VarTarget::Node(3)),
    ]
}

#[test]
fn a_node_target_emits_only_paths_ending_there() {
    let owned = temp_db("varlen-node-target");
    let db = owned.handle();
    let (a, b) = (node(db), node(db));
    let ab = edge(db, a, b);
    let ba = edge(db, b, a);
    let cycle = (vec![a, b, a], vec![ab, ba]);
    let expected = vec![
        (vec![cycle.clone()], (1, 2)),
        (vec![(vec![a], vec![]), cycle], (2, 2)),
        (vec![(vec![a, b], vec![ab])], (1, 2)),
        // The root is not the goal, so `min = 0` adds no zero-hop row.
        (vec![(vec![a, b], vec![ab])], (1, 2)),
    ];

    let store = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let selector = TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    assert_eq!(
        onto_node(&store, a, b),
        expected,
        "the 1-hop end b is walked through"
    );
    assert_eq!(onto_node(&selector, a, b), expected);
}

#[test]
fn a_node_target_slot_must_hold_a_node() {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let chain = Chain::new(3);
    let pulls = Rc::default();
    let input = counting(vec![NodeId(0)], &pulls);
    let mut op = var_onto(input, &chain, 0, 1, OUT, 1, 2, VarTarget::Node(3));
    let mut frame = Frame::new(4, 8);
    assert!(matches!(
        op.next(&mut frame, &ctx),
        Err(TraverseError::SlotNotNode(3))
    ));
    assert_eq!(pulls.get(), 1);
    assert!(chain.calls.borrow().is_empty(), "no stream opened");
    assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
    assert_eq!(live(), 0);
    assert!(matches!(op.next(&mut frame, &ctx), Ok(false)), "fused");
    assert_eq!(pulls.get(), 1, "the input was dropped");
}

fn onto_set<T: Topology + ?Sized>(
    topo: &T,
    from: NodeId,
    direction: Direction,
    min: usize,
    members: Vec<NodeId>,
) -> Vec<Path> {
    let gov = MemoryGovernor::new(1 << 20);
    let set = BoundSet::build(members, &gov).expect("set");
    walk_onto(
        topo,
        seed(vec![from]),
        1,
        direction,
        min,
        VarTarget::Set(set),
    )
    .0
}

#[test]
fn a_set_target_emits_only_members_and_binds_to() {
    let owned = temp_db("varlen-set-target");
    let db = owned.handle();
    let (a, x, b) = (node(db), node(db), node(db));
    let ax = edge(db, a, x);
    let xb = edge(db, x, b);
    let to_b = (vec![a, x, b], vec![ax, xb]);
    let from_b = vec![(vec![b, x, a], vec![xb, ax])];

    let store = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let selector = TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    for paths in [
        onto_set(&store, a, OUT, 1, vec![b]),
        onto_set(&selector, a, OUT, 1, vec![b]),
        onto_set(&store, a, OUT, 0, vec![b]),
    ] {
        assert_eq!(
            paths,
            std::slice::from_ref(&to_b),
            "x is walked through, not emitted"
        );
    }
    // `phase4_exec.rs:1002-1100`: a superset of the true terminal keeps every member end.
    assert_eq!(
        onto_set(&selector, a, OUT, 1, vec![x, b]),
        [(vec![a, x], vec![ax]), to_b.clone()]
    );
    assert_eq!(
        onto_set(&store, a, OUT, 0, vec![a, b]),
        [(vec![a], vec![]), to_b],
        "a member root is the zero-hop row"
    );
    // `phase4_exec.rs:1451-1525`, `:1707-1790`: driven from b, the edges stay in walk order.
    for direction in [Direction::Incoming, Direction::Both] {
        assert_eq!(onto_set(&store, b, direction, 1, vec![a]), from_b);
        assert_eq!(onto_set(&selector, b, direction, 1, vec![a]), from_b);
    }
}

#[test]
fn the_set_is_released_with_the_walk() {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let chain = Chain::new(3);
    let charge = || gov.in_use_by(MemoryOwner::Query);
    let onto_2 = || VarTarget::Set(BoundSet::build(vec![NodeId(2)], &gov).expect("set"));
    let mut frame = Frame::new(4, 8);

    let mut op = var_onto(seed(vec![NodeId(0)]), &chain, 0, 1, OUT, 1, 3, onto_2());
    let set_only = charge();
    assert!(set_only > 0);
    assert!(op.next(&mut frame, &ctx).expect("row"));
    assert_eq!(edges_of(&frame), [EdgeId(0), EdgeId(1)]);
    assert!(charge() > set_only, "the stack and the set");
    assert!(!op.next(&mut frame, &ctx).expect("end"));
    assert_eq!(charge(), 0, "released at the end");
    drop(op);

    let mut op = var_onto(seed(vec![NodeId(0)]), &chain, 0, 1, OUT, 3, 2, onto_2());
    assert!(matches!(op.next(&mut frame, &ctx), Ok(false)), "min > max");
    assert_eq!(charge(), 0, "released with nothing to emit");
    drop(op);

    let mut op = var_onto(seed(vec![NodeId(1)]), &Failing, 0, 1, OUT, 1, 3, onto_2());
    assert!(op.next(&mut frame, &ctx).expect("row"));
    assert!(matches!(
        op.next(&mut frame, &ctx),
        Err(TraverseError::Topology(_))
    ));
    assert_eq!(charge(), 0, "released on the error");
    assert!(matches!(op.next(&mut frame, &ctx), Ok(false)), "fused");
    drop(op);

    let mut op = var_onto(seed(vec![NodeId(0)]), &chain, 0, 1, OUT, 1, 3, onto_2());
    assert!(op.next(&mut frame, &ctx).expect("row"));
    drop(op);
    assert_eq!(charge(), 0, "released on drop");
}

const DEPTH: usize = 3;

/// A tree with `fanout` children per node, `DEPTH` levels below its root, built in one write.
fn tree(db: &Database, fanout: usize) -> NodeId {
    let w = db.begin_write().expect("begin write");
    let root = w.create_node(Vec::new(), PropMap::new()).expect("node");
    let mut level = vec![root];
    for _ in 0..DEPTH {
        let mut below = Vec::new();
        for parent in level {
            for _ in 0..fanout {
                let child = w.create_node(Vec::new(), PropMap::new()).expect("node");
                w.create_edge(parent, child, RelTypeId(0), PropMap::new())
                    .expect("edge");
                below.push(child);
            }
        }
        level = below;
    }
    w.commit().expect("commit");
    root
}

/// `(rows, peak live cursors, peak Query charge)` of a `1..=DEPTH` walk from `root`, sampled at
/// every row.
fn peaks<T: Topology + ?Sized>(topo: &T, root: NodeId) -> (usize, usize, usize) {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let mut op = var(seed(vec![root]), topo, 0, 1, OUT, None, 1, DEPTH);
    let samples = drive(op.as_mut(), &ctx, 3, |_| {
        (live(), gov.in_use_by(MemoryOwner::Query))
    });
    drop(op);
    assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
    let peak_live = samples.iter().map(|s| s.0).max().expect("rows");
    let peak_charge = samples.iter().map(|s| s.1).max().expect("rows");
    (samples.len(), peak_live, peak_charge)
}

#[test]
fn high_fanout_and_chain_reach_equal_depth() {
    // Two independently owned roots (Phase R 7j-p6): both built and walked before any comparison,
    // and every topology dropped before either owner closes.
    let fan_owned = temp_db("varlen-depth-fanout");
    let chain_owned = temp_db("varlen-depth-chain");
    let fan_root = tree(fan_owned.handle(), 4);
    let chain_root = tree(chain_owned.handle(), 1);
    let fan_topo = StoreProductTopology::new(fan_owned.handle().snapshot_read().expect("snapshot"));
    let chain_topo =
        StoreProductTopology::new(chain_owned.handle().snapshot_read().expect("snapshot"));
    let fan = peaks(&fan_topo, fan_root);
    let chain = peaks(&chain_topo, chain_root);

    assert_eq!((fan.0, chain.0), (4 + 16 + 64, DEPTH));
    assert_eq!(fan.1, chain.1, "equal peak live-cursor depth");
    assert_eq!(fan.2, chain.2, "equal peak stack charge");
    assert!(fan.2 > 0);
    if cfg!(feature = "control-test") {
        assert_eq!(fan.1, DEPTH, "one stream per expanded path node");
    }
    drop((fan_topo, chain_topo));
    fan_owned.close().expect("close the fanout root");
    chain_owned.close().expect("close the chain root");
}
