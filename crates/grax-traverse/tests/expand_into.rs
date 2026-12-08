//! `ExpandInto` onto a bound node (V3 division 2b-i) and onto a bound set (2b-ii). Integration-level
//! because the recording fake (F6) and the local-read cases (F1) belong outside `src/`.

use std::cell::RefCell;

use grax_core::{
    Direction, EdgeId, EdgeRef, MemoryGovernor, MemoryOwner, NodeId, PropMap, RelTypeId,
};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{Neighbors, StoreProductTopology, Topology, TopologyError, TopologyImpl};
use grax_traverse::{
    BoundSet, Caps, CollectProfile, Eager, EvalCell, ExecCtx, Expand, ExpandInto, Frame,
    IntoTarget, NodesByIds, OpId, Operator, ScopeMark, SingleRow, TraverseError,
};

type Boxed<'t> = Box<dyn Operator<CollectProfile> + 't>;

const T0: Option<RelTypeId> = Some(RelTypeId(0));
const T1: Option<RelTypeId> = Some(RelTypeId(1));

fn temp_db(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve a temporary target");
    let authority = TemporaryCleanupAuthority::new(target);
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database")
}

fn node(db: &Database) -> NodeId {
    db.create_node(Vec::new(), PropMap::new()).expect("node")
}

fn edge(db: &Database, from: NodeId, to: NodeId, ty: u32) -> EdgeId {
    db.create_edge(from, to, RelTypeId(ty), PropMap::new())
        .expect("edge")
}

fn seed<'t>(ids: Vec<NodeId>) -> Boxed<'t> {
    Box::new(NodesByIds::new(OpId(0), ids, 0))
}

/// `ExpandInto` from slot `from` onto the node in `into`, binding `edge_slot`.
#[allow(clippy::too_many_arguments)]
fn close<'t, T: Topology + ?Sized>(
    id: u16,
    input: Boxed<'t>,
    topo: &'t T,
    from: usize,
    into: usize,
    edge_slot: usize,
    direction: Direction,
    rel_type: Option<RelTypeId>,
) -> Boxed<'t> {
    Box::new(ExpandInto::new(
        OpId(id),
        input,
        topo,
        from,
        edge_slot,
        direction,
        rel_type,
        IntoTarget::Node(into),
    ))
}

fn set(ids: &[NodeId], gov: &MemoryGovernor) -> BoundSet {
    BoundSet::build(ids.to_vec(), gov).expect("build the set")
}

/// `ExpandInto` from slot `from` onto any member of `set`, binding `to_slot` and `to_slot + 1`.
#[allow(clippy::too_many_arguments)]
fn close_set<'t, T: Topology + ?Sized>(
    id: u16,
    input: Boxed<'t>,
    topo: &'t T,
    from: usize,
    set: BoundSet,
    to_slot: usize,
    direction: Direction,
    rel_type: Option<RelTypeId>,
) -> Boxed<'t> {
    Box::new(ExpandInto::new(
        OpId(id),
        input,
        topo,
        from,
        to_slot + 1,
        direction,
        rel_type,
        IntoTarget::Set { set, to_slot },
    ))
}

/// `Expand` from slot `from` into `to`, binding `to + 1`.
fn expand<'t, T: Topology + ?Sized>(
    id: u16,
    input: Boxed<'t>,
    topo: &'t T,
    from: usize,
    to: usize,
    direction: Direction,
    rel_type: Option<RelTypeId>,
) -> Boxed<'t> {
    Box::new(Expand::new(
        OpId(id),
        input,
        topo,
        from,
        to,
        to + 1,
        direction,
        rel_type,
    ))
}

fn node_in(frame: &Frame, slot: usize) -> NodeId {
    match frame.get(slot) {
        EvalCell::NodeRef(n) => *n,
        other => panic!("slot {slot} is not a node: {other:?}"),
    }
}

fn edge_in(frame: &Frame, slot: usize) -> EdgeId {
    match frame.get(slot) {
        EvalCell::EdgeRef(e) => *e,
        other => panic!("slot {slot} is not an edge: {other:?}"),
    }
}

/// Drives `op` to the end, reading each row with `read`.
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

fn rows_work(profile: &CollectProfile, id: u16) -> (u64, u64) {
    (profile.rows_for(OpId(id)), profile.work_for(OpId(id)))
}

#[cfg(feature = "control-test")]
fn assert_live(n: usize) {
    assert_eq!(grax_traverse::cursor_liveness::live_cursors(), n);
}

#[cfg(not(feature = "control-test"))]
fn assert_live(_: usize) {}

type Call = (&'static str, NodeId, NodeId, Direction, Option<RelTypeId>);

/// Records every call. `edges_between` yields one relationship whose id is `from`; `neighbors(n)`
/// yields two, to `n + 1` and `n + 2`, with ids `10n + 1` and `10n + 2`.
#[derive(Default)]
struct Recording {
    calls: RefCell<Vec<Call>>,
}

impl Topology for Recording {
    type Neighbors<'read> = Neighbors<'read>;

    fn neighbors(
        &self,
        n: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Result<Neighbors<'_>, TopologyError> {
        self.calls.borrow_mut().push(("neighbors", n, n, d, t));
        let rel = |k| {
            Ok(EdgeRef {
                edge: EdgeId(10 * n.0 + k),
                other: NodeId(n.0 + k),
                ty: RelTypeId(0),
                dir: Direction::Outgoing,
            })
        };
        Ok(Neighbors::owned(vec![rel(1), rel(2)]))
    }

    fn degree(&self, _: NodeId, _: Direction, _: Option<RelTypeId>) -> Result<u64, TopologyError> {
        Ok(0)
    }

    fn edges_between(
        &self,
        from: NodeId,
        into: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Result<Neighbors<'_>, TopologyError> {
        self.calls
            .borrow_mut()
            .push(("edges_between", from, into, d, t));
        Ok(Neighbors::owned(vec![Ok(EdgeRef {
            edge: EdgeId(from.0),
            other: into,
            ty: RelTypeId(0),
            dir: Direction::Outgoing,
        })]))
    }
}

/// Fails to open from `NodeId(2)`; from any other node yields one relationship (to `into`, or to
/// `NodeId(3)` for `neighbors`), then an error.
struct Failing;

impl Topology for Failing {
    type Neighbors<'read> = Neighbors<'read>;

    fn neighbors(
        &self,
        n: NodeId,
        d: Direction,
        t: Option<RelTypeId>,
    ) -> Result<Neighbors<'_>, TopologyError> {
        self.edges_between(n, NodeId(3), d, t)
    }

    fn degree(&self, _: NodeId, _: Direction, _: Option<RelTypeId>) -> Result<u64, TopologyError> {
        Ok(0)
    }

    fn edges_between(
        &self,
        from: NodeId,
        into: NodeId,
        _: Direction,
        _: Option<RelTypeId>,
    ) -> Result<Neighbors<'_>, TopologyError> {
        if from == NodeId(2) {
            return Err(TopologyError::MissingNode(from));
        }
        let rel = EdgeRef {
            edge: EdgeId(7),
            other: into,
            ty: RelTypeId(0),
            dir: Direction::Outgoing,
        };
        Ok(Neighbors::owned(vec![
            Ok(rel),
            Err(TopologyError::MissingNode(from)),
        ]))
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
fn closes_through_edges_between_never_neighbors() {
    let fake = Recording::default();
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let ids = vec![NodeId(1), NodeId(2), NodeId(3)];
    let mut op = close(1, seed(ids.clone()), &fake, 0, 0, 1, Direction::Both, T0);
    let closed = drive(op.as_mut(), &ctx, 2, |f| edge_in(f, 1));
    assert_eq!(closed, [EdgeId(1), EdgeId(2), EdgeId(3)]);
    let expected: Vec<Call> = ids
        .iter()
        .map(|&n| ("edges_between", n, n, Direction::Both, T0))
        .collect();
    assert_eq!(*fake.calls.borrow(), expected, "once per row, never a scan");
    assert_eq!(rows_work(&profile, 1), (3, 3));
}

#[test]
fn the_triangle_closes_in_three_rotations() {
    let owned = temp_db("into-triangle");
    let db = owned.handle();
    let (a, b, c) = (node(db), node(db), node(db));
    let ab = edge(db, a, b, 0);
    let bc = edge(db, b, c, 0);
    let ca = edge(db, c, a, 0);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(4);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let out = Direction::Outgoing;
    let first = expand(1, seed(vec![a, b, c]), &topo, 0, 1, out, None);
    let second = expand(2, first, &topo, 1, 3, out, None);
    let mut closing = close(3, second, &topo, 3, 0, 5, out, None);
    let rows = drive(closing.as_mut(), &ctx, 6, |f| {
        let nodes = (node_in(f, 0), node_in(f, 1), node_in(f, 3));
        (nodes, [edge_in(f, 2), edge_in(f, 4), edge_in(f, 5)])
    });
    assert_eq!(
        rows,
        [
            ((a, b, c), [ab, bc, ca]),
            ((b, c, a), [bc, ca, ab]),
            ((c, a, b), [ca, ab, bc]),
        ]
    );
    assert_eq!(rows_work(&profile, 3), (3, 3));
}

#[test]
fn a_self_loop_closes_once_and_stays_used() {
    let owned = temp_db("into-self-loop");
    let db = owned.handle();
    let (a, b) = (node(db), node(db));
    let aa = edge(db, a, a, 0);
    let ab = edge(db, a, b, 0);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);
    for direction in [Direction::Outgoing, Direction::Incoming, Direction::Both] {
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let closing = close(1, seed(vec![a]), &topo, 0, 0, 1, direction, None);
        let mut onward = expand(2, closing, &topo, 0, 2, Direction::Both, None);
        let rows = drive(onward.as_mut(), &ctx, 4, |f| {
            (edge_in(f, 1), node_in(f, 2), edge_in(f, 3))
        });
        assert_eq!(
            rows,
            [(aa, b, ab)],
            "{direction:?}: the closed loop is not reused"
        );
        assert_eq!(rows_work(&profile, 1), (1, 1), "{direction:?}: once");
    }
}

#[test]
fn filters_direction_and_type_over_parallel_edges() {
    let owned = temp_db("into-filters");
    let db = owned.handle();
    let (a, b, c) = (node(db), node(db), node(db));
    edge(db, a, c, 2); // so `neighbors(a)` differs from `edges_between(a, b)`
    let ab0 = edge(db, a, b, 0);
    let ab1 = edge(db, a, b, 1);
    let ba0 = edge(db, b, a, 0);
    let store = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let selector = TopologyImpl::store(db.snapshot_read().expect("snapshot"));

    /// Binds b through `Expand` behind a `ScopeMark` (so its edge is out of scope), then closes
    /// from a onto b.
    fn closed<T: Topology + ?Sized>(
        topo: &T,
        (a, b): (NodeId, NodeId),
        direction: Direction,
        rel_type: Option<RelTypeId>,
    ) -> Vec<EdgeId> {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(4);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let to_b = expand(1, seed(vec![a]), topo, 0, 1, Direction::Outgoing, T0);
        let scoped = Box::new(ScopeMark::new(OpId(2), to_b));
        let mut op = close(3, scoped, topo, 0, 1, 3, direction, rel_type);
        let rows = drive(op.as_mut(), &ctx, 4, |f| {
            assert_eq!(node_in(f, 1), b);
            edge_in(f, 3)
        });
        let n = rows.len() as u64;
        assert_eq!(rows_work(&profile, 3), (n, n), "{direction:?} {rel_type:?}");
        let direct: Vec<EdgeId> = topo
            .edges_between(a, b, direction, rel_type)
            .expect("open")
            .map(|r| r.expect("item").edge)
            .collect();
        assert_eq!(
            rows, direct,
            "the topology's order, {direction:?} {rel_type:?}"
        );
        rows
    }

    let sorted = |mut v: Vec<EdgeId>| {
        v.sort();
        v
    };
    let cases = [
        (Direction::Outgoing, None, vec![ab0, ab1]),
        (Direction::Outgoing, T0, vec![ab0]),
        (Direction::Outgoing, T1, vec![ab1]),
        (Direction::Incoming, None, vec![ba0]),
        (Direction::Incoming, T0, vec![ba0]),
        (Direction::Incoming, T1, vec![]),
        (Direction::Both, None, vec![ab0, ab1, ba0]),
        (Direction::Both, T0, vec![ab0, ba0]),
        (Direction::Both, T1, vec![ab1]),
    ];
    for (direction, rel_type, expected) in cases {
        let rows = closed(&store, (a, b), direction, rel_type);
        assert_eq!(
            sorted(rows.clone()),
            sorted(expected),
            "{direction:?} {rel_type:?}"
        );
        assert_eq!(
            closed(&selector, (a, b), direction, rel_type),
            rows,
            "backing parity"
        );
    }
}

#[test]
fn an_edge_on_the_trail_is_examined_not_reused() {
    let owned = temp_db("into-unique");
    let db = owned.handle();
    let (a, b) = (node(db), node(db));
    let e1 = edge(db, a, b, 0);
    let e2 = edge(db, b, a, 1);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);

    let run = |rel_type: Option<RelTypeId>| {
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let to_b = expand(1, seed(vec![a]), &topo, 0, 1, Direction::Both, rel_type);
        let mut op = close(2, to_b, &topo, 1, 0, 3, Direction::Both, rel_type);
        let rows = drive(op.as_mut(), &ctx, 4, |f| (edge_in(f, 2), edge_in(f, 3)));
        (rows, rows_work(&profile, 2))
    };
    assert_eq!(
        run(None),
        (vec![(e1, e2), (e2, e1)], (2, 4)),
        "each close skips the edge its expansion bound, as work"
    );
    assert_eq!(
        run(T0),
        (Vec::new(), (0, 1)),
        "a—b—a over one edge closes nothing"
    );
}

#[test]
fn a_pending_edge_closes_over_a_local_read() {
    let owned = temp_db("into-local");
    let db = owned.handle();
    let (a, b) = (node(db), node(db));
    let e1 = edge(db, a, b, 0);
    let w = db.begin_write().expect("begin write");
    w.delete_edge(e1).expect("pending delete");
    let e2 = w
        .create_edge(a, b, RelTypeId(0), PropMap::new())
        .expect("pending edge");

    fn closed<T: Topology + ?Sized>(topo: &T, a: NodeId) -> Vec<EdgeId> {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(4);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let to_b = expand(1, seed(vec![a]), topo, 0, 1, Direction::Outgoing, None);
        let scoped = Box::new(ScopeMark::new(OpId(2), to_b));
        let mut op = close(3, scoped, topo, 0, 1, 3, Direction::Outgoing, None);
        let rows = drive(op.as_mut(), &ctx, 4, |f| {
            assert_live(2); // the upstream `Expand`'s stream and this one
            edge_in(f, 3)
        });
        assert_live(0);
        rows
    }

    let store = StoreProductTopology::new(w.local_read());
    assert_eq!(
        closed(&store, a),
        [e2],
        "the pending edge, not the deleted one"
    );
    let selector = TopologyImpl::store(w.local_read());
    assert_eq!(closed(&selector, a), [e2]);
    drop((store, selector));
    w.create_edge(b, a, RelTypeId(0), PropMap::new())
        .expect("next staged mutation");
}

#[test]
fn a_topology_error_surfaces_and_fuses() {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let mut frame = Frame::new(2, 8);
    let out = Direction::Outgoing;

    let input = seed(vec![NodeId(1), NodeId(1)]);
    let mut op = close(1, input, &Failing, 0, 0, 1, out, None);
    assert!(op.next(&mut frame, &ctx).expect("first row"));
    assert!(matches!(
        op.next(&mut frame, &ctx),
        Err(TraverseError::Topology(TopologyError::MissingNode(NodeId(
            1
        ))))
    ));
    assert_live(0);
    assert!(
        matches!(op.next(&mut frame, &ctx), Ok(false)),
        "fused, input left"
    );

    let input = seed(vec![NodeId(2), NodeId(1)]);
    let mut op = close(1, input, &Failing, 0, 0, 1, out, None);
    assert!(matches!(
        op.next(&mut frame, &ctx),
        Err(TraverseError::Topology(TopologyError::MissingNode(NodeId(
            2
        ))))
    ));
    assert_live(0);
    assert!(
        matches!(op.next(&mut frame, &ctx), Ok(false)),
        "fused, input left"
    );
}

#[test]
fn input_and_slot_errors_fuse() {
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let mut frame = Frame::new(2, 8);
    let out = Direction::Outgoing;

    let mut op = close(1, Box::new(FailingInput), &Failing, 0, 0, 1, out, None);
    assert!(matches!(
        op.next(&mut frame, &ctx),
        Err(TraverseError::Dangling("input"))
    ));
    assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));

    let single = Box::new(SingleRow::new(OpId(0)));
    let mut op = close(1, single, &Failing, 0, 0, 1, out, None);
    assert!(matches!(
        op.next(&mut frame, &ctx),
        Err(TraverseError::SlotNotNode(0))
    ));
    assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));

    let mut frame = Frame::new(3, 8);
    let input = seed(vec![NodeId(1), NodeId(1)]);
    let mut op = close(1, input, &Failing, 0, 1, 2, out, None);
    assert!(matches!(
        op.next(&mut frame, &ctx),
        Err(TraverseError::SlotNotNode(1))
    ));
    assert!(
        matches!(op.next(&mut frame, &ctx), Ok(false)),
        "fused, input left"
    );
}

#[test]
fn a_set_target_scans_neighbors_never_edges_between() {
    let fake = Recording::default();
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let ids = vec![NodeId(1), NodeId(2), NodeId(3)];
    let members = set(&[NodeId(3), NodeId(4)], &gov);
    let mut op = close_set(
        1,
        seed(ids.clone()),
        &fake,
        0,
        members,
        1,
        Direction::Both,
        T0,
    );
    let rows = drive(op.as_mut(), &ctx, 3, |f| (node_in(f, 1), edge_in(f, 2)));
    let rows: Vec<(u64, u64)> = rows.into_iter().map(|(n, e)| (n.0, e.0)).collect();
    assert_eq!(rows, [(3, 12), (3, 21), (4, 22), (4, 31)]);
    let expected: Vec<Call> = ids
        .iter()
        .map(|&n| ("neighbors", n, n, Direction::Both, T0))
        .collect();
    assert_eq!(*fake.calls.borrow(), expected, "a scan, never a close");
    assert_eq!(rows_work(&profile, 1), (4, 6), "non-members are work");
}

#[test]
fn a_set_target_keeps_members_and_binds_them() {
    let owned = temp_db("into-set");
    let db = owned.handle();
    let (a, b, c, d, e, z) = (node(db), node(db), node(db), node(db), node(db), node(db));
    let ab = edge(db, a, b, 0);
    edge(db, a, c, 0);
    let ad = edge(db, a, d, 1);
    let ea = edge(db, e, a, 0);
    let store = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let selector = TopologyImpl::store(db.snapshot_read().expect("snapshot"));

    /// The rows of a set target from a, checked against the topology's own stream from a filtered
    /// by membership; every entry of that stream is work.
    fn kept<T: Topology + ?Sized>(
        topo: &T,
        a: NodeId,
        members: &[NodeId],
        direction: Direction,
        rel_type: Option<RelTypeId>,
    ) -> Vec<(NodeId, EdgeId)> {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let target = set(members, &gov);
        let mut op = close_set(1, seed(vec![a]), topo, 0, target, 1, direction, rel_type);
        let rows = drive(op.as_mut(), &ctx, 3, |f| (node_in(f, 1), edge_in(f, 2)));
        let entries: Vec<EdgeRef> = topo
            .neighbors(a, direction, rel_type)
            .expect("open")
            .map(|r| r.expect("item"))
            .collect();
        let expected: Vec<(NodeId, EdgeId)> = entries
            .iter()
            .filter(|r| members.contains(&r.other))
            .map(|r| (r.other, r.edge))
            .collect();
        assert_eq!(rows, expected, "{direction:?} {rel_type:?}");
        let work = entries.len() as u64;
        assert_eq!(rows_work(&profile, 1), (rows.len() as u64, work));
        rows
    }

    let members = [b, d, e, z];
    for direction in [Direction::Outgoing, Direction::Incoming, Direction::Both] {
        for rel_type in [None, T0, T1] {
            let rows = kept(&store, a, &members, direction, rel_type);
            assert_eq!(
                kept(&selector, a, &members, direction, rel_type),
                rows,
                "backing parity"
            );
        }
    }
    let mut both = kept(&store, a, &members, Direction::Both, None);
    both.sort();
    assert_eq!(both, [(b, ab), (d, ad), (e, ea)]);
    assert!(kept(&store, a, &[], Direction::Both, None).is_empty());
}

#[test]
fn a_set_target_skips_edges_on_the_trail() {
    let owned = temp_db("into-set-unique");
    let db = owned.handle();
    let (a, b) = (node(db), node(db));
    let ab = edge(db, a, b, 0);
    let ba = edge(db, b, a, 0);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(3);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let to_b = expand(1, seed(vec![a]), &topo, 0, 1, Direction::Both, None);
    let mut op = close_set(2, to_b, &topo, 1, set(&[a], &gov), 3, Direction::Both, None);
    let rows = drive(op.as_mut(), &ctx, 5, |f| (edge_in(f, 2), edge_in(f, 4)));
    assert_eq!(rows, [(ab, ba), (ba, ab)]);
    assert_eq!(rows_work(&profile, 2), (2, 4), "each skip is work");
}

#[test]
fn under_eager_each_row_keeps_its_closing_edge() {
    let owned = temp_db("into-set-eager");
    let db = owned.handle();
    let (a, b, c) = (node(db), node(db), node(db));
    let ab = edge(db, a, b, 0);
    let ac = edge(db, a, c, 0);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(4);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let members = set(&[b, c], &gov);
    let closing = close_set(
        1,
        seed(vec![a]),
        &topo,
        0,
        members,
        1,
        Direction::Outgoing,
        None,
    );
    let eager = Box::new(Eager::new(OpId(2), closing));
    let mut onward = expand(3, eager, &topo, 0, 3, Direction::Both, None);
    let rows = drive(onward.as_mut(), &ctx, 5, |f| {
        (node_in(f, 1), edge_in(f, 2), edge_in(f, 4))
    });
    assert_eq!(
        rows,
        [(b, ab, ac), (c, ac, ab)],
        "every buffered row, not only the last, keeps its closing edge in scope"
    );
}

#[test]
fn a_pending_edge_to_a_member_over_a_local_read() {
    let owned = temp_db("into-set-local");
    let db = owned.handle();
    let (a, b, c, d) = (node(db), node(db), node(db), node(db));
    let e1 = edge(db, a, b, 0);
    let w = db.begin_write().expect("begin write");
    w.delete_edge(e1).expect("pending delete");
    let e2 = w
        .create_edge(a, c, RelTypeId(0), PropMap::new())
        .expect("pending edge to a member");
    w.create_edge(a, d, RelTypeId(0), PropMap::new())
        .expect("pending edge to a non-member");

    fn kept<T: Topology + ?Sized>(topo: &T, a: NodeId, members: &[NodeId]) -> Vec<EdgeId> {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let target = set(members, &gov);
        let mut op = close_set(
            1,
            seed(vec![a]),
            topo,
            0,
            target,
            1,
            Direction::Outgoing,
            None,
        );
        let rows = drive(op.as_mut(), &ctx, 3, |f| {
            assert_live(1);
            edge_in(f, 2)
        });
        assert_live(0);
        rows
    }

    let store = StoreProductTopology::new(w.local_read());
    assert_eq!(kept(&store, a, &[b, c]), [e2], "pending, not deleted");
    let selector = TopologyImpl::store(w.local_read());
    assert_eq!(kept(&selector, a, &[b, c]), [e2]);
    drop((store, selector));
    w.create_edge(b, a, RelTypeId(0), PropMap::new())
        .expect("next staged mutation");
}

#[test]
fn the_set_is_held_while_the_operator_lives() {
    let owned = temp_db("into-set-held");
    let db = owned.handle();
    let (a, b, c) = (node(db), node(db), node(db));
    edge(db, a, b, 0);
    edge(db, a, c, 0);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);
    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let query = || gov.in_use_by(MemoryOwner::Query);
    let out = Direction::Outgoing;
    let mut frame = Frame::new(3, 8);

    let members = set(&[b, c], &gov);
    let held = query();
    assert!(held > 0, "the set is charged");
    let mut op = close_set(1, seed(vec![a]), &topo, 0, members, 1, out, None);
    for _ in 0..2 {
        assert!(op.next(&mut frame, &ctx).expect("row"));
        assert_eq!(query(), held);
        assert_live(1);
    }
    assert!(!op.next(&mut frame, &ctx).expect("end"));
    assert_eq!(query(), 0, "released at the end, before the drop");
    assert_live(0);

    let mut op = close_set(1, seed(vec![a]), &topo, 0, set(&[b, c], &gov), 1, out, None);
    assert!(op.next(&mut frame, &ctx).expect("row"));
    assert_eq!(query(), held, "held mid-stream");
    drop(op);
    assert_eq!(query(), 0, "released on drop");
    assert_live(0);

    for first in [NodeId(1), NodeId(2)] {
        let input = seed(vec![first, NodeId(1)]);
        let target = set(&[NodeId(3)], &gov);
        let mut op = close_set(1, input, &Failing, 0, target, 1, out, None);
        if first == NodeId(1) {
            assert!(op.next(&mut frame, &ctx).expect("first row"));
        }
        assert!(matches!(
            op.next(&mut frame, &ctx),
            Err(TraverseError::Topology(TopologyError::MissingNode(n))) if n == first
        ));
        assert_eq!(query(), 0, "released at the error");
        assert_live(0);
        assert!(
            matches!(op.next(&mut frame, &ctx), Ok(false)),
            "fused, input left"
        );
    }

    let mut frame = Frame::new(3, 8);
    let single = Box::new(SingleRow::new(OpId(0)));
    let mut op = close_set(
        1,
        single,
        &Failing,
        0,
        set(&[NodeId(3)], &gov),
        1,
        out,
        None,
    );
    assert!(matches!(
        op.next(&mut frame, &ctx),
        Err(TraverseError::SlotNotNode(0))
    ));
    assert_eq!(query(), 0, "released at a slot error");
    assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
}

#[cfg(feature = "control-test")]
mod counted {
    use std::cell::RefCell;
    use std::rc::Rc;

    use grax_traverse::cursor_liveness::live_cursors;

    use super::*;

    /// Wraps an input, recording `live_cursors()` at each pull.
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
            self.seen.borrow_mut().push(live_cursors());
            self.input.next(frame, ctx)
        }
    }

    #[test]
    fn counts_its_stream_only_while_live() {
        let owned = temp_db("into-count");
        let db = owned.handle();
        let a = node(db);
        edge(db, a, a, 0);
        edge(db, a, a, 1);
        let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let out = Direction::Outgoing;
        let mut frame = Frame::new(2, 8);

        let mut op = close(1, seed(vec![a]), &topo, 0, 0, 1, out, None);
        assert_eq!(live_cursors(), 0, "building opens nothing");
        for _ in 0..2 {
            assert!(op.next(&mut frame, &ctx).expect("row"));
            assert_eq!(live_cursors(), 1);
        }
        assert!(!op.next(&mut frame, &ctx).expect("end"));
        assert_eq!(live_cursors(), 0, "released at the end, before the drop");

        let mut op = close(1, seed(vec![a]), &topo, 0, 0, 1, out, None);
        assert!(op.next(&mut frame, &ctx).expect("row"));
        assert_eq!(live_cursors(), 1);
        drop(op);
        assert_eq!(live_cursors(), 0, "released on drop");

        let seen = Rc::default();
        let input = Box::new(Sampling {
            input: seed(vec![a, a]),
            seen: Rc::clone(&seen),
        });
        let mut op = close(1, input, &topo, 0, 0, 1, out, None);
        assert_eq!(drive(op.as_mut(), &ctx, 2, |_| ()).len(), 4);
        assert_eq!(
            *seen.borrow(),
            [0, 0, 0],
            "no stream live at any input pull"
        );
    }
}
