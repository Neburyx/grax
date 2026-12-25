//! The expansion surface as `grax-query` builds it.
//!
//! Each shape cites the consumer line it mirrors (`grax-query/src/` unless the path says
//! otherwise). A missing member, bound or signature is a compile error here. Behaviour is proven by
//! each operator's own tests; the assertions here only keep every shape reached from a test.

use grax_core::{
    DatabaseId, Direction, EdgeId, MemoryGovernor, MemoryOwner, NodeId, PropMap, RelTypeId,
    ResultCell,
};
use grax_storage::{Database, QueryReadProduct, SnapshotRead};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{StoreProductTopology, Topology, TopologyImpl};
use grax_traverse::{
    AllNodesScan, BoundSet, Caps, CollectProfile, Eager, EvalCell, ExecCtx, Expand, ExpandInto,
    Frame, IntoTarget, MaterializeResults, NoProfile, NodesByIds, OpId, Operator, ProfileSink,
    Project, ProjectFn, Timed, TraverseError, VarLengthExpand, VarTarget,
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

/// `execute.rs:140-184`, cut to the arm `build_set`'s `?` needs.
#[derive(Debug, thiserror::Error)]
enum ExecError {
    #[error(transparent)]
    Traverse(#[from] TraverseError),
}

/// `execute.rs:3418-3505`: the consumer's own raw-id `Query` reservation stays alive across
/// `BoundSet::build(ids, self.governor)?`, which reserves the hashed set separately.
fn build_set(ids: Vec<NodeId>, governor: &MemoryGovernor) -> Result<BoundSet, ExecError> {
    let raw_reservation = governor
        .try_reserve(MemoryOwner::Query, 0)
        .map_err(TraverseError::from)?;
    let set = BoundSet::build(ids, governor)?;
    drop(raw_reservation);
    Ok(set)
}

/// `physical.rs:57-71` `PhysicalCloseTarget`; the `BuildSet` arm's seek is reduced to its resolved
/// candidate ids.
enum CloseTarget {
    Slot(Slot),
    BuildSet { ids: Vec<NodeId>, to_slot: Slot },
}

/// `execute.rs:3056-3104`: the target becomes `(IntoTarget::Node(s.0), s.0)` or `(IntoTarget::Set
/// { set, to_slot: to_slot.0 }, to_slot.0)`, then `self.maybe_timed(id, Box::new(ExpandInto::new(id,
/// child, self.topology, from.0, edge_slot, *direction, rel_ty(rel_type), into_target)))`;
/// `node_slot` feeds the target's checks.
#[allow(clippy::too_many_arguments)]
fn expand_into<'t, P: ProfileSink + 't, T: Topology + ?Sized>(
    timed: bool,
    id: OpId,
    child: BoxedOp<'t, P>,
    topology: &'t T,
    governor: &MemoryGovernor,
    from: Slot,
    target: &CloseTarget,
    edge_slot: usize,
    direction: &Direction,
    rel_type: &BoundRelType,
) -> Result<(BoxedOp<'t, P>, usize), ExecError> {
    let (into_target, node_slot) = match target {
        CloseTarget::Slot(s) => (IntoTarget::Node(s.0), s.0),
        CloseTarget::BuildSet { ids, to_slot } => {
            let set = build_set(ids.clone(), governor)?;
            (
                IntoTarget::Set {
                    set,
                    to_slot: to_slot.0,
                },
                to_slot.0,
            )
        }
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
    Ok((op, node_slot))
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
            &gov,
            Slot(1),
            &target,
            3,
            &out,
            &any,
        )
        .expect("compile");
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

/// scan(a), then close from a onto the built set `{b}`: `(b, edge)` per timed arm.
fn close_onto_set<T: Topology + ?Sized>(
    topology: &T,
    a: NodeId,
    b: NodeId,
) -> Vec<(NodeId, EdgeId)> {
    let mut rows = Vec::new();
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let scan: BoxedOp<'_, CollectProfile> = Box::new(NodesByIds::new(OpId(0), vec![a], 0));
        let target = CloseTarget::BuildSet {
            ids: vec![b],
            to_slot: Slot(1),
        };
        let (mut op, node_slot) = expand_into(
            timed,
            OpId(1),
            scan,
            topology,
            &gov,
            Slot(0),
            &target,
            2,
            &Direction::Outgoing,
            &BoundRelType::Any,
        )
        .expect("compile");
        assert_eq!(node_slot, 1);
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
fn expand_into_set_shape() {
    let target = TemporaryDatabaseTarget::reserve("mirror-expand-into-set").expect("reserve");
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
    db.create_edge(a, c, RelTypeId(0), PropMap::new())
        .expect("a->c");

    let store: StoreProductTopology<SnapshotRead> =
        StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let selector: TopologyImpl<SnapshotRead> =
        TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    assert_eq!(close_onto_set(&store, a, b), [(b, ab), (b, ab)]);
    assert_eq!(close_onto_set(&selector, a, b), [(b, ab), (b, ab)]);

    let refusing = MemoryGovernor::new(0);
    assert!(matches!(
        build_set(vec![a, b], &refusing),
        Err(ExecError::Traverse(TraverseError::Resource(_)))
    ));
}

/// `physical.rs:74-88` `PhysicalVarTarget`; the `Set` arm's seek is reduced to its resolved
/// candidate ids.
enum VarTargetShape {
    Any,
    Node(Slot),
    Set { ids: Vec<NodeId> },
}

/// `execute.rs:3127-3167`: `vmin = min.unwrap_or(1).max(0) as usize`, `vmax` from `max` or
/// `self.caps.max_path_len`, the target per `:3143-3151` (`Any => VarTarget::Any`, `Node(s) =>
/// VarTarget::Node(s.0)`, `Set { .. } => VarTarget::Set(self.build_set(..)?)`), then
/// `self.maybe_timed(id, Box::new(VarLengthExpand::new(id, child, self.topology, from.0, to.0,
/// path_slot, *direction, rel_ty(rel_type), vmin, vmax, var_target)))`, with `.unbounded()` on the
/// operator when `max` is `None`.
#[allow(clippy::too_many_arguments)]
fn var_length_expand<'t, P: ProfileSink + 't, T: Topology + ?Sized>(
    timed: bool,
    id: OpId,
    child: BoxedOp<'t, P>,
    topology: &'t T,
    governor: &MemoryGovernor,
    caps: &Caps,
    from: Slot,
    to: Slot,
    path_slot: usize,
    direction: &Direction,
    rel_type: &BoundRelType,
    min: &Option<i64>,
    max: &Option<i64>,
    target: &VarTargetShape,
) -> Result<BoxedOp<'t, P>, ExecError> {
    let vmin = min.unwrap_or(1).max(0) as usize;
    let vmax = match max {
        Some(m) => (*m).max(0) as usize,
        None => caps.max_path_len,
    };
    let var_target = match target {
        VarTargetShape::Any => VarTarget::Any,
        VarTargetShape::Node(s) => VarTarget::Node(s.0),
        VarTargetShape::Set { ids } => VarTarget::Set(build_set(ids.clone(), governor)?),
    };
    let mut walk = VarLengthExpand::new(
        id,
        child,
        topology,
        from.0,
        to.0,
        path_slot,
        *direction,
        rel_ty(rel_type),
        vmin,
        vmax,
        var_target,
    );
    if max.is_none() {
        walk = walk.unbounded();
    }
    Ok(maybe_timed(timed, id, Box::new(walk)))
}

/// scan(a), then `*min..max` outgoing onto `target`: the `PathRef` edges per row, per timed arm.
fn var_paths<T: Topology + ?Sized>(
    topology: &T,
    a: NodeId,
    min: Option<i64>,
    max: Option<i64>,
    target: &VarTargetShape,
) -> Result<Vec<Vec<EdgeId>>, TraverseError> {
    let mut rows = Vec::new();
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let caps = Caps::default();
        let ctx = ExecCtx::new(&profile, &gov, caps);
        let scan: BoxedOp<'_, CollectProfile> = Box::new(NodesByIds::new(OpId(0), vec![a], 0));
        let mut op = var_length_expand(
            timed,
            OpId(1),
            scan,
            topology,
            &gov,
            &caps,
            Slot(0),
            Slot(1),
            2,
            &Direction::Outgoing,
            &BoundRelType::Any,
            &min,
            &max,
            target,
        )
        .map_err(|ExecError::Traverse(e)| e)?;
        let mut frame = Frame::new(3, 8);
        let before = rows.len();
        while op.next(&mut frame, &ctx)? {
            match frame.get(2) {
                EvalCell::PathRef { edges, .. } => rows.push(edges.clone()),
                other => panic!("unexpected cell {other:?}"),
            }
        }
        assert_eq!(profile.rows_for(OpId(1)) as usize, rows.len() - before);
    }
    Ok(rows)
}

#[test]
fn var_length_expand_shape() {
    let target = TemporaryDatabaseTarget::reserve("mirror-var-length").expect("reserve");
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
    let selector: TopologyImpl<SnapshotRead> =
        TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    let any = VarTargetShape::Any;
    let both = vec![vec![ab], vec![ab, bc], vec![ab], vec![ab, bc]];
    for max in [Some(2), None] {
        assert_eq!(var_paths(&store, a, None, max, &any).expect("drive"), both);
        assert_eq!(
            var_paths(&selector, a, None, max, &any).expect("drive"),
            both
        );
    }
    let zero_hop = vec![
        vec![],
        vec![ab],
        vec![ab, bc],
        vec![],
        vec![ab],
        vec![ab, bc],
    ];
    for min in [Some(0), Some(-3)] {
        assert_eq!(
            var_paths(&store, a, min, Some(2), &any).expect("drive"),
            zero_hop
        );
    }
    assert!(matches!(
        var_paths(&store, a, None, Some(65), &any),
        Err(TraverseError::Cap("max_path_len"))
    ));
    let onto_a = VarTargetShape::Node(Slot(0));
    assert_eq!(
        var_paths(&selector, a, Some(0), Some(2), &onto_a).expect("drive"),
        [vec![], vec![]]
    );
    let onto_c = VarTargetShape::Set { ids: vec![c] };
    assert_eq!(
        var_paths(&store, a, None, Some(2), &onto_c).expect("drive"),
        [vec![ab, bc], vec![ab, bc]]
    );
}

// ---- Cross-cutting flows (V3-8): the consumer's expansion shapes, plus a mid-pattern `Eager` ---

/// `physical.rs:98-105`.
#[derive(Clone, Copy, PartialEq)]
enum EdgeOrder {
    AsWritten,
    Reversed,
}

/// `execute.rs:3168-3196`: the named relationship reads `PathRef { edges, .. }` from the path slot,
/// reversed once for `EdgeOrder::Reversed`, through `self.maybe_timed(id, Box::new(Project::new(id,
/// op, vec![(edge_slot.0, item)])))`.
fn path_edges<'t, P: ProfileSink + 't>(
    timed: bool,
    id: OpId,
    op: BoxedOp<'t, P>,
    path_slot: usize,
    edge_slot: Slot,
    edge_order: EdgeOrder,
) -> BoxedOp<'t, P> {
    let item: ProjectFn<'t> = Box::new(move |frame: &Frame| {
        let mut edges = match frame.get(path_slot) {
            EvalCell::PathRef { edges, .. } => edges.clone(),
            _ => {
                return Err(TraverseError::Dangling("variable-length path slot"));
            }
        };
        if edge_order == EdgeOrder::Reversed {
            edges.reverse();
        }
        Ok(EvalCell::List(
            edges.into_iter().map(EvalCell::EdgeRef).collect(),
        ))
    });
    maybe_timed(
        timed,
        id,
        Box::new(Project::new(id, op, vec![(edge_slot.0, item)])),
    )
}

/// `execute.rs:4021`: `self.maybe_timed(eager_id, Box::new(Eager::new(eager_id, child)))`.
fn eager<'t, P: ProfileSink + 't>(timed: bool, id: OpId, child: BoxedOp<'t, P>) -> BoxedOp<'t, P> {
    maybe_timed(timed, id, Box::new(Eager::new(id, child)))
}

/// `execute.rs:2966-3196`, `:2331-2338`: scan(a) → `Expand` (a)-[e1]->(b) → `ExpandInto(Node)`
/// (b)-[e2]->(a) → optional `Eager` → `VarLengthExpand(Any)` (a)-[p*1..2]-(d) → the path's edges,
/// every operator through `maybe_timed`, into `MaterializeResults` over that column.
#[allow(clippy::too_many_arguments)]
fn compile<'t, P: ProfileSink + 't, R: QueryReadProduct, T: Topology + ?Sized>(
    view: &'t R,
    topology: &'t T,
    governor: &MemoryGovernor,
    db: DatabaseId,
    timed: bool,
    eager_below: bool,
    edge_order: EdgeOrder,
) -> MaterializeResults<'t, P, R> {
    let out = Direction::Outgoing;
    let any = BoundRelType::Any;
    let scan = maybe_timed(
        timed,
        OpId(0),
        Box::new(AllNodesScan::new(OpId(0), view, 0)),
    );
    let hop = expand(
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
    let back = CloseTarget::Slot(Slot(0));
    let (mut closed, _) = expand_into(
        timed,
        OpId(2),
        hop,
        topology,
        governor,
        Slot(1),
        &back,
        3,
        &out,
        &any,
    )
    .expect("compile");
    if eager_below {
        closed = eager(timed, OpId(3), closed);
    }
    let path = var_length_expand(
        timed,
        OpId(4),
        closed,
        topology,
        governor,
        &Caps::default(),
        Slot(0),
        Slot(4),
        5,
        &Direction::Both,
        &any,
        &None,
        &Some(2),
        &VarTargetShape::Any,
    )
    .expect("compile");
    let named = path_edges(timed, OpId(5), path, 5, Slot(6), edge_order);
    MaterializeResults::from_product(OpId(6), named, view, db, vec![6], Frame::new(7, 8))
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

fn run_flow<T: Topology + ?Sized>(
    view: &SnapshotRead,
    topology: &T,
    db: DatabaseId,
) -> Vec<Vec<Vec<EdgeId>>> {
    let mut runs = Vec::new();
    for timed in [false, true] {
        for eager_below in [false, true] {
            for order in [EdgeOrder::AsWritten, EdgeOrder::Reversed] {
                let gov = MemoryGovernor::new(1 << 20);
                let profile = CollectProfile::new(7);
                let ctx = ExecCtx::new(&profile, &gov, Caps::default());
                let mat = compile(view, topology, &gov, db, timed, eager_below, order);
                let batch = mat.into_batch(&ctx).expect("drive");
                runs.push(edge_lists(&batch));
                assert_eq!(profile.rows_for(OpId(2)), 2, "a-b-a and b-a-b close");
                assert_eq!(profile.rows_for(OpId(4)), 2);
                drop(batch);
                assert_eq!(gov.in_use(), 0, "every charge released");
            }
        }
    }
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let mat =
        compile::<NoProfile, _, _>(view, topology, &gov, db, false, true, EdgeOrder::AsWritten);
    runs.push(edge_lists(&mat.into_batch(&ctx).expect("drive")));
    runs
}

#[test]
fn compile_flow_runs_over_both_backings() {
    let target = TemporaryDatabaseTarget::reserve("mirror-expand-flow").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let [a, b, c, d] = [(); 4].map(|_| db.create_node(Vec::new(), PropMap::new()).expect("node"));
    let rel = |from, to| {
        db.create_edge(from, to, RelTypeId(0), PropMap::new())
            .expect("edge")
    };
    let (_ab, _ba, ac, cd) = (rel(a, b), rel(b, a), rel(a, c), rel(c, d));
    // The path from a skips the closed pair `ab`, `ba` (still on the trail, `Eager` or not).
    let as_written = vec![vec![ac], vec![ac, cd]];
    let reversed = vec![vec![ac], vec![cd, ac]];
    // Per timed arm and `Eager` choice, both orders; then the `NoProfile` run.
    let mut expected: Vec<_> = (0..4)
        .flat_map(|_| [as_written.clone(), reversed.clone()])
        .collect();
    expected.push(as_written);

    let view = db.snapshot_read().expect("snapshot");
    let db_id = db.database_id();
    let store: StoreProductTopology<SnapshotRead> =
        StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let selector: TopologyImpl<SnapshotRead> =
        TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    assert_eq!(run_flow(&view, &store, db_id), expected);
    assert_eq!(run_flow(&view, &selector, db_id), expected);
}

/// scan(a) → `ExpandInto` onto the built set `{b}` → `VarLengthExpand` onto the built set `{c}`:
/// per timed arm, `(b, closing edge, c, path edges)`, with the `Query` charge once compiled.
fn onto_built_sets<T: Topology + ?Sized>(
    topology: &T,
    a: NodeId,
    b: NodeId,
    c: NodeId,
) -> Vec<(NodeId, EdgeId, NodeId, Vec<EdgeId>)> {
    let mut rows = Vec::new();
    for timed in [false, true] {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let scan: BoxedOp<'_, CollectProfile> = Box::new(NodesByIds::new(OpId(0), vec![a], 0));
        let out = Direction::Outgoing;
        let any = BoundRelType::Any;
        let into_b = CloseTarget::BuildSet {
            ids: vec![b],
            to_slot: Slot(1),
        };
        let (closed, _) = expand_into(
            timed,
            OpId(1),
            scan,
            topology,
            &gov,
            Slot(0),
            &into_b,
            2,
            &out,
            &any,
        )
        .expect("compile");
        let onto_c = VarTargetShape::Set { ids: vec![c] };
        let mut op = var_length_expand(
            timed,
            OpId(2),
            closed,
            topology,
            &gov,
            &Caps::default(),
            Slot(1),
            Slot(3),
            4,
            &out,
            &any,
            &None,
            &Some(1),
            &onto_c,
        )
        .expect("compile");
        assert!(gov.in_use_by(MemoryOwner::Query) > 0, "both sets held");
        let mut frame = Frame::new(5, 8);
        while op.next(&mut frame, &ctx).expect("pull") {
            match (frame.get(1), frame.get(2), frame.get(3), frame.get(4)) {
                (
                    EvalCell::NodeRef(n),
                    EvalCell::EdgeRef(e),
                    EvalCell::NodeRef(m),
                    EvalCell::PathRef { edges, .. },
                ) => rows.push((*n, *e, *m, edges.clone())),
                other => panic!("unexpected cells {other:?}"),
            }
        }
        // `execute.rs:929`: the sets go with the tree; here already at the end of the drive.
        assert_eq!(gov.in_use_by(MemoryOwner::Query), 0, "released at the end");
    }
    rows
}

#[test]
fn build_set_flow_into_both_targets() {
    let target = TemporaryDatabaseTarget::reserve("mirror-build-set-flow").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let [a, b, c] = [(); 3].map(|_| db.create_node(Vec::new(), PropMap::new()).expect("node"));
    let ab = db
        .create_edge(a, b, RelTypeId(0), PropMap::new())
        .expect("a->b");
    let bc = db
        .create_edge(b, c, RelTypeId(0), PropMap::new())
        .expect("b->c");

    let store: StoreProductTopology<SnapshotRead> =
        StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let selector: TopologyImpl<SnapshotRead> =
        TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    let row = (b, ab, c, vec![bc]);
    assert_eq!(onto_built_sets(&store, a, b, c), [row.clone(), row.clone()]);
    assert_eq!(onto_built_sets(&selector, a, b, c), [row.clone(), row]);
}
