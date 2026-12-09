//! The closer (V7 division criterion 4): distinct, profiling, work, timed decoration, the
//! shortest-path closure through `Plan::shortest_path`, resource limits and fluent streaming.
//!
//! Each test owns one temporary database through its cleanup authority, and releases every
//! operator, plan, frame, batch, topology and borrowed view before `owned.close()`.

use std::num::NonZeroUsize;
use std::time::Duration;

use grax_core::{
    Direction, EdgeId, LabelId, MemoryGovernor, MemoryOwner, NodeId, PropKeyId, PropMap, RelTypeId,
    ResourceLimit, ResultCell, RowBatch, Value,
};
use grax_storage::{Database, SnapshotRead};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{StoreProductTopology, TopologyImpl};
use grax_traverse::{
    Caps, CollectProfile, Distinct, ExecCtx, Expand, Frame, MaterializeResults, NoProfile,
    NodesByIds, OpId, Operator, Plan, ProfileSink, Timed, TraverseError,
};

const KNOWS: Option<RelTypeId> = Some(RelTypeId(0));
const OUT: Direction = Direction::Outgoing;

/// Node indices into [`Graph::n`].
const A: usize = 0;
const B: usize = 1;
const C: usize = 2;
const D: usize = 3;
const X: usize = 4;
const Y: usize = 5;
const Z: usize = 6;
const I: usize = 7;

fn open(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database")
}

struct Graph {
    n: Vec<NodeId>,
    e: Vec<EdgeId>,
}

/// The diamond a→b→d, a→c→d (labelled 1), the 3-cycle x→y→z→x (labelled 2), all `KNOWS`; a `LIKES`
/// edge a→x; and the isolated i. Each node carries its index as property 1. Edges `e[0..8]` in
/// that order, committed at once.
fn graph(db: &Database) -> Graph {
    let w = db.begin_write().expect("begin write");
    let n: Vec<NodeId> = (0..8)
        .map(|i| {
            let mut props = PropMap::new();
            props.insert(PropKeyId(1), Value::Int(i));
            let label = if i < 4 { LabelId(1) } else { LabelId(2) };
            w.create_node(vec![label], props).expect("node")
        })
        .collect();
    let knows = [(A, B), (A, C), (B, D), (C, D), (X, Y), (Y, Z), (Z, X)];
    let mut e: Vec<EdgeId> = knows
        .iter()
        .map(|&(f, t)| {
            w.create_edge(n[f], n[t], RelTypeId(0), PropMap::new())
                .expect("edge")
        })
        .collect();
    let likes = w.create_edge(n[A], n[X], RelTypeId(1), PropMap::new());
    e.push(likes.expect("edge"));
    w.commit().expect("commit");
    Graph { n, e }
}

/// Materializes the `outputs` slots of `plan` into one batch.
fn run<'t, P: ProfileSink + 't>(
    plan: Plan<'t, P>,
    db: &Database,
    outputs: Vec<usize>,
    frame: Frame,
    ctx: &ExecCtx<'_, P>,
) -> Result<RowBatch, TraverseError> {
    plan.materialize(db.database_id(), outputs, frame)
        .into_batch(ctx)
}

/// The node in column `col` of each row.
fn ids(batch: &RowBatch, col: usize) -> Vec<NodeId> {
    let node = |row: &Vec<ResultCell>| match &row[col] {
        ResultCell::Node(node) => node.id,
        other => panic!("expected a node, got {other:?}"),
    };
    batch.rows().iter().map(node).collect()
}

/// The path in column 0 of each row, as nodes and edges.
fn paths(batch: &RowBatch) -> Vec<(Vec<NodeId>, Vec<EdgeId>)> {
    let path = |row: &Vec<ResultCell>| match &row[0] {
        ResultCell::Path(path) => (path.nodes.clone(), path.edges.clone()),
        other => panic!("expected a path, got {other:?}"),
    };
    batch.rows().iter().map(path).collect()
}

/// A three-slot frame with `to` bound into slot 1, as an earlier operator would leave it.
fn bound(to: NodeId) -> Frame {
    let gov = MemoryGovernor::new(1 << 10);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let mut frame = Frame::new(3, 8);
    let mut bind = NodesByIds::new(OpId(0), vec![to], 1);
    assert!(Operator::next(&mut bind, &mut frame, &ctx).expect("bind"));
    frame
}

#[test]
fn distinct_dedupes_a_plan_expansion_by_entity_identity() {
    let owned = open("s5-distinct");
    let view = owned.borrow();
    let db = view.handle();
    let g = graph(db);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);

    // The plan reaches d twice, once through each side of the diamond.
    let plan = Plan::from_ids(&topo, vec![g.n[A]], 0)
        .expand(0, 1, 2, OUT, KNOWS)
        .expand(1, 3, 4, OUT, KNOWS);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let twice = run(plan, db, vec![3], Frame::new(5, 4), &ctx).expect("plan");
    assert_eq!(ids(&twice, 0), [g.n[D], g.n[D]]);

    // The same expansion under `Distinct`, keyed on the end node, the edge, or the middle and end.
    for (slots, expected) in [(vec![3], 1), (vec![4], 2), (vec![1, 3], 2)] {
        let profile = CollectProfile::new(5);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let seed = Box::new(NodesByIds::new(OpId(0), vec![g.n[A]], 0));
        let mid = Box::new(Expand::new(OpId(1), seed, &topo, 0, 1, 2, OUT, KNOWS));
        let end = Box::new(Expand::new(OpId(2), mid, &topo, 1, 3, 4, OUT, KNOWS));
        let distinct = Box::new(Distinct::new(OpId(3), end, slots.clone()));
        let frame = Frame::new(5, 4);
        let mat = MaterializeResults::from_product(
            OpId(4),
            distinct,
            topo.read(),
            db.database_id(),
            vec![3],
            frame,
        );
        let once = mat.into_batch(&ctx).expect("distinct");
        assert_eq!(once.rows().len(), expected, "{slots:?}");
        assert!(ids(&once, 0).iter().all(|&id| id == g.n[D]));
        assert_eq!(
            (profile.rows_for(OpId(2)), profile.rows_for(OpId(3))),
            (2, expected as u64)
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query),
            0,
            "the seen set is released at the end"
        );
        drop(once);
    }
    drop(twice);
    assert_eq!(gov.in_use(), 0);
    drop((topo, view));
    owned.close().expect("close");
}

#[test]
fn distinct_under_a_tiny_ceiling_refuses_and_releases() {
    let owned = open("s5-ceiling");
    let view = owned.borrow();
    let db = view.handle();
    let g = graph(db);
    let roomy = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &roomy, Caps::default());

    // One key's charge, measured on a governor with room to spare.
    let mut frame = Frame::new(1, 0);
    let seed = Box::new(NodesByIds::new(OpId(0), g.n.clone(), 0));
    let mut distinct = Distinct::new(OpId(1), seed, vec![0]);
    assert!(distinct.next(&mut frame, &ctx).expect("first key"));
    let key = roomy.in_use_by(MemoryOwner::Query);
    assert!(key > 0, "a seen key is charged to Query");
    drop(distinct);
    assert_eq!(roomy.in_use(), 0);

    // Tiny ceiling: only a handful of distinct keys fit before the governor refuses.
    let gov = MemoryGovernor::new(3 * key + key / 2);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let seed = Box::new(NodesByIds::new(OpId(0), g.n.clone(), 0));
    let mut distinct = Distinct::new(OpId(1), seed, vec![0]);
    let mut kept = Vec::new();
    let error = loop {
        match distinct.next(&mut frame, &ctx) {
            Ok(true) => kept.push(frame.node_at(0).expect("node")),
            Ok(false) => panic!("eight keys cannot fit under three and a half"),
            Err(e) => break e,
        }
    };
    assert_eq!(kept, g.n[..3]);
    match error {
        TraverseError::Resource(limit) => {
            assert_eq!(limit.owner, MemoryOwner::Query);
            assert_eq!(limit.cap, 3 * key + key / 2);
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert_eq!(gov.in_use(), 0, "the refusal released the seen set");
    assert!(!distinct.next(&mut frame, &ctx).expect("fused"));
    drop((distinct, frame, view));
    owned.close().expect("close");
}

#[test]
fn profile_counts_rows_and_work_per_op_id_through_a_plan() {
    let owned = open("s5-profile");
    let view = owned.borrow();
    let db = view.handle();
    let g = graph(db);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);
    let seeds = vec![g.n[A], g.n[B], g.n[C], g.n[D], g.n[I]];
    let c = g.n[C];
    let plan = || {
        Plan::from_ids(&topo, seeds.clone(), 0)
            .expand(0, 1, 2, OUT, KNOWS)
            .filter(Box::new(move |f: &Frame| Ok(f.node_at(1)? != c)))
            .limit(3)
    };

    // Ids 0..5 in build order: seed, expand, filter, limit, materialize.
    let profile = CollectProfile::new(5);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let batch = run(plan(), db, vec![0, 1], Frame::new(3, 4), &ctx).expect("plan");
    assert_eq!(ids(&batch, 0), [g.n[A], g.n[B], g.n[C]]);
    assert_eq!(ids(&batch, 1), [g.n[B], g.n[D], g.n[D]]);
    let rows: Vec<u64> = (0..5).map(|i| profile.rows_for(OpId(i))).collect();
    assert_eq!(rows, [3, 4, 3, 3, 3], "the limit stops the seed after c");
    let work: Vec<u64> = (0..5).map(|i| profile.work_for(OpId(i))).collect();
    assert_eq!(
        work,
        [0, 4, 4, 0, 6],
        "relationships read, predicates run, entities hydrated"
    );
    assert_eq!(profile.rows_for(OpId(5)), 0, "past the plan");

    // A sink sized short ignores the ids it does not hold, and the rows are unchanged.
    let short = CollectProfile::new(2);
    let ctx = ExecCtx::new(&short, &gov, Caps::default());
    let again = run(plan(), db, vec![0, 1], Frame::new(3, 4), &ctx).expect("short");
    assert_eq!(format!("{:?}", again.rows()), format!("{:?}", batch.rows()));
    assert_eq!((short.rows_for(OpId(1)), short.rows_for(OpId(4))), (4, 0));
    drop((batch, again));
    assert_eq!(gov.in_use(), 0);
    drop((topo, view));
    owned.close().expect("close");
}

#[test]
fn work_counter_counts_skipped_candidates_not_just_emitted_rows() {
    let owned = open("s5-work");
    let view = owned.borrow();
    let db = view.handle();
    let g = graph(db);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);

    // b ← a, then every relationship of a: a→b is on the trail, so it is read and skipped.
    let profile = CollectProfile::new(4);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let plan = Plan::from_ids(&topo, vec![g.n[B]], 0)
        .expand(0, 1, 2, Direction::Incoming, KNOWS)
        .expand(1, 3, 4, Direction::Both, None);
    let batch = run(plan, db, vec![3], Frame::new(5, 4), &ctx).expect("plan");
    assert_eq!(ids(&batch, 0), [g.n[C], g.n[X]]);
    assert_eq!(
        (profile.rows_for(OpId(1)), profile.work_for(OpId(1))),
        (1, 1)
    );
    assert_eq!(
        (profile.rows_for(OpId(2)), profile.work_for(OpId(2))),
        (2, 3)
    );
    assert!(profile.work_for(OpId(2)) > profile.rows_for(OpId(2)));

    // From a with nothing on the trail, every candidate is a row: work equals rows.
    let fresh = CollectProfile::new(3);
    let ctx = ExecCtx::new(&fresh, &gov, Caps::default());
    let plan = Plan::from_ids(&topo, vec![g.n[A]], 0).expand(0, 1, 2, Direction::Both, None);
    let all = run(plan, db, vec![1], Frame::new(3, 4), &ctx).expect("plan");
    assert_eq!(ids(&all, 0), [g.n[B], g.n[C], g.n[X]]);
    assert_eq!((fresh.rows_for(OpId(1)), fresh.work_for(OpId(1))), (3, 3));

    // The emitted edges are a's other two: a→b, read and skipped, is never one of them.
    let plan = Plan::from_ids(&topo, vec![g.n[B]], 0)
        .expand(0, 1, 2, Direction::Incoming, KNOWS)
        .expand(1, 3, 4, Direction::Both, None);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let edges = run(plan, db, vec![4], Frame::new(5, 4), &ctx).expect("edges");
    let edge = |row: &Vec<ResultCell>| match &row[0] {
        ResultCell::Edge(edge) => edge.id,
        other => panic!("expected an edge, got {other:?}"),
    };
    let walked: Vec<EdgeId> = edges.rows().iter().map(edge).collect();
    assert_eq!(
        walked,
        [g.e[1], g.e[7]],
        "a→b ({:?}) is never emitted",
        g.e[0]
    );
    drop((batch, all, edges));
    assert_eq!(gov.in_use(), 0);
    drop((topo, view));
    owned.close().expect("close");
}

#[test]
fn timed_decorator_records_coarse_time_under_the_wrapped_op_id() {
    let owned = open("s5-timed");
    let view = owned.borrow();
    let db = view.handle();
    let g = graph(db);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);
    let seeds = vec![g.n[A], g.n[B], g.n[C]];

    // The plan: seed, expand, materialize, untimed.
    let plain = CollectProfile::new(3);
    let ctx = ExecCtx::new(&plain, &gov, Caps::default());
    let plan = Plan::from_ids(&topo, seeds.clone(), 0).expand(0, 1, 2, OUT, KNOWS);
    let untimed = run(plan, db, vec![0, 1], Frame::new(3, 4), &ctx).expect("plan");

    // The same tree by hand, its expand wrapped in `Timed` under the expand's own id.
    let timed = CollectProfile::new(3);
    let ctx = ExecCtx::new(&timed, &gov, Caps::default());
    let seed = Box::new(NodesByIds::new(OpId(0), seeds, 0));
    let expand = Box::new(Expand::new(OpId(1), seed, &topo, 0, 1, 2, OUT, KNOWS));
    let wrapped = Box::new(Timed::new(OpId(1), expand));
    let frame = Frame::new(3, 4);
    let mat = MaterializeResults::from_product(
        OpId(2),
        wrapped,
        topo.read(),
        db.database_id(),
        vec![0, 1],
        frame,
    );
    let decorated = mat.into_batch(&ctx).expect("timed");

    assert_eq!(
        format!("{:?}", decorated.rows()),
        format!("{:?}", untimed.rows())
    );
    assert_eq!(ids(&decorated, 1), [g.n[B], g.n[C], g.n[D], g.n[D]]);
    for id in (0..3).map(OpId) {
        let counts = |p: &CollectProfile| (p.rows_for(id), p.work_for(id));
        assert_eq!(
            counts(&timed),
            counts(&plain),
            "{id:?}: time only, never rows or work"
        );
    }
    assert!(timed.time_coarse_for(OpId(1)) > Duration::ZERO);
    assert_eq!(timed.time_coarse_for(OpId(0)), Duration::ZERO);
    assert_eq!(timed.time_coarse_for(OpId(2)), Duration::ZERO);
    for id in (0..3).map(OpId) {
        assert_eq!(plain.time_coarse_for(id), Duration::ZERO, "{id:?}");
    }

    // Under a sink with no clock the decorator is transparent.
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let seed = Box::new(NodesByIds::new(OpId(0), vec![g.n[A]], 0));
    let expand = Box::new(Expand::new(OpId(1), seed, &topo, 0, 1, 2, OUT, KNOWS));
    let mut wrapped = Timed::new(OpId(1), expand);
    let mut frame = Frame::new(3, 4);
    let mut seen = Vec::new();
    while wrapped.next(&mut frame, &ctx).expect("pull") {
        seen.push(frame.node_at(1).expect("node"));
    }
    assert_eq!(seen, [g.n[B], g.n[C]]);
    assert!(!wrapped.next(&mut frame, &ctx).expect("done stays done"));
    drop((wrapped, frame, untimed, decorated));
    assert_eq!(gov.in_use(), 0);
    drop((topo, view));
    owned.close().expect("close");
}

#[test]
fn shortest_path_through_a_plan_reaches_the_endpoint_at_its_depth() {
    let owned = open("s5-shortest");
    let view = owned.borrow();
    let db = view.handle();
    let g = graph(db);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);
    let (a, b, c, d) = (g.n[A], g.n[B], g.n[C], g.n[D]);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let shortest = |from: Vec<NodeId>, to, direction, max| {
        let plan = Plan::from_ids(&topo, from, 0).shortest_path(0, 1, 2, direction, KNOWS, max);
        let batch = run(plan, db, vec![2], bound(to), &ctx).expect("shortest");
        paths(&batch)
    };

    // One plan, three sources: d is two hops from a (ties go to the earlier neighbor, b), one
    // from b and c.
    let found = shortest(vec![a, b, c], d, OUT, 4);
    assert_eq!(
        found,
        [
            (vec![a, b, d], vec![g.e[0], g.e[2]]),
            (vec![b, d], vec![g.e[2]]),
            (vec![c, d], vec![g.e[3]]),
        ]
    );
    for (nodes, edges) in &found {
        assert_eq!(nodes.last(), Some(&d), "the endpoint is the bound target");
        assert_eq!(nodes.len(), edges.len() + 1, "depth is the edge count");
    }

    // The depth bound: at most one hop drops a's row, and keeps b's and c's.
    let short = shortest(vec![a, b, c], d, OUT, 1);
    assert_eq!(
        short,
        [(vec![b, d], vec![g.e[2]]), (vec![c, d], vec![g.e[3]])]
    );

    // Walked against the edges, d reaches a in two; a source equal to the target is zero hops.
    assert_eq!(
        shortest(vec![d], a, Direction::Incoming, 2),
        [(vec![d, b, a], vec![g.e[2], g.e[0]])]
    );
    assert_eq!(shortest(vec![d], d, OUT, 4), [(vec![d], vec![])]);
    assert_eq!(gov.in_use(), 0);
    drop((topo, view));
    owned.close().expect("close");
}

#[test]
fn shortest_path_through_a_plan_closes_cycles_and_finds_no_path() {
    let owned = open("s5-cycle");
    let view = owned.borrow();
    let db = view.handle();
    let g = graph(db);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);
    let (a, x, y, z) = (g.n[A], g.n[X], g.n[Y], g.n[Z]);
    let shortest = |from, to, direction, rel_type| {
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let plan =
            Plan::from_ids(&topo, vec![from], 0).shortest_path(0, 1, 2, direction, rel_type, 4);
        let batch = run(plan, db, vec![2], bound(to), &ctx).expect("shortest");
        (
            paths(&batch),
            profile.rows_for(OpId(1)),
            profile.work_for(OpId(1)),
        )
    };

    // Around the cycle: x→y→z forward, and the closing z→x read backwards is one hop.
    let (forward, _, _) = shortest(x, z, OUT, KNOWS);
    assert_eq!(forward, [(vec![x, y, z], vec![g.e[4], g.e[5]])]);
    let (back, _, _) = shortest(x, z, Direction::Incoming, KNOWS);
    assert_eq!(back, [(vec![x, z], vec![g.e[6]])]);
    let (either, _, _) = shortest(x, y, Direction::Both, KNOWS);
    assert_eq!(either, [(vec![x, y], vec![g.e[4]])]);

    // The cycle never revisits: x to itself is the zero-hop path, not the loop.
    let (home, rows, work) = shortest(x, x, OUT, KNOWS);
    assert_eq!((home, rows, work), (vec![(vec![x], vec![])], 1, 0));

    // No path: the isolated node, and a→x only as `LIKES`, which `KNOWS` does not walk.
    let (none, rows, work) = shortest(x, g.n[I], OUT, KNOWS);
    assert_eq!((none.len(), rows), (0, 0));
    assert_eq!(work, 3, "the whole cycle is searched");
    let (none, rows, work) = shortest(x, a, Direction::Incoming, KNOWS);
    assert_eq!((none.len(), rows, work), (0, 0, 3));
    let (likes, rows, _) = shortest(x, a, Direction::Incoming, None);
    assert_eq!((likes, rows), (vec![(vec![x, a], vec![g.e[7]])], 1));
    assert_eq!(gov.in_use(), 0);
    drop((topo, view));
    owned.close().expect("close");
}

#[test]
fn shortest_path_frontier_is_charged_to_query_and_released() {
    let owned = open("s5-frontier");
    let view = owned.borrow();
    let db = view.handle();
    let g = graph(db);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let (a, d) = (g.n[A], g.n[D]);
    let plan = || Plan::from_ids(&topo, vec![a, a], 0).shortest_path(0, 1, 2, OUT, KNOWS, 4);

    // Found: each row arrives with the search state already released; only the output holds.
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
    let mat = plan().materialize(db.database_id(), vec![2], bound(d));
    let mut chunks = 0;
    mat.drive_chunked(&ctx, NonZeroUsize::MIN, |batch| {
        chunks += 1;
        assert_eq!(
            gov.in_use_by(MemoryOwner::Query),
            0,
            "frontier released before the row"
        );
        assert!(gov.in_use_by(MemoryOwner::OutputChannel) > 0);
        assert_eq!(paths(&batch), [(vec![a, g.n[B], d], vec![g.e[0], g.e[2]])]);
    })
    .expect("found");
    assert_eq!((chunks, gov.in_use()), (2, 0));

    // Refused: under a ceiling below the first frontier the search fails as `Query` and holds
    // nothing. A zero-hop row needs no search, so the same ceiling admits it.
    let small = MemoryGovernor::new(512);
    let ctx = ExecCtx::new(&NoProfile, &small, Caps::default());
    let Err(TraverseError::Resource(limit)) = run(plan(), db, vec![2], bound(d), &ctx) else {
        panic!("expected a refusal");
    };
    assert_eq!(limit.owner, MemoryOwner::Query);
    assert!(limit.requested > limit.cap, "{limit:?}");
    assert_eq!(small.in_use(), 0, "nothing held after the refusal");
    let plan = Plan::from_ids(&topo, vec![d], 0).shortest_path(0, 1, 2, OUT, KNOWS, 4);
    let zero = run(plan, db, vec![2], bound(d), &ctx).expect("zero hops");
    assert_eq!(paths(&zero), [(vec![d], vec![])]);
    assert_eq!(small.in_use_by(MemoryOwner::Query), 0);
    drop(zero);
    assert_eq!(small.in_use(), 0);
    drop((topo, view));
    owned.close().expect("close");
}

#[test]
fn resource_limits_hold_through_a_plan() {
    let owned = open("s5-limits");
    let view = owned.borrow();
    let db = view.handle();
    let g = graph(db);
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);
    let seeds = vec![g.n[A], g.n[B], g.n[C], g.n[D]];
    let both = || Plan::from_ids(&topo, seeds.clone(), 0).expand(0, 1, 2, Direction::Both, None);
    let caps = Caps {
        max_rows: 4,
        ..Caps::default()
    };

    // Nine rows against a cap of four: the fifth is refused, and the output charge released.
    let profile = CollectProfile::new(3);
    let ctx = ExecCtx::new(&profile, &gov, caps);
    let over = run(both(), db, vec![1], Frame::new(3, 4), &ctx);
    assert!(matches!(over, Err(TraverseError::Cap("max_rows"))));
    assert_eq!(
        profile.rows_for(OpId(2)),
        4,
        "four rows materialized before the refusal"
    );
    assert_eq!(gov.in_use(), 0);

    // The cap is per statement, not per chunk: the second chunk hits it.
    let ctx = ExecCtx::new(&profile, &gov, caps);
    let mat = both().materialize(db.database_id(), vec![1], Frame::new(3, 4));
    let mut delivered = Vec::new();
    let chunked = mat.drive_chunked(&ctx, NonZeroUsize::new(3).expect("3"), |b| {
        delivered.push(b.rows().len());
    });
    assert!(matches!(chunked, Err(TraverseError::Cap("max_rows"))));
    assert_eq!((delivered, gov.in_use()), (vec![3], 0));

    // `limit` stops the drive under the cap: the seed is pulled only as far as b.
    let profile = CollectProfile::new(4);
    let ctx = ExecCtx::new(&profile, &gov, caps);
    let kept = run(both().limit(4), db, vec![1], Frame::new(3, 4), &ctx).expect("limited");
    assert_eq!(ids(&kept, 0), [g.n[B], g.n[C], g.n[X], g.n[D]]);
    let rows: Vec<u64> = (0..4).map(|i| profile.rows_for(OpId(i))).collect();
    assert_eq!(rows, [2, 4, 4, 4]);

    // The output charge is governed too: a ceiling below one row refuses as `OutputChannel`.
    let tiny = MemoryGovernor::new(16);
    let ctx = ExecCtx::new(&profile, &tiny, Caps::default());
    let refusal = run(both(), db, vec![1], Frame::new(3, 4), &ctx);
    let output = MemoryOwner::OutputChannel;
    assert!(
        matches!(refusal, Err(TraverseError::Resource(ResourceLimit { owner, .. })) if owner == output)
    );
    assert_eq!(tiny.in_use(), 0);
    drop(kept);
    assert_eq!(gov.in_use(), 0);
    drop((topo, view));
    owned.close().expect("close");
}

#[test]
fn fluent_plan_streams_in_chunks_equal_to_one_batch() {
    let owned = open("s5-stream");
    let view = owned.borrow();
    let db = view.handle();
    let g = graph(db);
    let store = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let selector = TopologyImpl::store(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());

    // Sixteen rows: every edge from both of its ends.
    let batch = run(
        Plan::from_ids(&store, g.n.clone(), 0).expand(0, 1, 2, Direction::Both, None),
        db,
        vec![0, 1, 2],
        Frame::new(3, 4),
        &ctx,
    )
    .expect("one batch");
    assert_eq!(batch.rows().len(), 16);
    let text = |rows: &[Vec<ResultCell>]| rows.iter().map(|r| format!("{r:?}")).collect::<Vec<_>>();
    let whole = text(batch.rows());

    for size in [1, 3, 4, 16, 17] {
        let rows = NonZeroUsize::new(size).expect("non-zero");
        let plan: Plan<'_, NoProfile, TopologyImpl<SnapshotRead>> =
            Plan::from_ids(&selector, g.n.clone(), 0).expand(0, 1, 2, Direction::Both, None);
        let mat = plan.materialize(db.database_id(), vec![0, 1, 2], Frame::new(3, 4));
        let mut chunks: Vec<RowBatch> = Vec::new();
        mat.drive_chunked(&ctx, rows, |b| chunks.push(b))
            .expect("chunked");
        let sizes: Vec<usize> = chunks.iter().map(|b| b.rows().len()).collect();
        assert!(
            sizes.iter().all(|&n| 0 < n && n <= size),
            "{size}: {sizes:?}"
        );
        assert_eq!(
            chunks.len(),
            16usize.div_ceil(size),
            "{size}: no empty chunk"
        );
        let joined: Vec<String> = chunks.iter().flat_map(|b| text(b.rows())).collect();
        assert_eq!(joined, whole, "{size}");
        let charged: usize = chunks.iter().map(RowBatch::reserved_bytes).sum();
        assert_eq!(charged, batch.reserved_bytes(), "{size}");
        drop(chunks);
        assert_eq!(gov.in_use(), batch.reserved_bytes());
    }

    // No seed, no chunk.
    let empty = Plan::from_ids(&selector, Vec::new(), 0).limit(10);
    let mut calls = 0;
    empty
        .materialize(db.database_id(), vec![0], Frame::new(1, 0))
        .drive_chunked(&ctx, NonZeroUsize::MIN, |_| calls += 1)
        .expect("empty");
    assert_eq!(calls, 0);
    drop(batch);
    assert_eq!(gov.in_use(), 0);
    drop((store, selector, view));
    owned.close().expect("close");
}
