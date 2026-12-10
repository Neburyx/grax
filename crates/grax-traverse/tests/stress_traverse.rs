//! Stress tests for the traversal operators (tier-3 unit `stress_traverse`; V8 division D-ST).
//! Every test is `#[ignore]`; run them with
//! `cargo nextest run -p grax-traverse --test stress_traverse --run-ignored only`.
//!
//! The six ordinary tests cover one tier-3 family each: throughput, timing, row cap, peak depth,
//! dedup governor and frontier governor. Each owns one temporary database through its cleanup
//! authority, builds its graph before any measurement starts, and releases every operator, frame,
//! topology, snapshot and reservation before `owned.close()`.
//!
//! No test asserts a wall-clock time: the tests share the machine, and the repository's nextest
//! profile ends a test at 180 s. Times and rates are printed with `eprintln!` and recorded with the
//! pass, never compared.

use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use grax_core::{
    Direction, EdgeId, MemoryGovernor, MemoryOwner, NodeId, PropMap, RelTypeId, ResultCell,
    RowBatch,
};
use grax_storage::{Database, QueryReadProduct};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_topology::{StoreProductTopology, Topology};
use grax_traverse::{
    AllNodesScan, Caps, CollectProfile, Distinct, EvalCell, ExecCtx, Expand, Frame,
    MaterializeResults, NoProfile, NodesByIds, OpId, Operator, ProfileSink, ShortestPath, Timed,
    TraverseError, VarLengthExpand, VarTarget,
};

const OUT: Direction = Direction::Outgoing;
const REL: RelTypeId = RelTypeId(0);

/// Creations per write transaction, far under `WriteLimits::default().max_write_mutations`.
const CHUNK: usize = 50_000;

/// A path as `(nodes, edges)`.
type Path = (Vec<NodeId>, Vec<EdgeId>);

/// What one open storage cursor charges to `MemoryOwner::Query` when opened under a governor.
const CURSOR_BYTES: usize = 4096;

fn open(tag: &str) -> OwnedTemporaryDatabase<Database> {
    let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database")
}

/// `n` unlabelled nodes, then one `REL` edge per `(from, to)` pair of node indices, created in
/// bulk through `WriteTxn::ingest`, one transaction per `CHUNK` creations.
fn build(db: &Database, n: usize, edges: &[(usize, usize)]) -> Vec<NodeId> {
    let mut nodes = Vec::with_capacity(n);
    while nodes.len() < n {
        let count = CHUNK.min(n - nodes.len());
        let w = db.begin_write().expect("begin write");
        w.ingest(|batch| {
            for _ in 0..count {
                nodes.push(batch.create_node(Vec::new(), PropMap::new())?);
            }
            Ok(())
        })
        .expect("ingest nodes");
        w.commit().expect("commit nodes");
    }
    for chunk in edges.chunks(CHUNK) {
        let w = db.begin_write().expect("begin write");
        w.ingest(|batch| {
            for &(from, to) in chunk {
                batch.create_edge(nodes[from], nodes[to], REL, PropMap::new())?;
            }
            Ok(())
        })
        .expect("ingest edges");
        w.commit().expect("commit edges");
    }
    nodes
}

/// Node `i` → nodes `i + 1 ..= i + k` (mod `n`): out-degree `k`, no self-loop and no repeated
/// edge while `k < n`, so every node starts exactly `k²` two-hop walks.
fn fan_out(db: &Database, n: usize, k: usize) -> Vec<NodeId> {
    let edges: Vec<_> = (0..n)
        .flat_map(|i| (1..=k).map(move |j| (i, (i + j) % n)))
        .collect();
    build(db, n, &edges)
}

/// Pulls `op` to its end, counting rows.
fn count_rows<P: ProfileSink>(
    op: &mut dyn Operator<P>,
    frame: &mut Frame,
    ctx: &ExecCtx<'_, P>,
) -> Result<u64, TraverseError> {
    let mut rows = 0;
    while op.next(frame, ctx)? {
        rows += 1;
    }
    Ok(rows)
}

fn report(label: &str, rows: u64, elapsed: Duration) {
    let rate = rows as f64 / elapsed.as_secs_f64().max(f64::MIN_POSITIVE);
    eprintln!("{label}: {rows} rows in {elapsed:.2?} ({rate:.0} rows/s)");
}

/// `AllNodesScan → Expand → Expand` along `REL` (slot 0 the start; 1 and 3 the hops' ends; 2 and
/// 4 their edges), at `OpId`s 0, 1 and 2, each operator under `Timed` when `timed`.
fn two_hop<'t, P, R, T>(read: &'t R, topo: &'t T, timed: bool) -> Box<dyn Operator<P> + 't>
where
    P: ProfileSink + 't,
    R: QueryReadProduct,
    T: Topology + ?Sized,
{
    let wrap = |id: u16, op: Box<dyn Operator<P> + 't>| -> Box<dyn Operator<P> + 't> {
        if timed {
            Box::new(Timed::new(OpId(id), op))
        } else {
            op
        }
    };
    let scan = wrap(0, Box::new(AllNodesScan::new(OpId(0), read, 0)));
    let mid = Expand::new(OpId(1), scan, topo, 0, 1, 2, OUT, Some(REL));
    let end = Expand::new(
        OpId(2),
        wrap(1, Box::new(mid)),
        topo,
        1,
        3,
        4,
        OUT,
        Some(REL),
    );
    wrap(2, Box::new(end))
}

#[test]
#[ignore]
fn stress_expand_two_hop_throughput() {
    const N: usize = 20_000;
    const K: usize = 8;
    let owned = open("stress-throughput");
    let view = owned.borrow();
    let db = view.handle();
    let n = fan_out(db, N, K);
    let read = db.snapshot_read().expect("snapshot");
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());

    let mut op = two_hop(&read, &topo, false);
    let mut frame = Frame::new(5, 2);
    let start = Instant::now();
    let rows = count_rows(op.as_mut(), &mut frame, &ctx).expect("drive");
    report("two-hop expand", rows, start.elapsed());
    assert_eq!(rows, (N * K * K) as u64);
    assert_eq!(gov.in_use(), 0, "the scan's cursor is released at the end");

    // Each node again as the only seed: `k²` walks from every start, none lost to the scan.
    let start = Instant::now();
    let mut seeded = 0;
    for id in [n[0], n[N / 2], n[N - 1]] {
        let seed = Box::new(NodesByIds::new(OpId(0), vec![id], 0));
        let mid = Box::new(Expand::new(OpId(1), seed, &topo, 0, 1, 2, OUT, Some(REL)));
        let mut end = Expand::new(OpId(2), mid, &topo, 1, 3, 4, OUT, Some(REL));
        let rows = count_rows(&mut end, &mut Frame::new(5, 2), &ctx).expect("seeded");
        assert_eq!(rows, (K * K) as u64, "{id:?}");
        seeded += rows;
    }
    report("seeded two-hop expand", seeded, start.elapsed());
    drop((op, frame));
    drop((topo, read, view));
    owned.close().expect("close");
}

#[test]
#[ignore]
fn stress_timed_profile_per_operator() {
    const N: usize = 20_000;
    const K: usize = 8;
    let owned = open("stress-timing");
    let view = owned.borrow();
    let db = view.handle();
    fan_out(db, N, K);
    let read = db.snapshot_read().expect("snapshot");
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 20);

    let mut runs = Vec::new();
    for timed in [false, true] {
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut op = two_hop(&read, &topo, timed);
        let start = Instant::now();
        let rows = count_rows(op.as_mut(), &mut Frame::new(5, 2), &ctx).expect("drive");
        report(
            if timed { "timed" } else { "untimed" },
            rows,
            start.elapsed(),
        );
        drop(op);
        runs.push((rows, profile));
    }
    let (rows, plain) = &runs[0];
    let (timed_rows, timed) = &runs[1];
    assert_eq!(timed_rows, rows, "timing changes no row");
    assert_eq!(*rows, (N * K * K) as u64);
    let expected = [N, N * K, N * K * K];
    let mut times = Vec::new();
    for (id, expected) in (0..3).map(OpId).zip(expected) {
        assert_eq!(plain.rows_for(id), expected as u64, "{id:?}");
        assert_eq!(timed.rows_for(id), expected as u64, "{id:?}: rows once");
        assert_eq!(timed.work_for(id), plain.work_for(id), "{id:?}: work once");
        assert_eq!(
            plain.time_coarse_for(id),
            Duration::ZERO,
            "{id:?}: no clock"
        );
        let time = timed.time_coarse_for(id);
        assert!(time > Duration::ZERO, "{id:?}: timed");
        eprintln!("{id:?}: {} rows, {time:.2?} inclusive", timed.rows_for(id));
        times.push(time);
    }
    // Each `Timed` span encloses its input's, so inclusive time never shrinks outward.
    assert!(times[0] <= times[1] && times[1] <= times[2], "{times:?}");
    assert_eq!(gov.in_use(), 0);
    drop((runs, topo, read, view));
    owned.close().expect("close");
}

#[test]
#[ignore]
fn stress_materialize_row_cap_at_scale() {
    const N: usize = 20_000;
    const K: usize = 4;
    const ROWS: usize = N * K;
    let owned = open("stress-row-cap");
    let view = owned.borrow();
    let db = view.handle();
    fan_out(db, N, K);
    let read = db.snapshot_read().expect("snapshot");
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let gov = MemoryGovernor::new(1 << 30);
    let output = || gov.in_use_by(MemoryOwner::OutputChannel);
    // Every edge with its target node: `N·K` rows.
    let materialize = || {
        let scan = Box::new(AllNodesScan::new(OpId(0), &read, 0));
        let expand = Box::new(Expand::new(OpId(1), scan, &topo, 0, 1, 2, OUT, Some(REL)));
        let frame = Frame::new(3, 1);
        MaterializeResults::from_product(
            OpId(2),
            expand,
            &read,
            db.database_id(),
            vec![2, 1],
            frame,
        )
    };
    let caps = |max_rows: usize| Caps {
        max_rows: max_rows as u64,
        ..Caps::default()
    };

    // Exactly at the cap: every row.
    let ctx = ExecCtx::new(&NoProfile, &gov, caps(ROWS));
    let start = Instant::now();
    let batch = materialize().into_batch(&ctx).expect("at the cap");
    report("materialize at the cap", ROWS as u64, start.elapsed());
    assert_eq!(batch.rows().len(), ROWS);
    assert_eq!(output(), batch.reserved_bytes());
    let text = |rows: &[Vec<ResultCell>]| rows.iter().map(|r| format!("{r:?}")).collect::<Vec<_>>();
    let whole = text(batch.rows());
    let bytes = batch.reserved_bytes();
    drop(batch);
    assert_eq!(output(), 0, "released with the batch");

    // One row under the cap: refused at the last row, nothing kept.
    let ctx = ExecCtx::new(&NoProfile, &gov, caps(ROWS - 1));
    let refused = materialize().into_batch(&ctx);
    let refused = refused.err();
    assert!(
        matches!(refused, Some(TraverseError::Cap("max_rows"))),
        "{refused:?}"
    );
    assert_eq!((output(), gov.in_use()), (0, 0), "released on the refusal");

    // Chunked at a size that does not divide the rows: the same rows, the same total charge.
    let ctx = ExecCtx::new(&NoProfile, &gov, caps(ROWS));
    let size = NonZeroUsize::new(4096).expect("non-zero");
    let mut chunks: Vec<RowBatch> = Vec::new();
    let start = Instant::now();
    materialize()
        .drive_chunked(&ctx, size, |chunk| chunks.push(chunk))
        .expect("chunked");
    report("materialize in chunks", ROWS as u64, start.elapsed());
    assert_eq!(chunks.len(), ROWS.div_ceil(size.get()));
    assert!(chunks.iter().all(|c| c.rows().len() <= size.get()));
    let joined: Vec<String> = chunks.iter().flat_map(|c| text(c.rows())).collect();
    assert!(joined == whole, "chunked rows equal the one-shot rows");
    let charged: usize = chunks.iter().map(RowBatch::reserved_bytes).sum();
    assert_eq!(charged, bytes);
    drop(chunks);
    assert_eq!((output(), gov.in_use()), (0, 0));
    drop((topo, read, view));
    owned.close().expect("close");
}

/// `VarLengthExpand *1..max` along `REL` from `root`, sampling `in_use_by(Query)` at every row:
/// `(rows, the first row's sample, the largest sample)`.
fn sampled_walk<T: Topology + ?Sized>(
    topo: &T,
    gov: &MemoryGovernor,
    root: NodeId,
    max: usize,
) -> Result<(u64, usize, usize), TraverseError> {
    let ctx = ExecCtx::new(&NoProfile, gov, Caps::default());
    let seed: Box<dyn Operator<NoProfile>> = Box::new(NodesByIds::new(OpId(0), vec![root], 0));
    let (from, to, path, min) = (0, 1, 2, 1);
    let mut op = VarLengthExpand::new(
        OpId(1),
        seed,
        topo,
        from,
        to,
        path,
        OUT,
        Some(REL),
        min,
        max,
        VarTarget::Any,
    );
    let mut frame = Frame::new(3, max);
    let (mut rows, mut first, mut peak) = (0, None, 0);
    while op.next(&mut frame, &ctx)? {
        let held = gov.in_use_by(MemoryOwner::Query);
        first.get_or_insert(held);
        peak = peak.max(held);
        rows += 1;
    }
    Ok((rows, first.unwrap_or_default(), peak))
}

#[test]
#[ignore]
fn stress_varlen_peak_depth() {
    const MAX: usize = 64;
    const N: usize = 200_000;
    const K: usize = 4;
    let owned = open("stress-peak-depth");
    let view = owned.borrow();
    let db = view.handle();
    // A 64-edge chain, and a `K`-ary tree of `N` nodes (node `c`'s parent is `(c - 1) / K`).
    let chain = build(
        db,
        MAX + 1,
        &(0..MAX).map(|i| (i, i + 1)).collect::<Vec<_>>(),
    );
    let tree = build(db, N, &(1..N).map(|c| ((c - 1) / K, c)).collect::<Vec<_>>());
    let depth = |mut c: usize| {
        let mut d = 0;
        while c > 0 {
            (c, d) = ((c - 1) / K, d + 1);
        }
        d
    };
    let gov = MemoryGovernor::new(1 << 24);
    let topo =
        StoreProductTopology::with_governor(db.snapshot_read().expect("snapshot"), gov.clone());

    // The chain: one open cursor per expanded path node, so 64 at the 64-edge path, against one at
    // the first row. The leaf at `max` opens none.
    let (rows, first, peak) = sampled_walk(&topo, &gov, chain[0], MAX).expect("chain");
    assert_eq!(rows, MAX as u64);
    assert_eq!(
        peak - first,
        (MAX - 1) * CURSOR_BYTES,
        "peak depth 64 on the chain"
    );
    assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);

    // The tree: every node but the root is one path; the deepest leaf sets the peak.
    let start = Instant::now();
    let (rows, first, peak) = sampled_walk(&topo, &gov, tree[0], MAX).expect("tree");
    report("var-length over the tree", rows, start.elapsed());
    assert_eq!(rows, (N - 1) as u64);
    assert_eq!(peak - first, (depth(N - 1) - 1) * CURSOR_BYTES);
    assert!(peak - first <= (MAX - 1) * CURSOR_BYTES);
    assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);

    // One hop past the cap is refused before any cursor opens.
    let refused = sampled_walk(&topo, &gov, chain[0], MAX + 1);
    assert!(
        matches!(refused, Err(TraverseError::Cap("max_path_len"))),
        "{refused:?}"
    );
    assert_eq!(gov.in_use_by(MemoryOwner::Query), 0, "back to the baseline");
    drop((topo, view));
    owned.close().expect("close");
}

#[test]
#[ignore]
fn stress_distinct_dedup_governor() {
    const N: usize = 50_000;
    const D: usize = 8;
    let owned = open("stress-dedup");
    let view = owned.borrow();
    let db = view.handle();
    fan_out(db, N, D);
    let read = db.snapshot_read().expect("snapshot");
    let topo = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    // Each start node once per out-edge: `N·D` rows, `N` distinct starts.
    let distinct = || {
        let scan = Box::new(AllNodesScan::new(OpId(0), &read, 0));
        let expand = Box::new(Expand::new(OpId(1), scan, &topo, 0, 1, 2, OUT, Some(REL)));
        Distinct::new(OpId(2), expand, vec![0])
    };

    let gov = MemoryGovernor::new(1 << 28);
    let profile = CollectProfile::new(3);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let mut op = distinct();
    let mut frame = Frame::new(3, 1);
    let start = Instant::now();
    assert!(op.next(&mut frame, &ctx).expect("first row"));
    let held = gov.in_use_by(MemoryOwner::Query);
    let rows = 1 + count_rows(&mut op, &mut frame, &ctx).expect("ample");
    report("distinct", rows, start.elapsed());
    assert_eq!(rows, N as u64);
    assert_eq!(
        profile.rows_for(OpId(1)),
        (N * D) as u64,
        "every duplicate was read"
    );
    assert!(held > CURSOR_BYTES, "the seen set is charged to `Query`");
    assert_eq!(gov.in_use_by(MemoryOwner::Query), 0, "released at the end");
    drop(op);

    // Room for a few thousand keys at most: refused while the seen set grows, then released.
    let tight = MemoryGovernor::new(1 << 16);
    let ctx = ExecCtx::new(&profile, &tight, Caps::default());
    let mut op = distinct();
    let error = count_rows(&mut op, &mut Frame::new(3, 1), &ctx);
    match error {
        Err(TraverseError::Resource(limit)) => {
            assert_eq!(limit.owner, MemoryOwner::Query);
            assert_eq!(limit.cap, 1 << 16);
        }
        other => panic!("expected a `Query` refusal, got {other:?}"),
    }
    assert_eq!(
        tight.in_use_by(MemoryOwner::Query),
        0,
        "released on the refusal"
    );
    assert!(!op.next(&mut frame, &ctx).expect("fused"));
    drop((op, frame));
    drop((topo, read, view));
    owned.close().expect("close");
}

/// The shortest `REL` path from `from` to `to` over `topo` (whose governor is `gov`), with the
/// `Query` charge held at the row: `Ok(None)` when there is no path within `max`.
fn shortest<T: Topology + ?Sized>(
    topo: &T,
    gov: &MemoryGovernor,
    from: NodeId,
    to: NodeId,
    max: usize,
) -> Result<Option<(Path, usize)>, TraverseError> {
    let ctx = ExecCtx::new(&NoProfile, gov, Caps::default());
    // Bind `to` into slot 1 first, as an earlier operator would.
    let mut frame = Frame::new(3, max);
    let mut bind = NodesByIds::new(OpId(0), vec![to], 1);
    assert!(Operator::next(&mut bind, &mut frame, &ctx).expect("bind"));
    let seed: Box<dyn Operator<NoProfile>> = Box::new(NodesByIds::new(OpId(0), vec![from], 0));
    let mut op = ShortestPath::new(OpId(1), seed, topo, 0, 1, 2, OUT, Some(REL), max);
    if !op.next(&mut frame, &ctx)? {
        return Ok(None);
    }
    let held = gov.in_use_by(MemoryOwner::Query);
    let EvalCell::PathRef { nodes, edges } = frame.get(2).clone() else {
        panic!("expected a path, got {:?}", frame.get(2));
    };
    assert!(!op.next(&mut frame, &ctx)?, "one row per input row");
    Ok(Some(((nodes, edges), held)))
}

#[test]
#[ignore]
fn stress_shortest_path_frontier_governor() {
    const WIDTH: usize = 10_000;
    const LAYERS: usize = 6;
    const K: usize = 4;
    let owned = open("stress-frontier");
    let view = owned.borrow();
    let db = view.handle();
    // A root (node 0) into every node of layer 0; node `i` of each layer into nodes
    // `i ..= i + K - 1` (mod `WIDTH`) of the next; every node of the last layer into the sink. The
    // search reaches the sink only after crossing every layer, at depth `LAYERS + 1`.
    let at = |layer: usize, i: usize| 1 + layer * WIDTH + i % WIDTH;
    let sink = at(LAYERS, 0);
    let mut edges: Vec<_> = (0..WIDTH).map(|i| (0, at(0, i))).collect();
    for layer in 0..LAYERS - 1 {
        edges.extend(
            (0..WIDTH).flat_map(|i| (0..K).map(move |j| (at(layer, i), at(layer + 1, i + j)))),
        );
    }
    edges.extend((0..WIDTH).map(|i| (at(LAYERS - 1, i), sink)));
    let n = build(db, sink + 1, &edges);
    let (root, sink) = (n[0], n[sink]);
    let governed = |gov: &MemoryGovernor| {
        StoreProductTopology::with_governor(db.snapshot_read().expect("snapshot"), gov.clone())
    };

    // Ample: found at its depth; the frontier, the visited set and the cursor are all released
    // before the row is returned.
    let gov = MemoryGovernor::new(1 << 28);
    let topo = governed(&gov);
    let start = Instant::now();
    let found = shortest(&topo, &gov, root, sink, 64).expect("ample");
    report("shortest path", 1, start.elapsed());
    let ((nodes, edges), held) = found.expect("a path");
    assert_eq!(edges.len(), LAYERS + 1);
    assert_eq!((nodes[0], nodes[LAYERS + 1]), (root, sink));
    assert_eq!(held, 0, "nothing charged at the row");
    let bounded = shortest(&topo, &gov, root, sink, LAYERS).expect("bounded");
    assert!(bounded.is_none(), "no path within {LAYERS} hops");
    assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
    drop(topo);

    // Room for the first frontier but not for its storage cursor: refused at the open.
    let gov = MemoryGovernor::new(CURSOR_BYTES);
    let topo = governed(&gov);
    let refused = shortest(&topo, &gov, root, sink, 64);
    assert!(
        matches!(refused, Err(TraverseError::Topology(_))),
        "{refused:?}"
    );
    assert_eq!(gov.in_use_by(MemoryOwner::Query), 0);
    drop(topo);

    // Room for a few thousand visited nodes: refused while the frontier grows, then released. The
    // same search over an ungoverned topology is refused at the same step, holding exactly one
    // cursor's charge less: the open cursor counts in the budget.
    let gov = MemoryGovernor::new(1 << 18);
    let plain = StoreProductTopology::new(db.snapshot_read().expect("snapshot"));
    let topo = governed(&gov);
    let mut held = Vec::new();
    for refused in [
        shortest(&plain, &gov, root, sink, 64),
        shortest(&topo, &gov, root, sink, 64),
    ] {
        match refused {
            Err(TraverseError::Resource(limit)) => {
                assert_eq!((limit.owner, limit.cap), (MemoryOwner::Query, 1 << 18));
                held.push(limit.in_use);
            }
            other => panic!("expected a `Query` refusal, got {other:?}"),
        }
    }
    assert_eq!(held[1] - held[0], CURSOR_BYTES, "the open cursor counts");
    assert_eq!(
        gov.in_use_by(MemoryOwner::Query),
        0,
        "released on the refusal"
    );
    drop((plain, topo, view));
    owned.close().expect("close");
}
