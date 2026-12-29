//! The read-pipeline surface as `grax-query` builds it.
//!
//! Each shape cites the consumer line it mirrors (`grax-query/src/` unless the path says
//! otherwise). A missing member, bound or signature is a compile error here. Behaviour is proven by
//! each operator's own tests; the assertions here only keep every shape reached from a test.

use std::num::NonZeroUsize;
use std::panic::{catch_unwind, AssertUnwindSafe};

use grax_core::{
    DatabaseId, EdgeId, LabelId, MemoryGovernor, MemoryOwner, NodeId, PropKeyId, PropMap,
    RelTypeId, RowBatch, Value,
};
use grax_storage::{Database, QueryReadProduct};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::{
    hydrate_reserved_rows_product, node_id_equal_to, preflight_rows_extra_bytes_product,
    AllNodesScan, Caps, CollectProfile, Distinct, Eager, EvalCell, ExecCtx, Filter, Frame,
    IdCondition, IndexSeek, LabelScan, Limit, MaterializeResults, NoProfile, NodeByIdSeek,
    NodesByIds, OpId, Operator, Predicate, ProfileSink, Project, ProjectFn, SeekCandidates,
    SeekOpenFn, Skip, Timed, TraverseError,
};

/// `execute.rs:2657`.
type BoxedOp<'t, P> = Box<dyn Operator<P> + 't>;

/// `execute.rs:2966-2967`: `AllNodesScan::new(id, self.view, slot.0)`, boxed.
fn all_nodes_scan<'t, P: ProfileSink + 't, R: QueryReadProduct>(
    view: &'t R,
    id: OpId,
    slot: usize,
) -> BoxedOp<'t, P> {
    let src: BoxedOp<'t, P> = Box::new(AllNodesScan::new(id, view, slot));
    src
}

/// `compile_index_seek`: `IndexSeek::new(id, slot, open)`, the open deferred to the first pull.
fn index_seek<'t, P: ProfileSink + 't>(id: OpId, ids: Vec<NodeId>, slot: usize) -> BoxedOp<'t, P> {
    let open: SeekOpenFn<'t, P> = Box::new(move |_ctx: &ExecCtx<'_, P>| {
        Ok(Box::new(ids.into_iter().map(Ok)) as SeekCandidates<'t>)
    });
    Box::new(IndexSeek::new(id, slot, open))
}

/// The lookup by id as the engine builds it, each condition borrowing its values.
fn node_by_id_seek<'t, P: ProfileSink + 't, R: QueryReadProduct>(
    view: &'t R,
    db: DatabaseId,
    id: OpId,
    value: &'t Value,
    items: &'t [Value],
    slot: usize,
) -> BoxedOp<'t, P> {
    let conditions = vec![
        IdCondition::Equals(value),
        IdCondition::In(value),
        IdCondition::AnyOf(Box::new(items.iter())),
    ];
    Box::new(NodeByIdSeek::new(id, view, db, conditions, slot))
}

/// `NodesByIds::new(id, ids, slot)` over given ids.
fn nodes_by_ids<'t, P: ProfileSink + 't>(
    id: OpId,
    ids: Vec<NodeId>,
    slot: usize,
) -> BoxedOp<'t, P> {
    Box::new(NodesByIds::new(id, ids, slot))
}

/// `execute.rs:2911` and `:3397`: the provably empty seed.
fn empty_nodes_by_ids<'t, P: ProfileSink + 't>(id: OpId) -> BoxedOp<'t, P> {
    Box::new(NodesByIds::new(id, Vec::new(), 0))
}

/// `execute.rs:2982`: `LabelScan::new(id, self.view, *label, slot.0)` from a `&LabelId`.
fn label_scan<'t, P: ProfileSink + 't, R: QueryReadProduct>(
    view: &'t R,
    id: OpId,
    label: &LabelId,
    slot: usize,
) -> BoxedOp<'t, P> {
    Box::new(LabelScan::new(id, view, *label, slot))
}

/// `execute.rs:3393-3401`: the seek fallback, `LabelScan::new(id, self.view, key.label, slot)`.
struct IndexKey {
    label: LabelId,
}

fn label_fallback<'t, P: ProfileSink + 't, R: QueryReadProduct>(
    view: &'t R,
    id: OpId,
    key: IndexKey,
    slot: usize,
) -> BoxedOp<'t, P> {
    Box::new(LabelScan::new(id, view, key.label, slot))
}

/// `execute.rs:2789` and `:3579`: `Filter::new(id, child, pred)`.
fn filter<'t, P: ProfileSink + 't>(
    id: OpId,
    child: BoxedOp<'t, P>,
    pred: Predicate<'t>,
) -> BoxedOp<'t, P> {
    Box::new(Filter::new(id, child, pred))
}

/// `execute.rs:2824` and `:2831`: `Skip::new(id, child, n)` and `Limit::new(id, child, n)`.
fn skip_then_limit<'t, P: ProfileSink + 't>(
    child: BoxedOp<'t, P>,
    skip: u64,
    limit: u64,
) -> BoxedOp<'t, P> {
    let skipped: BoxedOp<'t, P> = Box::new(Skip::new(OpId(0), child, skip));
    Box::new(Limit::new(OpId(1), skipped, limit))
}

/// `execute.rs:2907`: the provably empty generator, `Limit::new(id, child, 0)`.
fn empty_limit<'t, P: ProfileSink + 't>(id: OpId, child: BoxedOp<'t, P>) -> BoxedOp<'t, P> {
    Box::new(Limit::new(id, child, 0))
}

/// `execute.rs:3703`: `Project::new(id, child, proj_items)`, and `:3195`'s single
/// `vec![(edge_slot.0, item)]`.
fn project<'t, P: ProfileSink + 't>(
    id: OpId,
    child: BoxedOp<'t, P>,
    proj_items: Vec<(usize, ProjectFn<'t>)>,
    slot: usize,
    item: ProjectFn<'t>,
) -> BoxedOp<'t, P> {
    let inner: BoxedOp<'t, P> = Box::new(Project::new(id, child, proj_items));
    Box::new(Project::new(id, inner, vec![(slot, item)]))
}

fn drain<P: ProfileSink>(mut op: BoxedOp<'_, P>, profile: &P) -> Vec<NodeId> {
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = ExecCtx::new(profile, &gov, Caps::default());
    let mut frame = Frame::new(2, 0);
    let mut seen = Vec::new();
    while op.next(&mut frame, &ctx).expect("pull") {
        seen.push(frame.node_at(0).expect("a node row"));
    }
    seen
}

#[test]
fn read_scan_shapes_compile_and_run() {
    let target = TemporaryDatabaseTarget::reserve("read-mirror").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let a = db.create_node(Vec::new(), PropMap::new()).expect("create");
    let b = db.create_node(Vec::new(), PropMap::new()).expect("create");
    let view = db.snapshot_read().expect("snapshot");

    assert_eq!(
        drain(
            all_nodes_scan::<NoProfile, _>(&view, OpId(0), 0),
            &NoProfile
        ),
        [a, b]
    );
    let profile = CollectProfile::new(1);
    assert_eq!(drain(all_nodes_scan(&view, OpId(0), 0), &profile), [a, b]);

    assert_eq!(
        drain(nodes_by_ids(OpId(0), vec![b, a], 0), &NoProfile),
        [b, a]
    );
    assert!(drain(empty_nodes_by_ids(OpId(0)), &profile).is_empty());
    assert_eq!(
        drain(index_seek(OpId(0), vec![b, a], 0), &NoProfile),
        [b, a]
    );

    let value = Value::Int(a.get() as i64);
    let named: Option<NodeId> = node_id_equal_to(&value);
    assert_eq!(named, Some(a));
    let items = std::slice::from_ref(&value);
    let seek = node_by_id_seek(&view, db.database_id(), OpId(0), &value, items, 0);
    assert!(
        drain(seek, &NoProfile).is_empty(),
        "`IN` of a value that is no list allows no node"
    );

    // `phase5_sink.rs:673`: `NodesByIds::new(OpId(0), vec![n], 0)`, used unboxed.
    let src = NodesByIds::new(OpId(0), vec![a], 0);
    assert_eq!(drain(Box::new(src), &NoProfile), [a]);
}

#[test]
fn pipe_and_label_shapes_compile_and_run() {
    let target = TemporaryDatabaseTarget::reserve("pipe-mirror").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let label = LabelId(3);
    let a = db.create_node(vec![label], PropMap::new()).expect("create");
    db.create_node(Vec::new(), PropMap::new()).expect("create");
    let c = db.create_node(vec![label], PropMap::new()).expect("create");
    let view = db.snapshot_read().expect("snapshot");

    assert_eq!(
        drain(
            label_scan::<NoProfile, _>(&view, OpId(0), &label, 0),
            &NoProfile
        ),
        [a, c]
    );
    let profile = CollectProfile::new(2);
    assert_eq!(
        drain(
            label_fallback(&view, OpId(0), IndexKey { label }, 0),
            &profile
        ),
        [a, c]
    );

    let keep_c: Predicate<'_> = Box::new(|frame| Ok(frame.node_at(0)? == c));
    let src = label_scan::<NoProfile, _>(&view, OpId(0), &label, 0);
    assert_eq!(drain(filter(OpId(1), src, keep_c), &NoProfile), [c]);

    let src = nodes_by_ids::<NoProfile>(OpId(0), vec![a, c, a, c], 0);
    assert_eq!(drain(skip_then_limit(src, 1, 2), &NoProfile), [c, a]);
    let src = nodes_by_ids::<NoProfile>(OpId(0), vec![a], 0);
    assert!(drain(empty_limit(OpId(1), src), &NoProfile).is_empty());

    let first: ProjectFn<'_> = Box::new(|_f| Ok(EvalCell::Value(Value::Int(1))));
    let second: ProjectFn<'_> = Box::new(|f| Ok(f.get(0).clone()));
    let src = nodes_by_ids::<NoProfile>(OpId(0), vec![c], 0);
    assert_eq!(
        drain(
            project(OpId(1), src, vec![(1, first)], 0, second),
            &NoProfile
        ),
        [c]
    );

    // `phase5_sink.rs:671-685`: the named `Project<'_, CollectProfile>` over a `NodesByIds`.
    let big = String::from("big");
    let named: Project<'_, CollectProfile> = Project::new(
        OpId(1),
        Box::new(NodesByIds::new(OpId(0), vec![a], 0)),
        vec![(
            1,
            Box::new(move |_f: &Frame| Ok(EvalCell::Value(Value::Str(big.clone())))),
        )],
    );
    assert_eq!(drain(Box::new(named), &profile), [a]);
}

/// `phase5_sink.rs:597-607`.
fn mixed_eval_rows(n: NodeId, e: EdgeId) -> Vec<Vec<EvalCell>> {
    vec![vec![
        EvalCell::NodeRef(n),
        EvalCell::EdgeRef(e),
        EvalCell::Value(Value::Str("hello".to_string())),
        EvalCell::Value(Value::List(vec![
            Value::Int(1),
            Value::Str("z".to_string()),
        ])),
    ]]
}

#[test]
fn preflight_and_hydration_shapes() {
    let target = TemporaryDatabaseTarget::reserve("preflight-mirror").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    // `phase5_sink.rs:610-621`.
    let mut node_props = PropMap::new();
    node_props.insert(PropKeyId(1), Value::Int(7));
    let n = db
        .create_node(vec![LabelId(1), LabelId(2)], node_props)
        .expect("create");
    let m = db.create_node(vec![], PropMap::new()).expect("create");
    let e = db
        .create_edge(n, m, RelTypeId(0), PropMap::new())
        .expect("create");
    let view = db.snapshot_read().expect("snapshot");
    let db_id = db.database_id();
    let op_id = OpId(0);

    // `phase5_sink.rs:667`, `:799`: called with a `&Vec<Vec<EvalCell>>`.
    let rows = mixed_eval_rows(n, e);
    let true_total = preflight_rows_extra_bytes_product(&rows, &view, db_id).expect("preflight");

    // `phase5_sink.rs:818`, `:853`: a deliberately wrong reservation, under `catch_unwind`.
    let governor = MemoryGovernor::new(1_000_000);
    let profile = CollectProfile::new(1);
    let ctx = ExecCtx::new(&profile, &governor, Caps::default());
    let wrong = governor
        .try_reserve(MemoryOwner::OutputChannel, true_total - 1)
        .expect("reserve");
    let rows_uc = rows.clone();
    let result = catch_unwind(AssertUnwindSafe(|| {
        hydrate_reserved_rows_product(rows_uc, wrong, &view, db_id, op_id, &ctx)
    }));
    assert!(result.is_err());
    assert_eq!(governor.in_use(), 0);

    let exact = governor
        .try_reserve(MemoryOwner::OutputChannel, true_total)
        .expect("reserve");
    let batch =
        hydrate_reserved_rows_product(rows, exact, &view, db_id, op_id, &ctx).expect("hydrate");
    assert_eq!(
        batch.reserved_bytes(),
        RowBatch::accounted_bytes_for(batch.rows())
    );
}

/// `execute.rs:2331-2338`: `MaterializeResults::from_product(mat_id, root, read, db, outputs,
/// frame)`, with `P: ProfileSink + 't` and `R: QueryReadProduct` (`:2108-2110`).
fn materialize<'t, P: ProfileSink + 't, R: QueryReadProduct>(
    mat_id: OpId,
    root: BoxedOp<'t, P>,
    read: &'t R,
    db: DatabaseId,
    outputs: Vec<usize>,
    frame: Frame,
) -> MaterializeResults<'t, P, R> {
    MaterializeResults::from_product(mat_id, root, read, db, outputs, frame)
}

/// `execute.rs:2102-2116`: `let batch = mat.into_batch(ctx)?;` inside a fallible driver.
fn drive<'t, P: ProfileSink + 't, R: QueryReadProduct>(
    mat: MaterializeResults<'t, P, R>,
    ctx: &ExecCtx<'_, P>,
) -> Result<RowBatch, TraverseError> {
    let batch = mat.into_batch(ctx)?;
    Ok(batch)
}

#[test]
fn materialize_shapes() {
    let target = TemporaryDatabaseTarget::reserve("materialize-mirror").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let a = db.create_node(Vec::new(), PropMap::new()).expect("create");
    let view = db.snapshot_read().expect("snapshot");
    let db_id = db.database_id();
    let governor = MemoryGovernor::new(1 << 20);

    let ctx = ExecCtx::new(&NoProfile, &governor, Caps::default());
    let root = nodes_by_ids::<NoProfile>(OpId(0), vec![a], 0);
    let mat = materialize(OpId(1), root, &view, db_id, vec![0], Frame::new(1, 0));
    assert_eq!(drive(mat, &ctx).expect("one row").rows().len(), 1);

    let profile = CollectProfile::new(2);
    let ctx = ExecCtx::new(&profile, &governor, Caps::default());
    let root = all_nodes_scan(&view, OpId(0), 0);
    let mat = materialize(OpId(1), root, &view, db_id, vec![0], Frame::new(1, 0));
    assert_eq!(drive(mat, &ctx).expect("one row").rows().len(), 1);

    // `phase4_exec.rs:358-361`.
    let capped = Caps {
        max_rows: 0,
        ..Caps::default()
    };
    let ctx = ExecCtx::new(&NoProfile, &governor, capped);
    let root = nodes_by_ids::<NoProfile>(OpId(0), vec![a], 0);
    let mat = materialize(OpId(1), root, &view, db_id, vec![0], Frame::new(1, 0));
    let err = drive(mat, &ctx).err().expect("past the cap");
    assert!(matches!(err, TraverseError::Cap("max_rows")));
}

/// `execute.rs:2348`'s `ChunkSink`: an infallible per-batch callback.
#[derive(Default)]
struct ChunkSink {
    batches: Vec<RowBatch>,
}

impl ChunkSink {
    fn batch(&mut self, b: RowBatch) {
        self.batches.push(b);
    }
}

/// `execute.rs:2326-2349`: `mat.drive_chunked(&ctx, batch_rows, |b| sink.batch(b))?;`.
fn drive_chunks<'t, P: ProfileSink + 't, R: QueryReadProduct>(
    mat: MaterializeResults<'t, P, R>,
    ctx: ExecCtx<'_, P>,
    batch_rows: NonZeroUsize,
    sink: &mut ChunkSink,
) -> Result<(), TraverseError> {
    mat.drive_chunked(&ctx, batch_rows, |b| sink.batch(b))?;
    Ok(())
}

#[test]
fn chunked_materialize_shape() {
    let target = TemporaryDatabaseTarget::reserve("chunked-mirror").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let a = db.create_node(Vec::new(), PropMap::new()).expect("create");
    let b = db.create_node(Vec::new(), PropMap::new()).expect("create");
    let view = db.snapshot_read().expect("snapshot");
    let governor = MemoryGovernor::new(1 << 20);

    let ctx = ExecCtx::new(&NoProfile, &governor, Caps::default());
    let root = nodes_by_ids::<NoProfile>(OpId(0), vec![a, b], 0);
    let mat = materialize(
        OpId(1),
        root,
        &view,
        db.database_id(),
        vec![0],
        Frame::new(1, 0),
    );
    let mut sink = ChunkSink::default();
    let batch_rows = NonZeroUsize::new(1).expect("non-zero");
    drive_chunks(mat, ctx, batch_rows, &mut sink).expect("two chunks");
    assert_eq!(sink.batches.len(), 2);
}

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

/// `execute.rs:4021`, `:4060`, `:4104`: `self.maybe_timed(eager_id, Box::new(Eager::new(eager_id,
/// child)))`.
fn eager<'t, P: ProfileSink + 't>(
    timed: bool,
    eager_id: OpId,
    child: BoxedOp<'t, P>,
) -> BoxedOp<'t, P> {
    maybe_timed(timed, eager_id, Box::new(Eager::new(eager_id, child)))
}

#[test]
fn eager_shape() {
    for timed in [false, true] {
        let profile = CollectProfile::new(2);
        let child = nodes_by_ids::<CollectProfile>(OpId(0), vec![NodeId(3), NodeId(1)], 0);
        assert_eq!(
            drain(eager(timed, OpId(1), child), &profile),
            [NodeId(3), NodeId(1)]
        );
    }
}

/// `execute.rs:3799`: `self.maybe_timed(id, Box::new(Distinct::new(id, op, slots)))`.
fn distinct<'t, P: ProfileSink + 't>(
    timed: bool,
    id: OpId,
    op: BoxedOp<'t, P>,
    slots: Vec<usize>,
) -> BoxedOp<'t, P> {
    maybe_timed(timed, id, Box::new(Distinct::new(id, op, slots)))
}

#[test]
fn distinct_shape() {
    for timed in [false, true] {
        let profile = CollectProfile::new(2);
        let child =
            nodes_by_ids::<CollectProfile>(OpId(0), vec![NodeId(3), NodeId(1), NodeId(3)], 0);
        assert_eq!(
            drain(distinct(timed, OpId(1), child, vec![0]), &profile),
            [NodeId(3), NodeId(1)]
        );
    }
}

// ---- Cross-cutting flows (V2-9): the operators composed as the compiler composes them ----------

/// `execute.rs:2771-2777`, `:2789`, `:3703`, `:3799`, `:2824-2831`: a generic compile of
/// scan → `Filter` → `Project` → optional `Distinct` → `Skip` → `Limit`, every operator through
/// `maybe_timed`. `Project` writes each node id's parity into slot 1, the `Distinct` key.
fn compile<'t, P: ProfileSink + 't, R: QueryReadProduct>(
    view: &'t R,
    timed: bool,
    dropped: NodeId,
    distinct_on: Option<Vec<usize>>,
    skip: u64,
    limit: u64,
) -> BoxedOp<'t, P> {
    let scan = maybe_timed(timed, OpId(0), all_nodes_scan(view, OpId(0), 0));
    let keep: Predicate<'t> = Box::new(move |frame| Ok(frame.node_at(0)? != dropped));
    let kept = maybe_timed(timed, OpId(1), filter(OpId(1), scan, keep));
    let parity: ProjectFn<'t> = Box::new(|frame| {
        Ok(EvalCell::Value(Value::Int(
            (frame.node_at(0)?.0 % 2) as i64,
        )))
    });
    let projected: BoxedOp<'t, P> = Box::new(Project::new(OpId(2), kept, vec![(1, parity)]));
    let mut op = maybe_timed(timed, OpId(2), projected);
    if let Some(slots) = distinct_on {
        op = distinct(timed, OpId(3), op, slots);
    }
    let skipped: BoxedOp<'t, P> = Box::new(Skip::new(OpId(4), op, skip));
    let skipped = maybe_timed(timed, OpId(4), skipped);
    let limited: BoxedOp<'t, P> = Box::new(Limit::new(OpId(5), skipped, limit));
    maybe_timed(timed, OpId(5), limited)
}

#[test]
fn compile_flow_runs_for_both_profiles_timed_and_not() {
    let target = TemporaryDatabaseTarget::reserve("compile-flow").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let ids: Vec<NodeId> = (0..5)
        .map(|_| db.create_node(Vec::new(), PropMap::new()).expect("create"))
        .collect();
    let view = db.snapshot_read().expect("snapshot");
    // The filter drops a node the scan would otherwise yield in both results below.
    let dropped = ids[1];
    let kept: Vec<NodeId> = ids.iter().copied().filter(|id| *id != dropped).collect();
    // The first node of each parity, in scan order.
    let firsts = |nodes: &[NodeId]| {
        let mut out: Vec<NodeId> = Vec::new();
        for id in nodes {
            if !out.iter().any(|f| f.0 % 2 == id.0 % 2) {
                out.push(*id);
            }
        }
        out
    };
    let deduped_rows = firsts(&kept);
    assert_ne!(
        kept[1..3],
        ids[1..3],
        "a no-op filter changes the plain rows"
    );
    assert_ne!(
        deduped_rows,
        firsts(&ids),
        "a no-op filter changes the deduped rows"
    );

    for timed in [false, true] {
        let plain = compile::<NoProfile, _>(&view, timed, dropped, None, 1, 2);
        assert_eq!(drain(plain, &NoProfile), kept[1..3]);
        let deduped = compile::<NoProfile, _>(&view, timed, dropped, Some(vec![1]), 0, 10);
        assert_eq!(drain(deduped, &NoProfile), deduped_rows);

        let profile = CollectProfile::new(6);
        let deduped = compile(&view, timed, dropped, Some(vec![1]), 0, 10);
        assert_eq!(drain(deduped, &profile), deduped_rows);
        assert_eq!(profile.rows_for(OpId(3)), deduped_rows.len() as u64);
        assert_eq!(profile.rows_for(OpId(5)), deduped_rows.len() as u64);
    }
}

/// `execute.rs:4016-4060`: the write-shaped pair, `Eager(child)` frozen below the write and
/// `Eager(out)` above it, each through `maybe_timed`. The `Create` between them lands in V6a.
fn write_shaped<'t, P: ProfileSink + 't>(
    timed: bool,
    child: BoxedOp<'t, P>,
    eager_id: OpId,
    out_id: OpId,
) -> BoxedOp<'t, P> {
    let frozen = eager(timed, eager_id, child);
    maybe_timed(timed, out_id, Box::new(Eager::new(out_id, frozen)))
}

#[test]
fn write_shaped_eager_double_wrap() {
    for timed in [false, true] {
        let profile = CollectProfile::new(3);
        let child = nodes_by_ids::<CollectProfile>(OpId(0), vec![NodeId(2), NodeId(5)], 0);
        assert_eq!(
            drain(write_shaped(timed, child, OpId(1), OpId(2)), &profile),
            [NodeId(2), NodeId(5)]
        );
    }
}

#[test]
fn materialize_flows_one_shot_chunked_and_across_a_thread() {
    let target = TemporaryDatabaseTarget::reserve("materialize-flows").expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let n = db.create_node(Vec::new(), PropMap::new()).expect("create");
    let m = db.create_node(Vec::new(), PropMap::new()).expect("create");
    let view = db.snapshot_read().expect("snapshot");
    let db_id = db.database_id();
    let governor = MemoryGovernor::new(1 << 22);
    let big = "x".repeat(10_000);

    // `phase5_sink.rs:671-695`: `NodesByIds` → `Project<'_, CollectProfile>` →
    // `MaterializeResults::from_product(.., vec![0, 1], Frame::new(2, 8))`.
    let build = || {
        let src = NodesByIds::new(OpId(0), vec![n, m, n], 0);
        let big_for_closure = big.clone();
        let project: Project<'_, CollectProfile> = Project::new(
            OpId(1),
            Box::new(src),
            vec![(
                1,
                Box::new(move |_f: &Frame| {
                    Ok(EvalCell::Value(Value::Str(big_for_closure.clone())))
                }),
            )],
        );
        MaterializeResults::from_product(
            OpId(2),
            Box::new(project),
            &view,
            db_id,
            vec![0, 1],
            Frame::new(2, 8),
        )
    };

    let profile = CollectProfile::new(3);
    let ctx = ExecCtx::new(&profile, &governor, Caps::default());
    let one_shot = drive(build(), &ctx).expect("one batch");
    assert_eq!(one_shot.rows().len(), 3);

    let profile = CollectProfile::new(3);
    let ctx = ExecCtx::new(&profile, &governor, Caps::default());
    let mut sink = ChunkSink::default();
    let batch_rows = NonZeroUsize::new(2).expect("non-zero");
    drive_chunks(build(), ctx, batch_rows, &mut sink).expect("chunks");
    let sizes: Vec<usize> = sink.batches.iter().map(|b| b.rows().len()).collect();
    assert_eq!(sizes, [2, 1]);
    assert_eq!(sizes.iter().sum::<usize>(), one_shot.rows().len());
    drop(sink);

    // `resultcell.rs:110`: the batch is `Send + 'static`, so it leaves the statement's thread.
    let rows = std::thread::spawn(move || one_shot.rows().len())
        .join()
        .expect("the thread joins");
    assert_eq!(rows, 3);
    assert_eq!(governor.in_use(), 0, "every batch released its charge");
}
