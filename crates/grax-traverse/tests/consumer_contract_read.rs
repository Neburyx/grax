//! The read-pipeline surface (inventory §1b) as `grax-query` builds it.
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
    hydrate_reserved_rows_product, preflight_rows_extra_bytes_product, AllNodesScan, Caps,
    CollectProfile, Distinct, Eager, EvalCell, ExecCtx, Filter, Frame, LabelScan, Limit,
    MaterializeResults, NoProfile, NodesByIds, OpId, Operator, Predicate, ProfileSink, Project,
    ProjectFn, Skip, Timed, TraverseError,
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

/// `execute.rs:3392`: `NodesByIds::new(id, ids, slot)` over collected seek candidates.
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
