//! `MaterializeResults::{from_product, into_batch}`.

use std::cell::Cell;
use std::rc::Rc;
use std::time::{Duration, Instant};

use grax_core::{
    CancellationToken, Deadline, EdgeId, ErrorCode, LabelId, MemoryGovernor, MemoryOwner, NodeId,
    PropKeyId, PropMap, RelTypeId, ResultCell, RowBatch, Value,
};
use grax_storage::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::{
    preflight_rows_extra_bytes_product, AllNodesScan, Caps, CollectProfile, EvalCell, ExecCtx,
    Frame, MaterializeResults, NodesByIds, OpId, Operator, ProfileSink, Project, ResultRow,
    TraverseError,
};

const SRC: OpId = OpId(0);
const PROJ: OpId = OpId(1);
const MAT: OpId = OpId(2);

fn with_database(name: &str, body: impl FnOnce(&Database)) {
    let target = TemporaryDatabaseTarget::reserve(name).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    body(owned.handle());
    owned.close().expect("close");
}

/// `phase5_sink.rs:610-621`: a labelled, propertied node `n` and an edge from it.
fn node_edge_fixture(db: &Database) -> (NodeId, EdgeId) {
    let mut node_props = PropMap::new();
    node_props.insert(PropKeyId(1), Value::Int(7));
    node_props.insert(PropKeyId(2), Value::Str("payload".to_string()));
    let n = db
        .create_node(vec![LabelId(1), LabelId(2)], node_props)
        .expect("create");
    let m = db.create_node(vec![], PropMap::new()).expect("create");
    let e = db
        .create_edge(n, m, RelTypeId(0), PropMap::new())
        .expect("create");
    (n, e)
}

fn node_id(cell: &ResultCell) -> NodeId {
    match cell {
        ResultCell::Node(node) => node.id,
        other => panic!("expected a node, got {other:?}"),
    }
}

/// Yields `ids` into slot 0, counting pulls, and cancels `cancel_at` as it yields that row.
struct Counting {
    ids: Vec<NodeId>,
    pulls: Rc<Cell<usize>>,
    cancel_at: Option<(usize, CancellationToken)>,
}

impl Counting {
    fn new(ids: Vec<NodeId>) -> (Self, Rc<Cell<usize>>) {
        let pulls = Rc::new(Cell::new(0));
        let src = Self {
            ids,
            pulls: Rc::clone(&pulls),
            cancel_at: None,
        };
        (src, pulls)
    }
}

impl<P: ProfileSink> Operator<P> for Counting {
    fn next(&mut self, frame: &mut Frame, _ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let pull = self.pulls.get();
        self.pulls.set(pull + 1);
        let Some(&id) = self.ids.get(pull) else {
            return Ok(false);
        };
        if let Some((row, token)) = &self.cancel_at {
            if *row == pull + 1 {
                token.cancel();
            }
        }
        *frame = rebuilt(id);
        Ok(true)
    }
}

/// A one-slot frame holding `id`, built through a real operator (`set_slot` is crate-private).
fn rebuilt(id: NodeId) -> Frame {
    let profile = CollectProfile::new(1);
    let gov = MemoryGovernor::new(1 << 10);
    let ctx = ExecCtx::new(&profile, &gov, Caps::default());
    let mut frame = Frame::new(1, 0);
    let mut src = NodesByIds::new(SRC, vec![id], 0);
    assert!(src.next(&mut frame, &ctx).expect("pull"));
    frame
}

fn caps(max_rows: u64) -> Caps {
    Caps {
        max_rows,
        ..Caps::default()
    }
}

#[test]
fn exactly_max_rows_rows_succeed() {
    with_database("mat-exact", |db| {
        let ids: Vec<NodeId> = (0..3)
            .map(|_| db.create_node(vec![], PropMap::new()).expect("create"))
            .collect();
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, caps(3));
        let project: Project<'_, CollectProfile> = Project::new(
            PROJ,
            Box::new(NodesByIds::new(SRC, ids.clone(), 0)),
            vec![(1, Box::new(|_f: &Frame| Ok(EvalCell::Value(Value::Int(9)))))],
        );
        let mat = MaterializeResults::from_product(
            MAT,
            Box::new(project),
            &view,
            db.database_id(),
            vec![1, 0],
            Frame::new(2, 0),
        );
        let batch = mat.into_batch(&ctx).expect("exactly max_rows rows");
        assert_eq!(batch.rows().len(), 3);
        for (row, id) in batch.rows().iter().zip(&ids) {
            assert!(matches!(row[0], ResultCell::Value(Value::Int(9))));
            assert_eq!(node_id(&row[1]), *id);
        }
        assert_eq!((profile.rows_for(MAT), profile.work_for(MAT)), (3, 3));
        assert_eq!(
            batch.reserved_bytes(),
            RowBatch::accounted_bytes_for(batch.rows())
        );
        assert_eq!(
            gov.in_use_by(MemoryOwner::OutputChannel),
            batch.reserved_bytes()
        );
    });
}

#[test]
fn one_row_past_max_rows_is_a_cap_with_a_partial_profile() {
    with_database("mat-cap", |db| {
        let ids: Vec<NodeId> = (0..3)
            .map(|_| db.create_node(vec![], PropMap::new()).expect("create"))
            .collect();
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, caps(2));
        let mat = MaterializeResults::from_product(
            MAT,
            Box::new(NodesByIds::new(SRC, ids, 0)),
            &view,
            db.database_id(),
            vec![0],
            Frame::new(1, 0),
        );
        let err = mat
            .into_batch(&ctx)
            .err()
            .expect("the third row is past the cap");
        assert!(matches!(err, TraverseError::Cap("max_rows")));
        assert_eq!(err.to_string(), "resource cap exceeded: max_rows");
        assert_eq!(err.code(), ErrorCode::ResourceLimit);
        assert_eq!(profile.rows_for(SRC), 3, "the row past the cap was pulled");
        assert_eq!(profile.rows_for(MAT), 2);
        assert_eq!(gov.in_use(), 0);
    });
}

/// `phase5_sink.rs:671-692`: `NodesByIds` → `Project` writing a large string → materialize.
fn big_row_mat<'t, R: grax_storage::QueryReadProduct>(
    view: &'t R,
    db: &Database,
    n: NodeId,
    big: &'t str,
) -> MaterializeResults<'t, CollectProfile, R> {
    let project: Project<'t, CollectProfile> = Project::new(
        PROJ,
        Box::new(NodesByIds::new(SRC, vec![n], 0)),
        vec![(
            1,
            Box::new(move |_f: &Frame| Ok(EvalCell::Value(Value::Str(big.to_string())))),
        )],
    );
    MaterializeResults::from_product(
        MAT,
        Box::new(project),
        view,
        db.database_id(),
        vec![0, 1],
        Frame::new(2, 8),
    )
}

fn big_row_total<R: grax_storage::QueryReadProduct>(
    view: &R,
    db: &Database,
    n: NodeId,
    big: &str,
) -> usize {
    let rows = vec![vec![
        EvalCell::NodeRef(n),
        EvalCell::Value(Value::Str(big.to_string())),
    ]];
    preflight_rows_extra_bytes_product(&rows, view, db.database_id()).expect("preflight")
}

#[test]
fn a_capped_governor_refuses_before_any_hydration_or_record_row() {
    with_database("mat-capped", |db| {
        let (n, _) = node_edge_fixture(db);
        let view = db.snapshot_read().expect("snapshot");
        let big = "x".repeat(100_000);
        let total = big_row_total(&view, db, n, &big);
        let before_large = total - big.len();
        let cap = before_large + big.len() / 2;
        assert!(
            cap >= before_large && cap < total,
            "cap must gate the large cell only"
        );
        let capped = MemoryGovernor::new(cap);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &capped, Caps::default());
        let err = big_row_mat(&view, db, n, &big)
            .into_batch(&ctx)
            .err()
            .expect("the large cell does not fit");
        assert!(matches!(err, TraverseError::Resource(_)), "{err:?}");
        assert_eq!(profile.rows_for(MAT), 0, "no row recorded");
        assert_eq!(profile.work_for(MAT), 0, "no entity hydrated");
        assert_eq!(capped.in_use_by(MemoryOwner::OutputChannel), 0);
        assert_eq!(capped.in_use(), 0);
    });
}

#[test]
fn a_generous_governor_charges_exactly_the_accounted_bytes() {
    with_database("mat-generous", |db| {
        let (n, _) = node_edge_fixture(db);
        let view = db.snapshot_read().expect("snapshot");
        let big = "x".repeat(100_000);
        let total = big_row_total(&view, db, n, &big);
        let gov = MemoryGovernor::new(total + 1_000_000);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let batch = big_row_mat(&view, db, n, &big)
            .into_batch(&ctx)
            .expect("fits");
        assert_eq!((profile.rows_for(MAT), profile.work_for(MAT)), (1, 1));
        assert_eq!(gov.in_use_by(MemoryOwner::OutputChannel), total);
        assert_eq!(batch.reserved_bytes(), total);
        assert_eq!(
            batch.reserved_bytes(),
            RowBatch::accounted_bytes_for(batch.rows())
        );
        assert_eq!(node_id(&batch.rows()[0][0]), n);
        drop(batch);
        assert_eq!(gov.in_use(), 0);
    });
}

#[test]
fn an_empty_input_yields_an_empty_batch_charging_nothing() {
    with_database("mat-empty", |db| {
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 10);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mat = MaterializeResults::from_product(
            MAT,
            Box::new(NodesByIds::new(SRC, Vec::new(), 0)),
            &view,
            db.database_id(),
            vec![0],
            Frame::new(1, 0),
        );
        let batch = mat.into_batch(&ctx).expect("empty");
        assert!(batch.rows().is_empty());
        assert_eq!(batch.reserved_bytes(), 0);
        assert_eq!(profile.rows_for(MAT), 0);
    });
}

fn expired() -> Deadline {
    Deadline::at_instant(
        Instant::now()
            .checked_sub(Duration::from_millis(1))
            .expect("clock is past 1ms"),
    )
}

#[test]
fn empty_outputs_yield_one_empty_row_per_input_row() {
    with_database("mat-no-outputs", |db| {
        let ids: Vec<NodeId> = (0..3)
            .map(|_| db.create_node(vec![], PropMap::new()).expect("create"))
            .collect();
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 10);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mat = MaterializeResults::from_product(
            MAT,
            Box::new(NodesByIds::new(SRC, ids, 0)),
            &view,
            db.database_id(),
            Vec::new(),
            Frame::new(1, 0),
        );
        let batch = mat.into_batch(&ctx).expect("three empty rows");
        assert_eq!(batch.rows().len(), 3);
        assert!(batch.rows().iter().all(Vec::is_empty));
        assert_eq!((profile.rows_for(MAT), profile.work_for(MAT)), (3, 0));
        assert_eq!(
            batch.reserved_bytes(),
            RowBatch::accounted_bytes_for(batch.rows())
        );
    });
}

#[test]
fn a_pre_cancelled_or_expired_context_pulls_nothing() {
    with_database("mat-control", |db| {
        let a = db.create_node(vec![], PropMap::new()).expect("create");
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let cancelled = || {
            let token = CancellationToken::new();
            token.cancel();
            token
        };
        let cases = [
            (Some(cancelled()), None, true),
            (None, Some(expired()), false),
            (Some(cancelled()), Some(expired()), true),
        ];
        for (token, deadline, expect_cancelled) in cases {
            let mut ctx = ExecCtx::new(&profile, &gov, Caps::default());
            if let Some(token) = token {
                ctx = ctx.with_cancel(token);
            }
            if let Some(deadline) = deadline {
                ctx = ctx.with_deadline(deadline);
            }
            let (src, pulls) = Counting::new(vec![a]);
            let mat = MaterializeResults::from_product(
                MAT,
                Box::new(src),
                &view,
                db.database_id(),
                vec![0],
                Frame::new(1, 0),
            );
            let err = mat.into_batch(&ctx).err().expect("control refuses");
            if expect_cancelled {
                assert!(matches!(err, TraverseError::Cancelled), "{err:?}");
            } else {
                assert!(matches!(err, TraverseError::DeadlineExceeded), "{err:?}");
            }
            assert_eq!(pulls.get(), 0, "no pull before the control check");
            assert_eq!(gov.in_use(), 0);
        }
    });
}

#[test]
fn a_cancel_after_row_k_stops_before_the_next_pull() {
    with_database("mat-cancel-k", |db| {
        let ids: Vec<NodeId> = (0..4)
            .map(|_| db.create_node(vec![], PropMap::new()).expect("create"))
            .collect();
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let token = CancellationToken::new();
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token.clone());
        let (mut src, pulls) = Counting::new(ids);
        src.cancel_at = Some((2, token));
        let mat = MaterializeResults::from_product(
            MAT,
            Box::new(src),
            &view,
            db.database_id(),
            vec![0],
            Frame::new(1, 0),
        );
        let err = mat.into_batch(&ctx).err().expect("cancelled");
        assert!(matches!(err, TraverseError::Cancelled));
        assert_eq!(pulls.get(), 2, "row 3 is never pulled");
        assert_eq!(profile.rows_for(MAT), 2);
        assert_eq!(gov.in_use(), 0);
    });
}

#[test]
fn a_dangling_output_releases_the_partial_reservation() {
    with_database("mat-dangling", |db| {
        let a = db.create_node(vec![], PropMap::new()).expect("create");
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);

        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mat = MaterializeResults::from_product(
            MAT,
            Box::new(NodesByIds::new(SRC, vec![a, NodeId(9_999)], 0)),
            &view,
            db.database_id(),
            vec![0],
            Frame::new(1, 0),
        );
        let err = mat.into_batch(&ctx).err().expect("missing node");
        assert!(
            matches!(err, TraverseError::DanglingNode(NodeId(9_999))),
            "{err:?}"
        );
        assert_eq!((profile.rows_for(MAT), profile.work_for(MAT)), (1, 1));
        assert_eq!(gov.in_use(), 0);

        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mat = MaterializeResults::from_product(
            MAT,
            Box::new(NodesByIds::new(SRC, vec![a], 0)),
            &view,
            db.database_id(),
            vec![0, 1],
            Frame::new(2, 0),
        );
        let err = mat.into_batch(&ctx).err().expect("unbound slot");
        assert!(
            matches!(err, TraverseError::Dangling("unbound slot")),
            "{err:?}"
        );
        assert_eq!((profile.rows_for(MAT), profile.work_for(MAT)), (0, 0));
        assert_eq!(gov.in_use(), 0);
    });
}

#[test]
fn a_depth_refusal_after_the_fetch_releases_everything() {
    with_database("mat-depth", |db| {
        let (n, _) = node_edge_fixture(db);
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        // 64 wrappers put the node at the bound; its property map is one level more (p3 D-p3-3).
        let project: Project<'_, CollectProfile> = Project::new(
            PROJ,
            Box::new(NodesByIds::new(SRC, vec![n], 0)),
            vec![(
                1,
                Box::new(move |_f: &Frame| {
                    Ok((0..64).fold(EvalCell::NodeRef(n), |cell, _| EvalCell::List(vec![cell])))
                }),
            )],
        );
        let mat = MaterializeResults::from_product(
            MAT,
            Box::new(project),
            &view,
            db.database_id(),
            vec![1],
            Frame::new(2, 0),
        );
        let err = mat.into_batch(&ctx).err().expect("too deep");
        assert!(matches!(
            err,
            TraverseError::Cap("max_result_nesting_depth")
        ));
        assert_eq!(profile.work_for(MAT), 1, "refused after the fetch");
        assert_eq!(profile.rows_for(MAT), 0);
        assert_eq!(gov.in_use(), 0);
    });
}

#[test]
fn materializing_a_scan_over_a_local_read_sees_pending_changes() {
    with_database("mat-local", |db| {
        let committed: Vec<NodeId> = (0..3)
            .map(|_| db.create_node(vec![], PropMap::new()).expect("create"))
            .collect();
        let w = db.begin_write().expect("begin write");
        let created = w
            .create_node(vec![], PropMap::new())
            .expect("pending create");
        w.delete_node(committed[1]).expect("pending delete");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let local = w.local_read();
        let mat = MaterializeResults::from_product(
            MAT,
            Box::new(AllNodesScan::new(SRC, &local, 0)),
            &local,
            db.database_id(),
            vec![0],
            Frame::new(1, 0),
        );
        let batch = mat.into_batch(&ctx).expect("local rows");
        let seen: Vec<NodeId> = batch.rows().iter().map(|row| node_id(&row[0])).collect();
        assert_eq!(seen, [committed[0], committed[2], created]);
        assert_eq!(
            batch.reserved_bytes(),
            RowBatch::accounted_bytes_for(batch.rows())
        );
    });
}

fn assert_send_static<T: Send + 'static>() {}

#[test]
fn result_types_are_send_and_static_and_cross_threads() {
    assert_send_static::<RowBatch>();
    assert_send_static::<ResultRow>();
    assert_send_static::<Vec<ResultRow>>();
    assert_send_static::<ResultCell>();

    with_database("mat-thread", |db| {
        let a = db.create_node(vec![], PropMap::new()).expect("create");
        let gov = MemoryGovernor::new(1 << 20);
        let batch = {
            let view = db.snapshot_read().expect("snapshot");
            let profile = CollectProfile::new(3);
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            MaterializeResults::from_product(
                MAT,
                Box::new(NodesByIds::new(SRC, vec![a], 0)),
                &view,
                db.database_id(),
                vec![0],
                Frame::new(1, 0),
            )
            .into_batch(&ctx)
            .expect("one row")
        };
        let read_there = std::thread::spawn(move || node_id(&batch.rows()[0][0]))
            .join()
            .expect("join");
        assert_eq!(read_there, a);
        assert_eq!(gov.in_use(), 0);
    });
}
