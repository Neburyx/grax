//! `MaterializeResults::drive_chunked`.

use std::cell::Cell;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::time::{Duration, Instant};

use grax_core::{
    CancellationToken, Deadline, MemoryGovernor, MemoryOwner, NodeId, PropMap, ResultCell,
    RowBatch, Value,
};
use grax_storage::{Database, SnapshotRead};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_traverse::{
    Caps, CollectProfile, EvalCell, ExecCtx, Frame, MaterializeResults, NodesByIds, OpId, Operator,
    ProfileSink, Project, TraverseError,
};

const SRC: OpId = OpId(0);
const PROJ: OpId = OpId(1);
const MAT: OpId = OpId(2);

fn with_nodes(name: &str, n: usize, body: impl FnOnce(&Database, Vec<NodeId>)) {
    let target = TemporaryDatabaseTarget::reserve(name).expect("reserve");
    let authority = TemporaryCleanupAuthority::new(target);
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path))
        .expect("create the database");
    let db = owned.handle();
    let ids = (0..n)
        .map(|_| db.create_node(vec![], PropMap::new()).expect("create"))
        .collect();
    body(db, ids);
    owned.close().expect("close");
}

/// Counts the pulls of its input.
struct Pulls<'t, P> {
    input: Box<dyn Operator<P> + 't>,
    count: Rc<Cell<usize>>,
}

impl<P: ProfileSink> Operator<P> for Pulls<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        self.count.set(self.count.get() + 1);
        self.input.next(frame, ctx)
    }
}

/// `NodesByIds` → `Project` (an `Int` into slot 1), materialized as `[slot 1, slot 0]`; also returns
/// the pull counter of the `NodesByIds`.
fn mat<'t>(
    view: &'t SnapshotRead,
    db: &Database,
    ids: Vec<NodeId>,
) -> (
    MaterializeResults<'t, CollectProfile, SnapshotRead>,
    Rc<Cell<usize>>,
) {
    let count = Rc::new(Cell::new(0));
    let src = Pulls {
        input: Box::new(NodesByIds::new(SRC, ids, 0)),
        count: Rc::clone(&count),
    };
    let project: Project<'t, CollectProfile> = Project::new(
        PROJ,
        Box::new(src),
        vec![(1, Box::new(|_f: &Frame| Ok(EvalCell::Value(Value::Int(9)))))],
    );
    let mat = MaterializeResults::from_product(
        MAT,
        Box::new(project),
        view,
        db.database_id(),
        vec![1, 0],
        Frame::new(2, 0),
    );
    (mat, count)
}

fn two() -> NonZeroUsize {
    NonZeroUsize::new(2).expect("non-zero")
}

fn collect(
    mat: MaterializeResults<'_, CollectProfile, SnapshotRead>,
    ctx: &ExecCtx<'_, CollectProfile>,
) -> (Result<(), TraverseError>, Vec<RowBatch>) {
    let mut batches = Vec::new();
    let result = mat.drive_chunked(ctx, two(), |b| batches.push(b));
    (result, batches)
}

fn sizes(batches: &[RowBatch]) -> Vec<usize> {
    batches.iter().map(|b| b.rows().len()).collect()
}

fn charged(batches: &[RowBatch]) -> usize {
    batches.iter().map(RowBatch::reserved_bytes).sum()
}

fn node_ids(rows: &[Vec<ResultCell>]) -> Vec<NodeId> {
    rows.iter()
        .map(|row| {
            assert!(matches!(row[0], ResultCell::Value(Value::Int(9))));
            match &row[1] {
                ResultCell::Node(node) => node.id,
                other => panic!("expected a node, got {other:?}"),
            }
        })
        .collect()
}

#[test]
fn chunked_rows_equal_into_batch_rows() {
    with_nodes("chunked-parity", 5, |db, ids| {
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);

        let one_shot_profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&one_shot_profile, &gov, Caps::default());
        let batch = mat(&view, db, ids.clone())
            .0
            .into_batch(&ctx)
            .expect("one shot");

        let chunked_profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&chunked_profile, &gov, Caps::default());
        let (result, batches) = collect(mat(&view, db, ids.clone()).0, &ctx);
        result.expect("chunked");
        let chunked: Vec<NodeId> = batches.iter().flat_map(|b| node_ids(b.rows())).collect();

        assert_eq!(node_ids(batch.rows()), ids);
        assert_eq!(chunked, ids);
        for profile in [&one_shot_profile, &chunked_profile] {
            assert_eq!((profile.rows_for(MAT), profile.work_for(MAT)), (5, 5));
        }
        drop((batch, batches));
        assert_eq!(gov.in_use(), 0);
    });
}

#[test]
fn five_rows_at_two_per_batch_give_two_two_one() {
    with_nodes("chunked-sizes", 5, |db, ids| {
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let (result, batches) = collect(mat(&view, db, ids).0, &ctx);
        result.expect("chunked");
        assert_eq!(sizes(&batches), [2, 2, 1]);
        for batch in &batches {
            assert_eq!(
                batch.reserved_bytes(),
                RowBatch::accounted_bytes_for(batch.rows())
            );
        }
        assert_eq!(gov.in_use_by(MemoryOwner::OutputChannel), charged(&batches));
        drop(batches);
        assert_eq!(gov.in_use(), 0);
    });
}

#[test]
fn no_callback_on_an_empty_result_or_after_an_exact_multiple() {
    with_nodes("chunked-empty", 4, |db, ids| {
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());

        let (empty, pulls) = mat(&view, db, Vec::new());
        let (result, batches) = collect(empty, &ctx);
        result.expect("empty");
        assert!(batches.is_empty(), "no callback on an empty result");
        assert_eq!(pulls.get(), 1);
        assert_eq!(gov.in_use(), 0);

        let (result, batches) = collect(mat(&view, db, ids).0, &ctx);
        result.expect("exact multiple");
        assert_eq!(sizes(&batches), [2, 2], "no empty third batch");
        drop(batches);
        assert_eq!(gov.in_use(), 0);
    });
}

#[test]
fn max_rows_is_cumulative_across_chunks() {
    with_nodes("chunked-cap", 5, |db, ids| {
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let capped = Caps {
            max_rows: 3,
            ..Caps::default()
        };
        let ctx = ExecCtx::new(&profile, &gov, capped);
        let (m, pulls) = mat(&view, db, ids.clone());
        let (result, batches) = collect(m, &ctx);
        let err = result.expect_err("the fourth row is past the cap");
        assert!(matches!(err, TraverseError::Cap("max_rows")), "{err:?}");
        assert_eq!(
            sizes(&batches),
            [2],
            "the first batch was already delivered"
        );
        assert_eq!(
            gov.in_use(),
            charged(&batches),
            "the partial chunk is released"
        );
        assert_eq!(pulls.get(), 4, "the row past the cap was pulled");
        assert_eq!(profile.rows_for(SRC), 4);
        assert_eq!(profile.rows_for(MAT), 3, "the partial profile");
        drop(batches);
        assert_eq!(gov.in_use(), 0);

        let exact = Caps {
            max_rows: 4,
            ..Caps::default()
        };
        let ctx = ExecCtx::new(&profile, &gov, exact);
        let (result, batches) = collect(mat(&view, db, ids[..4].to_vec()).0, &ctx);
        result.expect("exactly max_rows rows");
        assert_eq!(sizes(&batches), [2, 2]);
        drop(batches);
        assert_eq!(gov.in_use(), 0);
    });
}

#[test]
fn a_cancel_inside_the_callback_stops_before_the_next_chunk() {
    with_nodes("chunked-cancel", 5, |db, ids| {
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let token = CancellationToken::new();
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(token.clone());
        let (m, pulls) = mat(&view, db, ids);
        let mut batches = Vec::new();
        let result = m.drive_chunked(&ctx, two(), |b| {
            batches.push(b);
            token.cancel();
        });
        assert!(
            matches!(result, Err(TraverseError::Cancelled)),
            "{result:?}"
        );
        assert_eq!(sizes(&batches), [2]);
        assert_eq!(pulls.get(), 2, "no pull after the cancel");
        assert_eq!(profile.rows_for(MAT), 2);
        drop(batches);
        assert_eq!(gov.in_use(), 0);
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
fn a_pre_cancelled_or_expired_context_delivers_nothing() {
    with_nodes("chunked-pre-cancel", 3, |db, ids| {
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        for cancelled in [true, false] {
            let ctx = ExecCtx::new(&profile, &gov, Caps::default());
            let ctx = if cancelled {
                let token = CancellationToken::new();
                token.cancel();
                ctx.with_cancel(token)
            } else {
                ctx.with_deadline(expired())
            };
            let (m, pulls) = mat(&view, db, ids.clone());
            let (result, batches) = collect(m, &ctx);
            let err = result.expect_err("control refuses");
            if cancelled {
                assert!(matches!(err, TraverseError::Cancelled), "{err:?}");
            } else {
                assert!(matches!(err, TraverseError::DeadlineExceeded), "{err:?}");
            }
            assert_eq!(pulls.get(), 0);
            assert!(batches.is_empty());
            assert_eq!(gov.in_use(), 0);
        }
    });
}

#[test]
fn an_error_mid_chunk_releases_only_that_chunk() {
    with_nodes("chunked-error", 4, |db, ids| {
        let view = db.snapshot_read().expect("snapshot");
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(3);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let input = vec![ids[0], ids[1], ids[2], NodeId(9_999), ids[3]];
        let (result, batches) = collect(mat(&view, db, input).0, &ctx);
        let err = result.expect_err("missing node");
        assert!(
            matches!(err, TraverseError::DanglingNode(NodeId(9_999))),
            "{err:?}"
        );
        assert_eq!(sizes(&batches), [2]);
        assert_eq!(gov.in_use(), charged(&batches));
        assert_eq!(profile.work_for(MAT), 3, "rows 1-3 hydrated");
        drop(batches);
        assert_eq!(gov.in_use(), 0);
    });
}
