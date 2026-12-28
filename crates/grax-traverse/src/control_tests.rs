//! The control seam, read part: the mutation hook runs once per checkpoint and whatever it arms is
//! reported by that same checkpoint. Proven through `Checkpointed`, which checkpoints like a write
//! operator but writes nothing, and through `ApplyUnwind`'s per-item checkpoint. Then the read-side
//! terminals and row-cap admission over materialized trees on a persisted graph.
//!
//! Write part: `Create`'s batched path against its streaming path, the dispatcher, the chunk's
//! accounting, the injected create failure, and the write-frontier terminals (before, during and
//! after staging, and across a chunk boundary) with commit, rollback and reopen, over persisted
//! databases read back after reopen.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::panic::catch_unwind;
use std::rc::Rc;
use std::time::Duration;

use grax_core::{
    CancellationToken, Deadline, Direction, EdgeId, ErrorCode, LabelId, MemoryGovernor,
    MemoryOwner, NodeId, PropKeyId, PropMap, RelTypeId, Value,
};
use grax_storage::{Database, SnapshotRead, WriteLimits, WriteTxn};
use grax_testkit::TemporaryCleanupAuthority;
use grax_topology::StoreProductTopology;

use crate::applyseek::{AppliedSeekFn, ApplySeek};
use crate::cell::EvalCell;
use crate::control_test::{
    create_failure_due, on_mutation, set_create_failure_after_successes, set_deadline_forced,
    set_on_mutation, ResetGuard,
};
use crate::create::{shape_is_batchable, Create, CreateEdgeSpec, CreateNodeSpec, CHUNK_ROWS};
use crate::cursor::{self, live_cursors};
use crate::delete::Delete;
use crate::distinct::Distinct;
use crate::eager::Eager;
use crate::error::TraverseError;
use crate::exec::{Caps, ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::into::{ExpandInto, IntoTarget};
use crate::materialize::MaterializeResults;
use crate::ops::Expand;
use crate::pipe::{Filter, Project, ProjectFn, Skip};
use crate::profile::{CollectProfile, NoProfile, ProfileSink};
use crate::remove::{Remove, RemoveItemSpec};
use crate::scan::AllNodesScan;
use crate::shortestpath::ShortestPath;
use crate::test_ops::{
    assert_err, assert_panicked_with, fresh, node_ids, over_graph, refused_by, reopen, stopped,
    Graph, Owned, Probe, Probed, Rows, Trip,
};
use crate::unwind::{ApplyUnwind, UnwindSource};

/// Passes its input's rows through, passing a checkpoint before each, as a write operator does
/// before each mutation; fused after an error.
struct Checkpointed<'a, P> {
    input: Option<Box<dyn Operator<P> + 'a>>,
}

impl<P: ProfileSink> Operator<P> for Checkpointed<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let Some(input) = self.input.as_mut() else {
            return Ok(false);
        };
        let step = match input.next(frame, ctx) {
            Ok(true) => ctx.checkpoint().map(|()| true),
            other => other,
        };
        if step.is_err() {
            self.input = None;
        }
        step
    }
}

#[derive(Clone, Copy)]
enum Arm {
    Cancel,
    Deadline,
    Both,
}

/// Installs a hook that counts its calls and, at call `at`, cancels `token` and/or forces the
/// deadline (`run_armed_control`, `phase6b_slice4d.rs:1787-1803`); returns the count.
fn arm(trip: Option<Arm>, at: usize, token: &CancellationToken) -> Rc<Cell<usize>> {
    let calls = Rc::new(Cell::new(0));
    let observed = Rc::clone(&calls);
    let token = token.clone();
    set_on_mutation(Some(Box::new(move || {
        observed.set(observed.get() + 1);
        if observed.get() == at {
            if matches!(trip, Some(Arm::Cancel | Arm::Both)) {
                token.cancel();
            }
            if matches!(trip, Some(Arm::Deadline | Arm::Both)) {
                set_deadline_forced(true);
            }
        }
    })));
    calls
}

/// A context with `token` and a deadline an hour away, so only the seam stops it.
fn far<'a>(gov: &'a MemoryGovernor, token: &CancellationToken) -> ExecCtx<'a, NoProfile> {
    ExecCtx::new(&NoProfile, gov, Caps::default())
        .with_cancel(token.clone())
        .with_deadline(Deadline::after(Duration::from_secs(3600)))
}

/// The rows `op` passes before its end or first error, and that terminal.
fn drive(
    op: &mut dyn Operator<NoProfile>,
    ctx: &ExecCtx<'_, NoProfile>,
) -> (usize, Result<(), TraverseError>) {
    let mut frame = Frame::new(2, 64);
    let mut rows = 0;
    loop {
        match op.next(&mut frame, ctx) {
            Ok(true) => rows += 1,
            Ok(false) => return (rows, Ok(())),
            Err(error) => return (rows, Err(error)),
        }
    }
}

fn items(n: i64) -> HashMap<String, Value> {
    let list = Value::List((0..n).map(Value::Int).collect());
    HashMap::from([("rows".to_string(), list)])
}

fn leading(params: &HashMap<String, Value>) -> ApplyUnwind<'_, NoProfile> {
    ApplyUnwind::new(
        OpId(1),
        None,
        UnwindSource::Parameter("rows".into()),
        params,
        1,
    )
}

/// Arms `trip` at checkpoint `at`, then drives a `Checkpointed` and a child-driven `ApplyUnwind`
/// (one item per outer row), each over 4 `Rows`. Each stops at that checkpoint with `at - 1` rows
/// passed, its input pulled `at` times and the hook called exactly `at` times, stays fused and is
/// not pulled again; returns both terminals.
fn tripped(trip: Arm, at: usize) -> Vec<Result<(), TraverseError>> {
    let gov = MemoryGovernor::new(1 << 20);
    let params = items(1);
    let mut terminals = Vec::new();
    for unwind in [false, true] {
        let _reset = ResetGuard::new();
        let token = CancellationToken::new();
        let ctx = far(&gov, &token);
        let calls = arm(Some(trip), at, &token);
        let rows = Rows::new(OpId(0), 4);
        let seen = Rc::clone(&rows.seen);
        let input: Box<dyn Operator<NoProfile>> = Box::new(rows);
        let mut op: Box<dyn Operator<NoProfile> + '_> = if unwind {
            let source = UnwindSource::Parameter("rows".into());
            Box::new(ApplyUnwind::new(OpId(1), Some(input), source, &params, 1))
        } else {
            Box::new(Checkpointed { input: Some(input) })
        };
        let (passed, end) = drive(op.as_mut(), &ctx);
        let pulls = seen.pulls.get();
        assert_eq!((passed, calls.get(), pulls), (at - 1, at, at));
        assert!(!op.next(&mut Frame::new(2, 64), &ctx).expect("fused"));
        assert_eq!(
            (seen.pulls.get(), calls.get()),
            (pulls, at),
            "nothing after the trip"
        );
        assert_eq!(gov.in_use(), 0);
        terminals.push(end);
    }
    terminals
}

#[test]
fn the_hook_runs_once_per_checkpoint() {
    let _reset = ResetGuard::new();
    let gov = MemoryGovernor::new(1 << 20);
    let token = CancellationToken::new();
    let ctx = far(&gov, &token);
    let checkpointed = |n| {
        let rows = Rows::new(OpId(0), n);
        let seen = Rc::clone(&rows.seen);
        let input: Box<dyn Operator<NoProfile>> = Box::new(rows);
        (Checkpointed { input: Some(input) }, seen)
    };

    let (mut op, _) = checkpointed(4);
    assert_eq!(drive(&mut op, &ctx).0, 4, "no hook: rows unchanged");
    on_mutation();

    let calls = arm(None, 0, &token);
    let (mut op, seen) = checkpointed(4);
    let (rows, end) = drive(&mut op, &ctx);
    assert!(end.is_ok());
    assert_eq!((rows, calls.get(), seen.pulls.get()), (4, 4, 5));

    let params = items(3);
    let (rows, end) = drive(&mut leading(&params), &ctx);
    assert!(end.is_ok());
    assert_eq!((rows, calls.get()), (3, 7));

    on_mutation();
    on_mutation();
    assert_eq!(calls.get(), 9, "once per direct call");
}

#[test]
fn an_armed_cancel_stops_at_its_own_checkpoint() {
    for at in [1, 2] {
        for end in tripped(Arm::Cancel, at) {
            assert_err(&end, &TraverseError::Cancelled);
        }
    }
}

#[test]
fn a_forced_deadline_acts_inside_check_control() {
    let _reset = ResetGuard::new();
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = far(&gov, &CancellationToken::new());
    let unbounded = ExecCtx::new(&NoProfile, &gov, Caps::default());

    set_deadline_forced(true);
    assert_err(&ctx.check_control(), &TraverseError::DeadlineExceeded);
    assert_err(&ctx.checkpoint(), &TraverseError::DeadlineExceeded);
    assert!(unbounded.check_control().is_ok(), "no deadline attached");
    set_deadline_forced(false);
    assert!(ctx.check_control().is_ok() && ctx.checkpoint().is_ok());

    for end in tripped(Arm::Deadline, 1) {
        assert_err(&end, &TraverseError::DeadlineExceeded);
    }
}

#[test]
fn cancel_wins_over_a_forced_deadline() {
    for end in tripped(Arm::Both, 1) {
        assert_err(&end, &TraverseError::Cancelled);
    }
    let _reset = ResetGuard::new();
    let gov = MemoryGovernor::new(1 << 20);
    let token = CancellationToken::new();
    token.cancel();
    set_deadline_forced(true);
    assert_err(
        &far(&gov, &token).check_control(),
        &TraverseError::Cancelled,
    );
}

#[test]
fn dropping_a_reset_guard_restores_the_defaults() {
    let _outer = ResetGuard::new();
    let gov = MemoryGovernor::new(1 << 20);
    let token = CancellationToken::new();
    let ctx = far(&gov, &token);

    let reset = ResetGuard::new();
    let calls = arm(None, 0, &token);
    set_deadline_forced(true);
    on_mutation();
    assert_eq!(calls.get(), 1, "creating a guard changes nothing");
    drop(reset);
    on_mutation();
    assert_eq!(calls.get(), 1, "the hook is gone");
    assert!(ctx.check_control().is_ok(), "the deadline is not forced");

    let calls = arm(None, 0, &token);
    let unwound = catch_unwind(|| {
        let _reset = ResetGuard::default();
        set_deadline_forced(true);
        panic!("the seam is armed");
    });
    assert_panicked_with(unwound, "the seam is armed");
    on_mutation();
    assert_eq!(calls.get(), 0, "reset during the unwind");
    assert!(ctx.check_control().is_ok() && ctx.checkpoint().is_ok());
}

#[test]
fn a_hook_may_reconfigure_the_seam() {
    let _reset = ResetGuard::new();
    let gov = MemoryGovernor::new(1 << 20);
    let ctx = far(&gov, &CancellationToken::new());

    let first = Rc::new(Cell::new(0));
    let replacement = Rc::new(Cell::new(0));
    let (f, r) = (Rc::clone(&first), Rc::clone(&replacement));
    set_on_mutation(Some(Box::new(move || {
        f.set(f.get() + 1);
        set_deadline_forced(true);
        on_mutation();
        let r = Rc::clone(&r);
        set_on_mutation(Some(Box::new(move || r.set(r.get() + 1))));
    })));
    on_mutation();
    assert_eq!(
        (first.get(), replacement.get()),
        (1, 0),
        "the nested call is a no-op"
    );
    assert_err(&ctx.check_control(), &TraverseError::DeadlineExceeded);
    on_mutation();
    on_mutation();
    assert_eq!(
        (first.get(), replacement.get()),
        (1, 2),
        "replaced, not reinstated"
    );

    let calls = Rc::new(Cell::new(0));
    let c = Rc::clone(&calls);
    set_on_mutation(Some(Box::new(move || {
        c.set(c.get() + 1);
        set_on_mutation(None);
    })));
    on_mutation();
    on_mutation();
    assert_eq!(calls.get(), 1, "cleared by itself, stays cleared");
}

const SCAN: OpId = OpId(0);
const GEN: OpId = OpId(1);
/// `Filter`, `Expand` or the inner `ApplySeek`.
const MID: OpId = OpId(2);
/// `Project`, `Eager` or the outer `ApplySeek`.
const TOP: OpId = OpId(3);
const MAT: OpId = OpId(4);

type Boxed<'t> = Box<dyn Operator<CollectProfile> + 't>;
type Mat<'t> = MaterializeResults<'t, CollectProfile, SnapshotRead>;

/// The trees materialized over a 4-node ring; slot 0 is the scanned node, slot 1 the unwound item
/// or the expanded node, slots 2 and 3 the edge, the seeks' nodes or the projection.
#[derive(Clone, Copy, Debug)]
enum Tree {
    /// `ApplyUnwind($rows)` → `Project`.
    Leading,
    /// `AllNodesScan` → `ApplyUnwind($pair)`.
    Child,
    /// `ApplyUnwind` → `ApplySeek` → `ApplySeek`, both seeks reading the item
    /// (`phase6b_slice4f.rs:145-166`).
    Bridge,
    /// `AllNodesScan` → `Checkpointed` → `Filter` → `Project`.
    Filtered,
    /// `AllNodesScan` → `Expand` → `Checkpointed` → `Eager`.
    Expanded,
    /// `AllNodesScan` alone.
    Scanned,
    /// `AllNodesScan` → `Eager`.
    Buffered,
}

const TREES: [Tree; 5] = [
    Tree::Leading,
    Tree::Child,
    Tree::Bridge,
    Tree::Filtered,
    Tree::Expanded,
];

/// `$rows`: four items for a leading generator; `$pair`: two per scanned node.
fn params() -> HashMap<String, Value> {
    let list = |n| Value::List((0..n).map(Value::Int).collect());
    HashMap::from([("rows".to_string(), list(4)), ("pair".to_string(), list(2))])
}

/// The consumer's correlated seek: reads the item `i` in slot 1 and returns `nodes[i * fan..][..fan]`
/// through a counted all-nodes cursor charged to the statement's governor.
fn seek(g: &Graph, fan: usize) -> AppliedSeekFn<'_, CollectProfile> {
    Box::new(move |frame, ctx| {
        let EvalCell::Value(Value::Int(i)) = frame.get(1) else {
            return Err(TraverseError::Dangling("no item"));
        };
        let start = usize::try_from(*i).expect("an index") * fan;
        let want = g.nodes[start..start + fan].to_vec();
        let found = cursor::all_nodes(&g.view, Some(ctx.governor))?
            .map(|raw| raw.map(NodeId).map_err(TraverseError::from))
            .filter(move |node| !matches!(node, Ok(id) if !want.contains(id)));
        Ok(Box::new(found) as Box<dyn Iterator<Item = _>>)
    })
}

/// `tree` under `MaterializeResults`; `fan` is the bridge's inner seek fan-out (over `$pair` when
/// it is not 1).
fn build<'t>(tree: Tree, g: &'t Graph, params: &'t HashMap<String, Value>, fan: usize) -> Mat<'t> {
    let scan = || -> Boxed<'t> { Box::new(AllNodesScan::new(SCAN, &g.view, 0)) };
    let unwind = |child: Option<Boxed<'t>>, name: &str| -> Boxed<'t> {
        let source = UnwindSource::Parameter(name.into());
        Box::new(ApplyUnwind::new(GEN, child, source, params, 1))
    };
    let copy = |from: usize| -> Vec<(usize, ProjectFn<'t>)> {
        vec![(
            3,
            Box::new(move |frame: &Frame| Ok(frame.get(from).clone())),
        )]
    };
    let (input, out): (Boxed<'t>, usize) = match tree {
        Tree::Leading => (
            Box::new(Project::new(TOP, unwind(None, "rows"), copy(1))),
            3,
        ),
        Tree::Child => (unwind(Some(scan()), "pair"), 1),
        Tree::Bridge => {
            let items = unwind(None, if fan == 1 { "rows" } else { "pair" });
            let inner = ApplySeek::new(MID, items, 2, seek(g, fan), None);
            (
                Box::new(ApplySeek::new(TOP, Box::new(inner), 3, seek(g, 1), None)),
                3,
            )
        }
        Tree::Filtered => {
            let checked = Box::new(Checkpointed {
                input: Some(scan()),
            });
            let filter = Filter::new(MID, checked, Box::new(|_: &Frame| Ok(true)));
            (Box::new(Project::new(TOP, Box::new(filter), copy(0))), 3)
        }
        Tree::Expanded => {
            let out = Direction::Outgoing;
            let expand: Boxed<'t> = Box::new(Expand::new(MID, scan(), &g.topo, 0, 1, 2, out, None));
            let checked = Box::new(Checkpointed {
                input: Some(expand),
            });
            (Box::new(Eager::new(TOP, checked)), 1)
        }
        Tree::Scanned => (scan(), 0),
        Tree::Buffered => (Box::new(Eager::new(TOP, scan())), 0),
    };
    MaterializeResults::from_product(MAT, input, &g.view, g.db, vec![out], Frame::new(4, 8))
}

/// Drives `mat` with `drive_chunked` in chunks of one row, holding every delivered batch (so its
/// `OutputChannel` charge stays in use); returns `in_use()` at each delivery and the terminal, with
/// the batches dropped.
fn run(mat: Mat<'_>, ctx: &ExecCtx<'_, CollectProfile>) -> (Vec<usize>, Result<(), TraverseError>) {
    let mut batches = Vec::new();
    let mut in_use = Vec::new();
    let end = mat.drive_chunked(ctx, NonZeroUsize::MIN, |batch| {
        assert_eq!(batch.rows().len(), 1);
        in_use.push(ctx.governor.in_use());
        batches.push(batch);
    });
    (in_use, end)
}

/// Every owner the trees charge is back at zero and no cursor is left open.
fn assert_baseline(gov: &MemoryGovernor, cursors: usize) {
    use MemoryOwner::{EagerFrontier, OutputChannel, Query, Unwind};
    for owner in [Query, EagerFrontier, Unwind, OutputChannel] {
        assert_eq!(gov.in_use_by(owner), 0, "{owner:?}");
    }
    assert_eq!((gov.in_use(), live_cursors()), (0, cursors));
}

/// Drives `tree` under `max_rows` and a governor of `cap` bytes, then asserts the baseline; returns
/// the profile, `in_use()` at each delivery and the terminal.
fn capped(
    tree: Tree,
    g: &Graph,
    fan: usize,
    max_rows: u64,
    cap: usize,
) -> (CollectProfile, Vec<usize>, Result<(), TraverseError>) {
    let params = params();
    let gov = MemoryGovernor::new(cap);
    let profile = CollectProfile::new(5);
    let caps = Caps {
        max_rows,
        ..Caps::default()
    };
    let cursors = live_cursors();
    let (in_use, end) = run(
        build(tree, g, &params, fan),
        &ExecCtx::new(&profile, &gov, caps),
    );
    assert_baseline(&gov, cursors);
    (profile, in_use, end)
}

/// Asserts `end` is `Cap("max_rows")` when `refused`, else success.
fn assert_capped(end: &Result<(), TraverseError>, refused: bool) {
    if refused {
        assert_err(end, &TraverseError::Cap("max_rows"));
    } else {
        assert!(end.is_ok(), "{end:?}");
    }
}

#[test]
fn pre_armed_terminals_stop_before_the_first_pull() {
    let _reset = ResetGuard::new();
    over_graph("control-pre-armed", 4, |g| {
        let params = params();
        for tree in TREES {
            let gov = MemoryGovernor::new(1 << 20);
            let profile = CollectProfile::new(5);
            for (ctx, want) in stopped(&profile, &gov) {
                let calls = arm(None, 0, &CancellationToken::new());
                let cursors = live_cursors();
                let (in_use, end) = run(build(tree, g, &params, 1), &ctx);
                assert_err(&end, &want);
                assert_eq!((in_use.len(), calls.get()), (0, 0), "{tree:?}");
                for id in [SCAN, GEN, MID, TOP, MAT] {
                    assert_eq!(profile.rows_for(id), 0, "{tree:?}: nothing pulled");
                }
                assert_eq!(profile.work_for(SCAN), 0, "the scan never opened");
                assert_baseline(&gov, cursors);
            }
        }
    });
}

/// Armed at checkpoint `k`: the batches delivered, and the operator at the tree's bottom with the
/// rows it yielded before the trip.
fn expected(tree: Tree, k: usize) -> (usize, OpId, usize) {
    match tree {
        Tree::Leading => (k - 1, GEN, k - 1),
        Tree::Child => (k - 1, SCAN, k.div_ceil(2)),
        Tree::Bridge => (0, GEN, k - 1),
        Tree::Filtered => (k - 1, SCAN, k),
        Tree::Expanded => (0, SCAN, k),
        Tree::Scanned | Tree::Buffered => unreachable!("{tree:?} has no checkpoint"),
    }
}

#[test]
fn armed_terminals_stop_at_their_own_checkpoint() {
    over_graph("control-armed", 4, |g| {
        let params = params();
        let trips = [
            (Arm::Cancel, TraverseError::Cancelled),
            (Arm::Deadline, TraverseError::DeadlineExceeded),
            (Arm::Both, TraverseError::Cancelled),
        ];
        for tree in TREES {
            for k in [1, 3] {
                for (trip, want) in &trips {
                    let _reset = ResetGuard::new();
                    let gov = MemoryGovernor::new(1 << 20);
                    let profile = CollectProfile::new(5);
                    let token = CancellationToken::new();
                    let ctx = ExecCtx::new(&profile, &gov, Caps::default())
                        .with_cancel(token.clone())
                        .with_deadline(Deadline::after(Duration::from_secs(3600)));
                    let calls = arm(Some(*trip), k, &token);
                    let cursors = live_cursors();
                    let (in_use, end) = run(build(tree, g, &params, 1), &ctx);
                    assert_err(&end, want);
                    let (delivered, bottom, rows) = expected(tree, k);
                    let got = (in_use.len(), profile.rows_for(MAT), calls.get());
                    assert_eq!(got, (delivered, delivered as u64, k), "{tree:?} at {k}");
                    assert_eq!(
                        profile.rows_for(bottom),
                        rows as u64,
                        "no pull after the trip"
                    );
                    if let Tree::Bridge = tree {
                        let work = (profile.work_for(MID), profile.work_for(TOP));
                        assert_eq!(work, (k as u64 - 1, 0), "seeks before the trip only");
                    }
                    if let Tree::Expanded = tree {
                        assert_eq!(
                            profile.rows_for(MID),
                            k as u64,
                            "one expansion per checkpoint"
                        );
                    }
                    assert_baseline(&gov, cursors);
                }
            }
        }
    });
}

#[test]
fn the_generator_refuses_the_row_past_max_rows() {
    let _reset = ResetGuard::new();
    over_graph("control-cap-unwind", 4, |g| {
        // (tree, max_rows, refused, rows generated and delivered, rows scanned)
        for (tree, max_rows, refused, rows, scanned) in [
            (Tree::Leading, 4, false, 4, 0),
            (Tree::Leading, 3, true, 3, 0),
            (Tree::Child, 8, false, 8, 4),
            (Tree::Child, 3, true, 3, 2),
        ] {
            let (profile, in_use, end) = capped(tree, g, 1, max_rows, 1 << 20);
            assert_capped(&end, refused);
            let got = (profile.rows_for(GEN), profile.rows_for(MAT), in_use.len());
            assert_eq!(
                got,
                (rows, rows, rows as usize),
                "{tree:?} under {max_rows}"
            );
            assert_eq!(profile.rows_for(SCAN), scanned);
        }
    });
}

#[test]
fn over_the_bridge_the_first_operator_past_max_rows_refuses() {
    let _reset = ResetGuard::new();
    over_graph("control-cap-bridge", 4, |g| {
        // (inner fan-out, max_rows, refused, items generated, inner seek candidates, delivered)
        for (fan, max_rows, refused, items, candidates, delivered) in [
            (1, 4, false, 4, 4, 4),
            (1, 3, true, 3, 3, 0),
            (2, 4, false, 2, 4, 4),
            (2, 3, true, 2, 4, 0),
        ] {
            let (profile, in_use, end) = capped(Tree::Bridge, g, fan, max_rows, 1 << 20);
            assert_capped(&end, refused);
            let got = (profile.rows_for(GEN), profile.work_for(MID));
            assert_eq!(got, (items, candidates), "fan {fan} under {max_rows}");
            let out = (
                profile.rows_for(MID),
                profile.work_for(TOP),
                profile.rows_for(MAT),
            );
            assert_eq!(
                out,
                (delivered, delivered, delivered),
                "a refusal emits nothing"
            );
            assert_eq!(in_use.len(), delivered as usize);
        }
    });
}

#[test]
fn the_materializer_refuses_the_row_past_max_rows_before_charging_it() {
    let _reset = ResetGuard::new();
    over_graph("control-cap-materialize", 4, |g| {
        let (profile, in_use, end) = capped(Tree::Scanned, g, 1, 4, 1 << 20);
        assert_capped(&end, false);
        assert_eq!((profile.rows_for(MAT), in_use.len()), (4, 4));

        // The scan's charge and three held batches fill the governor: charging row 4 would be a
        // `Resource` refusal, so `Cap` proves it was refused first.
        let room = in_use[2];
        let (profile, capped_in_use, end) = capped(Tree::Scanned, g, 1, 3, room);
        assert_capped(&end, true);
        assert_eq!(capped_in_use, in_use[..3]);
        assert_eq!((profile.rows_for(MAT), profile.rows_for(SCAN)), (3, 4));
    });
}

#[test]
fn eager_refuses_the_row_past_max_rows_before_measuring_it() {
    let _reset = ResetGuard::new();
    over_graph("control-cap-eager", 4, |g| {
        let (profile, in_use, end) = capped(Tree::Buffered, g, 1, 4, 1 << 20);
        assert_capped(&end, false);
        assert_eq!((profile.rows_for(TOP), in_use.len()), (4, 4));

        // Room for the scan's cursor and exactly three buffered rows.
        let probe = MemoryGovernor::new(1 << 20);
        let scan = cursor::all_nodes(&g.view, Some(&probe)).expect("open");
        let mut frame = Frame::new(4, 8);
        frame.set_slot(0, EvalCell::NodeRef(g.nodes[0]));
        let room = probe.in_use() + 3 * frame.measured_bytes().expect("measure");
        drop(scan);
        let (profile, in_use, end) = capped(Tree::Buffered, g, 1, 3, room);
        assert_capped(&end, true);
        let got = (profile.rows_for(TOP), profile.rows_for(MAT), in_use.len());
        assert_eq!(got, (0, 0, 0));
        assert_eq!(profile.rows_for(SCAN), 4);
    });
}

// ---- Write part (V6a-2, V6a-3) -----------------------------------------------------------------

const INJECTED: TraverseError = TraverseError::NotAPropertyValue("an injected create failure");

/// A fresh database holding three nodes to reuse as relationship endpoints.
fn write_db(tag: &str, limits: WriteLimits) -> (TemporaryCleanupAuthority, Owned, Vec<NodeId>) {
    let (authority, owned) = fresh(tag, limits);
    let db = owned.handle();
    let ends = (0..3)
        .map(|_| db.create_node(Vec::new(), PropMap::new()).expect("node"))
        .collect();
    (authority, owned, ends)
}

/// Row `i`: `Int(i)` in slot 0, and the endpoints `ends[i % len]`, `ends[(i + 1) % len]` in slots
/// 1 and 2.
fn rows(n: usize, ends: &[NodeId]) -> Vec<Vec<EvalCell>> {
    let end = |i: usize| EvalCell::NodeRef(ends[i % ends.len()]);
    (0..n)
        .map(|i| vec![EvalCell::Value(Value::Int(i as i64)), end(i), end(i + 1)])
        .collect()
}

fn key(i: usize) -> PropMap {
    PropMap::from([(PropKeyId(0), Value::Int(i as i64))])
}

fn key_from(slot: usize) -> Vec<(PropKeyId, ProjectFn<'static>)> {
    vec![(
        PropKeyId(0),
        Box::new(move |frame| Ok(frame.get(slot).clone())),
    )]
}

/// `CREATE (:L {k: <slot 0>})`, bound into slot 3.
fn one_node() -> Vec<CreateNodeSpec<'static>> {
    vec![CreateNodeSpec {
        slot: 3,
        labels: vec![LabelId(1)],
        props: key_from(0),
    }]
}

/// `(<slot 1>)-[:R {k: <slot 0>}]->(<slot 2>)`.
fn edge(edge_slot: Option<usize>) -> CreateEdgeSpec<'static> {
    CreateEdgeSpec {
        from_slot: 1,
        to_slot: 2,
        edge_slot,
        rel_type: RelTypeId(1),
        props: key_from(0),
    }
}

/// The dispatch table's shapes; only 0 and 1 are batchable.
fn shape(k: usize) -> (Vec<CreateNodeSpec<'static>>, Vec<CreateEdgeSpec<'static>>) {
    let mut two = one_node();
    two.push(CreateNodeSpec {
        slot: 2,
        labels: Vec::new(),
        props: Vec::new(),
    });
    match k {
        0 => (one_node(), Vec::new()),
        1 => (Vec::new(), vec![edge(None), edge(None)]),
        2 => (two, Vec::new()),
        3 => (Vec::new(), vec![edge(Some(3))]),
        4 => (Vec::new(), vec![edge(None), edge(Some(3))]),
        5 => (one_node(), vec![edge(None)]),
        _ => (Vec::new(), Vec::new()),
    }
}

/// A context with a never-fired token and/or a far deadline attached, or neither.
fn control(gov: &MemoryGovernor, token: bool, deadline: bool) -> ExecCtx<'_, NoProfile> {
    let mut ctx = ExecCtx::new(&NoProfile, gov, Caps::default());
    if token {
        ctx = ctx.with_cancel(CancellationToken::new());
    }
    if deadline {
        ctx = ctx.with_deadline(Deadline::after(Duration::from_secs(3600)));
    }
    ctx
}

type Created = (Vec<Vec<EvalCell>>, Result<(), TraverseError>, Rc<Probed>);

/// Drives a `Create` over `rows`: each yielded row's four slots, the terminal, and the input's
/// pulls.
fn create_over<'t>(
    write: &'t WriteTxn<'t>,
    rows: Vec<Vec<EvalCell>>,
    nodes: Vec<CreateNodeSpec<'t>>,
    edges: Vec<CreateEdgeSpec<'t>>,
    ctx: &ExecCtx<'_, NoProfile>,
) -> Created {
    let (probe, seen) = Probe::new(rows, Trip::Never);
    let mut op = Create::new(OpId(1), Box::new(probe), nodes, edges, write);
    let mut frame = Frame::new(4, 0);
    let mut bound = Vec::new();
    loop {
        match op.next(&mut frame, ctx) {
            Ok(true) => bound.push((0..4).map(|i| frame.get(i).clone()).collect()),
            Ok(false) => return (bound, Ok(()), seen),
            Err(error) => return (bound, Err(error), seen),
        }
    }
}

/// Each committed node's labels and properties, in id order.
fn nodes_state(db: &Database) -> Vec<String> {
    let node = |id| db.node(id).expect("read").expect("present");
    node_ids(db)
        .into_iter()
        .map(|id| format!("{:?}", (node(id).labels, node(id).props)))
        .collect()
}

/// Each committed relationship out of `ends` (endpoints, type, properties), sorted.
fn edges_state(db: &Database, ends: &[NodeId]) -> Vec<String> {
    let mut all: Vec<String> = ends
        .iter()
        .flat_map(|&n| db.out_neighbors(n).expect("out"))
        .map(|(id, _, _)| {
            let e = db.edge(id).expect("read").expect("present");
            format!("{:?}", (e.src, e.dst, e.ty, e.props))
        })
        .collect();
    all.sort();
    all
}

#[test]
fn batched_create_matches_streaming_across_chunk_boundaries() {
    // 4096 + 4096 + 808: two full chunks and a partial one.
    const N: usize = 9000;
    let gov = MemoryGovernor::new(1 << 30);
    let mut runs = Vec::new();
    for streaming in [false, true] {
        let (authority, owned, ends) = write_db("create-parity", WriteLimits::default());
        let write = owned.handle().begin_write().expect("write");
        let ctx = control(&gov, streaming, false);
        let (bound, end, seen) = create_over(&write, rows(N, &ends), one_node(), Vec::new(), &ctx);
        end.expect("drive");
        assert_eq!(seen.pulls.get(), N + 1);
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        let persisted: Vec<EvalCell> = node_ids(db)[ends.len()..]
            .iter()
            .map(|&id| EvalCell::NodeRef(id))
            .collect();
        let created: Vec<&EvalCell> = bound.iter().map(|row| &row[3]).collect();
        assert!(
            format!("{persisted:?}") == format!("{created:?}"),
            "persisted in yielded order"
        );
        runs.push((format!("{bound:?}"), nodes_state(db)));
    }
    assert!(runs[0] == runs[1], "the same rows, ids and persisted state");
    let want: Vec<String> = (0..N)
        .map(|i| format!("{:?}", (vec![LabelId(1)], key(i))))
        .collect();
    assert!(runs[0].1[3..] == want[..], "each key once, in row order");
}

#[test]
fn batched_edges_match_streaming() {
    const N: usize = 9000;
    let gov = MemoryGovernor::new(1 << 30);
    let mut yielded = Vec::new();
    for streaming in [false, true] {
        let (authority, owned, ends) = write_db("create-edge-parity", WriteLimits::default());
        let write = owned.handle().begin_write().expect("write");
        let ctx = control(&gov, streaming, false);
        let (bound, end, _) =
            create_over(&write, rows(N, &ends), Vec::new(), vec![edge(None)], &ctx);
        assert!(end.is_ok() && bound.len() == N, "{end:?}");
        yielded.push(format!("{bound:?}"));
        write.commit().expect("commit");
        let owned = reopen(&authority, owned);
        let mut want: Vec<String> = (0..N)
            .map(|i| {
                format!(
                    "{:?}",
                    (ends[i % 3], ends[(i + 1) % 3], RelTypeId(1), key(i))
                )
            })
            .collect();
        want.sort();
        assert!(
            edges_state(owned.handle(), &ends) == want,
            "each relationship once, with its own row's key (streaming: {streaming})"
        );
    }
    assert!(yielded[0] == yielded[1], "the same rows on both paths");
}

#[test]
fn a_controlled_drive_or_an_unbatchable_shape_streams() {
    assert_eq!(CHUNK_ROWS, 4096);
    let (_authority, owned, ends) = write_db("create-dispatch", WriteLimits::default());
    let gov = MemoryGovernor::new(1 << 30);
    for k in 0..7 {
        let (nodes, edges) = shape(k);
        assert_eq!(shape_is_batchable(&nodes, &edges), k < 2, "shape {k}");
        for (token, deadline) in [(false, false), (true, false), (false, true), (true, true)] {
            let ctx = control(&gov, token, deadline);
            // A batched first pull fills a whole chunk, or reaches the end of a shorter input.
            for (n, batched_pulls) in [(5000, 4096), (10, 11)] {
                let write = owned.handle().begin_write().expect("write");
                let (probe, seen) = Probe::new(rows(n, &ends), Trip::Never);
                let (nodes, edges) = shape(k);
                let mut op = Create::new(OpId(1), Box::new(probe), nodes, edges, &write);
                assert!(op.next(&mut Frame::new(4, 0), &ctx).expect("a row"));
                let batched = k < 2 && !token && !deadline;
                assert_eq!(
                    seen.pulls.get(),
                    if batched { batched_pulls } else { 1 },
                    "shape {k}, token {token}, deadline {deadline}, {n} rows"
                );
            }
        }
    }
}

#[test]
fn the_chunk_is_charged_to_the_eager_frontier() {
    use MemoryOwner::{EagerFrontier, Query};
    let (authority, owned, ends) = write_db("create-chunk", WriteLimits::default());
    // Every row has the same charge: its frame, and one `Int` property entry until storage takes it.
    let mut frame = Frame::new(4, 0);
    for (slot, cell) in rows(1, &ends).remove(0).into_iter().enumerate() {
        frame.set_slot(slot, cell);
    }
    let row = frame.measured_bytes().expect("measure") + crate::create::ONE_WRITE_ROW;
    let per = row + size_of::<PropKeyId>() + size_of::<Value>();

    let gov = MemoryGovernor::new(1 << 30);
    let ctx = control(&gov, false, false);
    let at_eval = Rc::new(RefCell::new(Vec::new()));
    let (log, g) = (Rc::clone(&at_eval), gov.clone());
    let logged: ProjectFn<'static> = Box::new(move |frame| {
        let held = (g.in_use_by(Query), g.in_use_by(EagerFrontier));
        log.borrow_mut().push(held);
        Ok(frame.get(0).clone())
    });
    let mut nodes = one_node();
    nodes[0].props = vec![(PropKeyId(0), logged)];
    let write = owned.handle().begin_write().expect("write");
    let (probe, seen) = Probe::new(rows(10, &ends), Trip::Never);
    let mut op = Create::new(OpId(1), Box::new(probe), nodes, Vec::new(), &write);
    for emitted in 1..=10 {
        assert!(op.next(&mut frame, &ctx).expect("a row"));
        let held = (gov.in_use_by(Query), gov.in_use_by(EagerFrontier));
        assert_eq!(held, (0, row * (11 - emitted)), "released at the next pull");
    }
    let charged: Vec<_> = (0..10).map(|k| (0, per * k)).collect();
    assert_eq!(
        *at_eval.borrow(),
        charged,
        "each row charged after it is evaluated"
    );
    assert!(seen.charged.borrow().iter().all(|&query| query == 0));
    assert!(!op.next(&mut frame, &ctx).expect("the end"));
    assert_eq!(gov.in_use(), 0);
    drop(op);

    let (probe, _) = Probe::new(rows(10, &ends), Trip::Never);
    let mut op = Create::new(OpId(1), Box::new(probe), one_node(), Vec::new(), &write);
    for _ in 0..3 {
        assert!(op.next(&mut frame, &ctx).expect("a row"));
    }
    assert_eq!(gov.in_use_by(EagerFrontier), row * 8);
    drop(op);
    assert_eq!(gov.in_use(), 0, "dropped mid-chunk");
    write.rollback();

    // One byte short of the second row: refused before anything of the chunk is staged.
    let tight = MemoryGovernor::new(2 * per - 1);
    let ctx = control(&tight, false, false);
    let write = owned.handle().begin_write().expect("write");
    let (probe, seen) = Probe::new(rows(10, &ends), Trip::Never);
    let mut op = Create::new(OpId(1), Box::new(probe), one_node(), Vec::new(), &write);
    let refusal = refused_by(EagerFrontier, per, 2 * per - 1);
    assert_err(&op.next(&mut frame, &ctx), &refusal);
    assert!(!op.next(&mut frame, &ctx).expect("fused"));
    assert_eq!((seen.pulls.get(), tight.in_use()), (2, 0));
    drop(op);
    write.commit().expect("not poisoned");
    let owned = reopen(&authority, owned);
    assert_eq!(
        node_ids(owned.handle()),
        ends,
        "nothing of the chunk staged"
    );
}

#[test]
fn batched_errors_are_mapped_and_raised_before_ingest() {
    let limits = WriteLimits {
        max_write_mutations: 2,
        ..WriteLimits::default()
    };
    let (_authority, owned, ends) = write_db("create-batched-too-large", limits);
    let gov = MemoryGovernor::new(1 << 30);
    let ctx = control(&gov, false, false);
    // `Batch::create_node`, then `Batch::create_edge`.
    for k in [0, 1] {
        let write = owned.handle().begin_write().expect("write");
        let (nodes, edges) = shape(k);
        let (bound, end, _) = create_over(&write, rows(3, &ends), nodes, edges, &ctx);
        assert!(bound.is_empty());
        assert!(
            matches!(&end, Err(TraverseError::WriteTooLarge(r)) if r.contains("mutations ")),
            "{end:?}"
        );
        assert!(write.is_poisoned());
    }
    // An input that ends at a chunk boundary (here, at once) stages nothing, so a transaction
    // poisoned elsewhere is not touched: the end is clean, as on the streaming path.
    let write = owned.handle().begin_write().expect("write");
    let labelled = write.create_node(vec![LabelId(1)], PropMap::new());
    assert!(labelled.is_err() && write.is_poisoned());
    let (bound, end, seen) = create_over(&write, Vec::new(), one_node(), Vec::new(), &ctx);
    assert!(
        bound.is_empty() && end.is_ok() && seen.pulls.get() == 1,
        "{end:?}"
    );
    drop(write);

    let (authority, owned, ends) = write_db("create-batched-refused", WriteLimits::default());
    // A batched relationship whose endpoint slot holds no node, on row 2 of the chunk.
    let write = owned.handle().begin_write().expect("write");
    let mut bad = rows(3, &ends);
    bad[1][1] = EvalCell::Value(Value::Int(1));
    let (probe, seen) = Probe::new(bad, Trip::Never);
    let mut op = Create::new(
        OpId(1),
        Box::new(probe),
        Vec::new(),
        vec![edge(None)],
        &write,
    );
    let mut frame = Frame::new(4, 0);
    assert_err(&op.next(&mut frame, &ctx), &TraverseError::SlotNotNode(1));
    assert!(!op.next(&mut frame, &ctx).expect("fused"));
    assert_eq!((seen.pulls.get(), gov.in_use()), (2, 0));
    drop(op);
    assert!(!write.is_poisoned());
    write.commit().expect("commit");
    assert!(
        edges_state(owned.handle(), &ends).is_empty(),
        "row 1 was evaluated, never staged"
    );

    let write = owned.handle().begin_write().expect("write");
    let evaluated = Rc::new(Cell::new(0));
    let (count, w) = (Rc::clone(&evaluated), &write);
    // Row 4100 (the fourth of chunk 2) stores a node. Interning is refused (`BulkIngestActive`)
    // while an `ingest` is active, so every evaluation happens outside one.
    let refuse: ProjectFn<'_> = Box::new(move |frame| {
        w.intern_label("Evaluated").expect("outside ingest");
        count.set(count.get() + 1);
        let i = if count.get() == 4100 { 1 } else { 0 };
        Ok(frame.get(i).clone())
    });
    let nodes = vec![CreateNodeSpec {
        slot: 3,
        labels: vec![LabelId(1)],
        props: vec![(PropKeyId(0), refuse)],
    }];
    let ctx = control(&gov, false, false);
    let (bound, end, _) = create_over(&write, rows(4200, &ends), nodes, Vec::new(), &ctx);
    assert_eq!((bound.len(), evaluated.get()), (4096, 4100));
    assert_err(&end, &TraverseError::NotAPropertyValue("a node"));
    assert!(!write.is_poisoned());
    write.commit().expect("the staged prefix commits");
    let owned = reopen(&authority, owned);
    assert_eq!(
        node_ids(owned.handle()).len(),
        ends.len() + 4096,
        "chunk 2 was never ingested"
    );
}

/// Arms the countdown at `after` and drives a single-node `Create` over `n` rows twice on one
/// database, rolled back and then committed: each drive yields `yielded` rows, then fails with a
/// `TypeError` after staging row `after + 1`, which only the commit makes durable.
fn injected(tag: &str, streaming: bool, n: usize, after: usize, yielded: usize) {
    let _reset = ResetGuard::new();
    let (authority, mut owned, ends) = write_db(tag, WriteLimits::default());
    let gov = MemoryGovernor::new(1 << 30);
    let ctx = control(&gov, streaming, false);
    for commit in [false, true] {
        set_create_failure_after_successes(Some(after));
        let write = owned.handle().begin_write().expect("write");
        let (bound, end, _) = create_over(&write, rows(n, &ends), one_node(), Vec::new(), &ctx);
        assert_eq!(bound.len(), yielded, "{tag}: after {after}");
        assert_err(&end, &INJECTED);
        assert_eq!(end.map_err(|e| e.code()), Err(ErrorCode::TypeError));
        assert!(!write.is_poisoned());
        if commit {
            write.commit().expect("commit");
        } else {
            write.rollback();
        }
        owned = reopen(&authority, owned);
        let staged = if commit { after + 1 } else { 0 };
        assert_eq!(node_ids(owned.handle()).len(), ends.len() + staged, "{tag}");
    }
}

#[test]
fn an_injected_failure_streams_after_staging() {
    for after in 0..3 {
        injected(&format!("create-inject-{after}"), true, 3, after, after);
    }
    injected("create-inject-batched", false, 3, 1, 0);
}

#[test]
fn an_injected_failure_crosses_the_chunk_boundary() {
    // Row 4096 is the last of chunk 1, so nothing is yielded; row 4097 is the first of chunk 2.
    injected("create-inject-4096", false, 4100, 4095, 0);
    injected("create-inject-4097", false, 4100, 4096, 4096);
}

#[test]
fn the_failure_countdown_is_per_thread_sticky_and_reset() {
    let _reset = ResetGuard::new();
    set_create_failure_after_successes(Some(2));
    let due: Vec<bool> = (0..4).map(|_| create_failure_due()).collect();
    assert_eq!(due, [false, false, true, true], "sticky once due");
    set_create_failure_after_successes(None);
    assert!(!create_failure_due());
    {
        let _guard = ResetGuard::new();
        set_create_failure_after_successes(Some(0));
    }
    assert!(!create_failure_due(), "a dropped guard disarms");
    let unwound = catch_unwind(|| {
        let _guard = ResetGuard::new();
        set_create_failure_after_successes(Some(0));
        panic!("armed");
    });
    assert_panicked_with(unwound, "armed");
    assert!(!create_failure_due(), "disarmed during the unwind");

    let (authority, owned, ends) = write_db("create-inject-shared", WriteLimits::default());
    let gov = MemoryGovernor::new(1 << 30);
    let ctx = control(&gov, true, false);
    let write = owned.handle().begin_write().expect("write");
    // Counted across operators: the consumer's statement sequence builds one `Create` per item.
    set_create_failure_after_successes(Some(1));
    let (first, end, _) = create_over(&write, rows(1, &ends), one_node(), Vec::new(), &ctx);
    assert!(first.len() == 1 && end.is_ok(), "{end:?}");
    let (second, end, _) = create_over(&write, rows(1, &ends), one_node(), Vec::new(), &ctx);
    assert!(second.is_empty());
    assert_err(&end, &INJECTED);
    // A row creating two nodes and a relationship counts once: all three staged, then one failure.
    set_create_failure_after_successes(Some(0));
    let (bound, end, seen) =
        create_over(&write, rows(2, &ends), shape(2).0, vec![edge(None)], &ctx);
    assert!(bound.is_empty() && seen.pulls.get() == 1);
    assert_err(&end, &INJECTED);
    write.commit().expect("commit");
    let owned = reopen(&authority, owned);
    let db = owned.handle();
    assert_eq!(node_ids(db).len(), ends.len() + 2 + 2);
    assert_eq!(edges_state(db, &ends).len(), 1);
}

// ---- Write-frontier terminals, rollback and reopen (V6a-4) -------------------------------------

/// When a write drive is stopped.
#[derive(Clone, Copy)]
enum Stop {
    /// The token is already cancelled and/or the deadline already passed.
    Pre(Arm),
    /// The hook trips at checkpoint `k`.
    At(Arm, usize),
    /// The last row's own property expression trips while that row is evaluated.
    Last(Arm),
    /// No control attached at all, so a batchable shape batches.
    Free,
}

/// The error a trip reports: cancel wins over the deadline.
fn reported(trip: Arm) -> String {
    let error = match trip {
        Arm::Cancel | Arm::Both => TraverseError::Cancelled,
        Arm::Deadline => TraverseError::DeadlineExceeded,
    };
    format!("{:?}", Err::<(), _>(error))
}

fn fire(trip: Arm, token: &CancellationToken) {
    if matches!(trip, Arm::Cancel | Arm::Both) {
        token.cancel();
    }
    if matches!(trip, Arm::Deadline | Arm::Both) {
        set_deadline_forced(true);
    }
}

/// Except under `Free`, a token and a deadline are attached (so the drive streams, D-5); `Pre`
/// arms them before the drive.
fn stop_ctx<'a>(
    gov: &'a MemoryGovernor,
    stop: Stop,
    token: &CancellationToken,
) -> ExecCtx<'a, NoProfile> {
    let ctx = ExecCtx::new(&NoProfile, gov, Caps::default());
    let mut deadline = Deadline::after(Duration::from_secs(3600));
    match stop {
        Stop::Free => return ctx,
        Stop::Pre(trip) => {
            if matches!(trip, Arm::Cancel | Arm::Both) {
                token.cancel();
            }
            if matches!(trip, Arm::Deadline | Arm::Both) {
                deadline = Deadline::after(Duration::ZERO);
            }
        }
        Stop::At(..) | Stop::Last(_) => {}
    }
    ctx.with_cancel(token.clone()).with_deadline(deadline)
}

/// `CREATE (:L {k: <slot 0>})` into slot 3; with `wide`, also a node into slot 2 and an unnamed
/// relationship from slot 1 to it (two nodes and one relationship per row). Under `Last`, the key
/// of row `n - 1` fires the trip before it is returned.
fn tripping(
    n: usize,
    stop: Stop,
    token: &CancellationToken,
    wide: bool,
) -> (Vec<CreateNodeSpec<'static>>, Vec<CreateEdgeSpec<'static>>) {
    let token = token.clone();
    let key: ProjectFn<'static> = Box::new(move |frame| {
        let cell = frame.get(0).clone();
        if let (Stop::Last(trip), EvalCell::Value(Value::Int(i))) = (stop, &cell) {
            if *i as usize == n - 1 {
                fire(trip, &token);
            }
        }
        Ok(cell)
    });
    let mut nodes = one_node();
    nodes[0].props = vec![(PropKeyId(0), key)];
    if !wide {
        return (nodes, Vec::new());
    }
    let (wide_nodes, _) = shape(2);
    nodes.extend(wide_nodes.into_iter().skip(1));
    (nodes, vec![edge(None)])
}

/// What one write drive did; both twins must agree on it.
#[derive(Debug, PartialEq)]
struct Ended {
    end: String,
    /// The caller's own control check after the drive.
    after: String,
    calls: usize,
    /// The input's pulls after the first top-level `next`, and in all.
    first: usize,
    pulls: usize,
    yielded: usize,
}

/// Drives `n` rows on two fresh databases, the first rolled back and the second committed, and
/// reopens both. `frontier` puts `Create` between two `Eager`s, as the consumer compiles it; else
/// it runs bare over the input. After an error the drive is fused (no pull, no hook call) and the
/// governor is back at 0. Returns what the drive did and the (nodes, relationships) the commit made
/// durable; the rolled-back twin holds none.
fn case(tag: &str, frontier: bool, wide: bool, n: usize, stop: Stop) -> (Ended, (usize, usize)) {
    let mut runs = Vec::new();
    let mut durable = (0, 0);
    for commit in [false, true] {
        let _reset = ResetGuard::new();
        let (authority, owned, ends) = write_db(&format!("{tag}-{commit}"), WriteLimits::default());
        let gov = MemoryGovernor::new(1 << 30);
        let token = CancellationToken::new();
        let ctx = stop_ctx(&gov, stop, &token);
        let calls = match stop {
            Stop::At(trip, k) => arm(Some(trip), k, &token),
            _ => arm(None, 0, &token),
        };
        let write = owned.handle().begin_write().expect("write");
        let (nodes, edges) = tripping(n, stop, &token, wide);
        let (probe, seen) = Probe::new(rows(n, &ends), Trip::Never);
        let mut input: Box<dyn Operator<NoProfile>> = Box::new(probe);
        if frontier {
            input = Box::new(Eager::new(OpId(0), input));
        }
        let mut op: Box<dyn Operator<NoProfile> + '_> =
            Box::new(Create::new(OpId(1), input, nodes, edges, &write));
        if frontier {
            op = Box::new(Eager::new(OpId(2), op));
        }
        let mut frame = Frame::new(4, 0);
        let (mut yielded, mut first) = (0, None);
        let end = loop {
            let step = op.next(&mut frame, &ctx);
            first.get_or_insert(seen.pulls.get());
            match step {
                Ok(true) => yielded += 1,
                Ok(false) => break Ok(()),
                Err(error) => break Err(error),
            }
        };
        if end.is_err() {
            let (pulls, hooked) = (seen.pulls.get(), calls.get());
            assert!(!op.next(&mut frame, &ctx).expect("fused"));
            assert_eq!((seen.pulls.get(), calls.get()), (pulls, hooked), "{tag}");
        }
        assert_eq!(gov.in_use(), 0, "{tag}: released");
        drop(op);
        runs.push(Ended {
            end: format!("{end:?}"),
            after: format!("{:?}", ctx.check_control()),
            calls: calls.get(),
            first: first.unwrap_or(0),
            pulls: seen.pulls.get(),
            yielded,
        });
        if commit {
            write.commit().expect("the staged prefix commits");
        } else {
            write.rollback();
        }
        let owned = reopen(&authority, owned);
        let db = owned.handle();
        let got = (
            node_ids(db).len() - ends.len(),
            edges_state(db, &ends).len(),
        );
        if commit {
            durable = got;
        } else {
            assert_eq!(got, (0, 0), "{tag}: the rollback leaves the baseline");
        }
    }
    let committed = runs.pop().expect("two twins");
    assert_eq!(runs[0], committed, "{tag}: the twins agree");
    (committed, durable)
}

/// The (nodes, relationships) `rows` rows create.
fn entities(rows: usize, wide: bool) -> (usize, usize) {
    if wide {
        (2 * rows, rows)
    } else {
        (rows, 0)
    }
}

const ARMS: [Arm; 3] = [Arm::Cancel, Arm::Deadline, Arm::Both];
const OK: &str = "Ok(())";

#[test]
fn pre_armed_write_terminals_stage_nothing() {
    for trip in ARMS {
        for frontier in [false, true] {
            for wide in [false, true] {
                let tag = format!("create-pre-{frontier}-{wide}");
                let (ended, durable) = case(&tag, frontier, wide, 5, Stop::Pre(trip));
                assert_eq!(ended.end, reported(trip), "{tag}");
                // The input `Eager` checks before its first pull; bare, `Create`'s own checkpoint.
                let stopped_at = usize::from(!frontier);
                let got = (ended.calls, ended.pulls, ended.yielded, durable);
                assert_eq!(got, (stopped_at, stopped_at, 0, (0, 0)), "{tag}");
            }
        }
    }
    // Positive controls: uncontrolled (batched where batchable) and controlled but never tripped.
    for stop in [Stop::Free, Stop::At(Arm::Both, usize::MAX)] {
        for frontier in [false, true] {
            for wide in [false, true] {
                let tag = format!("create-free-{frontier}-{wide}");
                let (ended, durable) = case(&tag, frontier, wide, 5, stop);
                assert_eq!((ended.end.as_str(), ended.after.as_str()), (OK, OK));
                let got = (ended.calls, ended.pulls, ended.yielded, durable);
                assert_eq!(got, (5, 6, 5, entities(5, wide)), "{tag}");
            }
        }
    }
}

#[test]
fn armed_write_terminals_stop_before_the_row() {
    for trip in ARMS {
        for k in 1..=3 {
            for frontier in [false, true] {
                for wide in [false, true] {
                    let tag = format!("create-at-{k}-{frontier}-{wide}");
                    let (ended, durable) = case(&tag, frontier, wide, 5, Stop::At(trip, k));
                    assert_eq!(ended.end, reported(trip), "{tag}");
                    // Bare, the input is not pulled past the tripped row; the input `Eager` drained
                    // all of it first.
                    let pulls = if frontier { 6 } else { k };
                    let yielded = if frontier { 0 } else { k - 1 };
                    let got = (ended.calls, ended.pulls, ended.yielded, durable);
                    assert_eq!(got, (k, pulls, yielded, entities(k - 1, wide)), "{tag}");
                }
            }
        }
    }
}

#[test]
fn a_trip_raised_by_the_last_row_is_reported_after_staging() {
    for trip in ARMS {
        for wide in [false, true] {
            // The output `Eager` checks before its next pull, with every row staged.
            let tag = format!("create-last-frontier-{wide}");
            let (ended, durable) = case(&tag, true, wide, 5, Stop::Last(trip));
            assert_eq!(ended.end, reported(trip), "{tag}");
            let got = (ended.calls, ended.pulls, ended.yielded, durable);
            assert_eq!(got, (5, 6, 0, entities(5, wide)), "{tag}");
            // Bare, the input ends without another row to check, so the driver's check reports it.
            let tag = format!("create-last-bare-{wide}");
            let (ended, durable) = case(&tag, false, wide, 5, Stop::Last(trip));
            assert_eq!((ended.end.as_str(), &ended.after), (OK, &reported(trip)));
            let got = (ended.calls, ended.pulls, ended.yielded, durable);
            assert_eq!(got, (5, 6, 5, entities(5, wide)), "{tag}");
        }
    }
}

#[test]
fn controlled_terminals_cross_the_chunk_boundary() {
    // The last row of a would-be first chunk, and the first of the second: a controlled drive
    // never batches (B3), so its first `next` pulls once and the trip lands on its own row.
    for trip in ARMS {
        for k in [CHUNK_ROWS, CHUNK_ROWS + 1] {
            let tag = format!("create-boundary-{k}");
            let (ended, durable) = case(&tag, false, false, 4100, Stop::At(trip, k));
            assert_eq!(ended.end, reported(trip), "{tag}");
            let got = (ended.first, ended.calls, ended.pulls, ended.yielded);
            assert_eq!(got, (1, k, k, k - 1), "{tag}");
            assert_eq!(durable, (k - 1, 0), "{tag}");
        }
    }
}

#[test]
fn the_hook_runs_once_per_row_on_the_real_write_path() {
    let (_authority, owned, ends) = write_db("create-hook", WriteLimits::default());
    let gov = MemoryGovernor::new(1 << 30);
    // One node, two unnamed relationships (both batchable), and a node with a relationship.
    for k in [0, 1, 5] {
        for controlled in [false, true] {
            let _reset = ResetGuard::new();
            let token = CancellationToken::new();
            let calls = arm(None, 0, &token);
            let at_eval = Rc::new(RefCell::new(Vec::new()));
            let (log, count) = (Rc::clone(&at_eval), Rc::clone(&calls));
            let logged: ProjectFn<'static> = Box::new(move |frame| {
                log.borrow_mut().push(count.get());
                Ok(frame.get(0).clone())
            });
            let (mut nodes, mut edges) = shape(k);
            match nodes.first_mut() {
                Some(node) => node.props = vec![(PropKeyId(0), logged)],
                None => edges[0].props = vec![(PropKeyId(0), logged)],
            }
            let ctx = if controlled {
                far(&gov, &token)
            } else {
                ExecCtx::new(&NoProfile, &gov, Caps::default())
            };
            let write = owned.handle().begin_write().expect("write");
            let (bound, end, _) = create_over(&write, rows(4, &ends), nodes, edges, &ctx);
            assert!(end.is_ok() && bound.len() == 4, "{end:?}");
            let tag = format!("shape {k}, controlled {controlled}");
            assert_eq!(calls.get(), 4, "once per row, not per entity: {tag}");
            assert_eq!(*at_eval.borrow(), [1, 2, 3, 4], "before evaluation: {tag}");
            write.rollback();
        }
    }
    // As `Checkpointed` predicted: one call per row over the same four rows.
    let _reset = ResetGuard::new();
    let token = CancellationToken::new();
    let calls = arm(None, 0, &token);
    let input: Box<dyn Operator<NoProfile>> = Box::new(Rows::new(OpId(0), 4));
    let (rows, end) = drive(&mut Checkpointed { input: Some(input) }, &far(&gov, &token));
    assert!(end.is_ok() && rows == 4 && calls.get() == 4);
}

// ---- The pre-mutation sample (V6a-5) -----------------------------------------------------------

#[test]
fn a_refused_create_is_sampled_before_it_is_attempted() {
    // D-9 samples before each create, so a create storage refuses is sampled too: the first
    // labelled node or relationship is over two mutations, on either path, for either shape.
    let limits = WriteLimits {
        max_write_mutations: 2,
        ..WriteLimits::default()
    };
    let (_authority, owned, ends) = write_db("create-refused-sampled", limits);
    let gov = MemoryGovernor::new(1 << 30);
    for k in [0, 1] {
        for controlled in [false, true] {
            let write = owned.handle().begin_write().expect("write");
            let ctx = control(&gov, controlled, false);
            let (nodes, edges) = shape(k);
            let (bound, end, _) = create_over(&write, rows(5, &ends), nodes, edges, &ctx);
            assert!(bound.is_empty() && matches!(end, Err(TraverseError::WriteTooLarge(_))));
            let tag = format!("shape {k}, controlled {controlled}");
            assert_eq!(cursor::take_mutation_samples(), [0], "{tag}");
        }
    }
}

// ---- Write-frontier terminals for `Remove` and `Delete` (V6b-4) --------------------------------

/// Committed: `n0`, `n1`, `n2`, each `{0: i}`, and `e0 = n0 -> n1`, `e1 = n1 -> n2`,
/// `e2 = n2 -> n0`.
fn triangle(db: &Database) -> ([NodeId; 3], [EdgeId; 3]) {
    let node = |i: usize| db.create_node(Vec::new(), key(i)).expect("node");
    let n = [node(0), node(1), node(2)];
    let edge = |i: usize| {
        db.create_edge(n[i], n[(i + 1) % 3], RelTypeId(0), PropMap::new())
            .expect("edge")
    };
    (n, [edge(0), edge(1), edge(2)])
}

/// For each of the triangle's nodes, `+` if it still holds key 0, `-` if not, `x` if gone; then
/// `+` or `x` for each edge.
fn triangle_state(db: &Database, (n, e): ([NodeId; 3], [EdgeId; 3])) -> String {
    let node = |id: NodeId| match db.node(id).expect("read") {
        Some(node) if node.props.contains_key(&PropKeyId(0)) => '+',
        Some(_) => '-',
        None => 'x',
    };
    let edge = |id: EdgeId| match db.edge(id).expect("read") {
        Some(_) => '+',
        None => 'x',
    };
    n.into_iter()
        .map(node)
        .chain(e.into_iter().map(edge))
        .collect()
}

#[derive(Clone, Copy)]
enum Writer {
    /// `REMOVE n.0` over one row per node.
    Remove,
    /// `DELETE r, n` over rows `[e_i, n_i]`: three edges, then three nodes.
    Delete,
    /// `DETACH DELETE n0` over one row.
    Detach,
}

/// Drives `writer` under `stop` on two fresh triangles, the first rolled back and the second
/// committed, and reopens both. After an error the drive is fused (no pull, no hook call); the
/// governor is back at 0 either way. Returns what the drive did and the committed
/// [`triangle_state`]; the rolled-back twin must read `+++` `+++`.
fn write_case(tag: &str, writer: Writer, stop: Stop) -> (Ended, String) {
    let mut runs = Vec::new();
    let mut durable = String::new();
    for commit in [false, true] {
        let _reset = ResetGuard::new();
        let (authority, owned) = fresh(&format!("{tag}-{commit}"), WriteLimits::default());
        let fixture = triangle(owned.handle());
        let (n, e) = fixture;
        let gov = MemoryGovernor::new(1 << 30);
        let token = CancellationToken::new();
        let ctx = stop_ctx(&gov, stop, &token);
        let calls = match stop {
            Stop::At(trip, k) => arm(Some(trip), k, &token),
            _ => arm(None, 0, &token),
        };
        let write = owned.handle().begin_write().expect("write");
        let at = |slot: usize| -> ProjectFn<'static> { Box::new(move |f| Ok(f.get(slot).clone())) };
        let rows: Vec<Vec<EvalCell>> = match writer {
            Writer::Remove => n.iter().map(|&id| vec![EvalCell::NodeRef(id)]).collect(),
            Writer::Delete => (0..3)
                .map(|i| vec![EvalCell::EdgeRef(e[i]), EvalCell::NodeRef(n[i])])
                .collect(),
            Writer::Detach => vec![vec![EvalCell::NodeRef(n[0])]],
        };
        let (probe, seen) = Probe::new(rows, Trip::Never);
        let input: Box<dyn Operator<NoProfile>> = Box::new(probe);
        let mut op: Box<dyn Operator<NoProfile> + '_> = match writer {
            Writer::Remove => {
                // Two items per row, so a checkpoint per item would show up in every count.
                let key = |k| RemoveItemSpec::Property {
                    slot: 0,
                    key: PropKeyId(k),
                };
                let items = vec![key(0), key(1)];
                Box::new(Remove::new(OpId(1), input, items, &write))
            }
            Writer::Delete => Box::new(Delete::new(
                OpId(1),
                input,
                false,
                vec![at(0), at(1)],
                &write,
            )),
            Writer::Detach => Box::new(Delete::new(OpId(1), input, true, vec![at(0)], &write)),
        };
        let mut frame = Frame::new(2, 0);
        let mut yielded = 0;
        let end = loop {
            match op.next(&mut frame, &ctx) {
                Ok(true) => yielded += 1,
                Ok(false) => break Ok(()),
                Err(error) => break Err(error),
            }
        };
        if end.is_err() {
            let (pulls, hooked) = (seen.pulls.get(), calls.get());
            assert!(!op.next(&mut frame, &ctx).expect("fused"));
            assert_eq!((seen.pulls.get(), calls.get()), (pulls, hooked), "{tag}");
        }
        drop(op);
        assert_eq!(gov.in_use(), 0, "{tag}: released");
        runs.push(Ended {
            end: format!("{end:?}"),
            after: format!("{:?}", ctx.check_control()),
            calls: calls.get(),
            first: 0,
            pulls: seen.pulls.get(),
            yielded,
        });
        if commit {
            write.commit().expect("the staged prefix commits");
        } else {
            write.rollback();
        }
        let owned = reopen(&authority, owned);
        let state = triangle_state(owned.handle(), fixture);
        if commit {
            durable = state;
        } else {
            assert_eq!(state, "++++++", "{tag}: the rollback leaves the baseline");
        }
    }
    let committed = runs.pop().expect("two twins");
    assert_eq!(runs[0], committed, "{tag}: the twins agree");
    (committed, durable)
}

#[test]
fn remove_stops_at_its_own_row_checkpoint() {
    for trip in ARMS {
        // Pre-fired: the first row's checkpoint runs the hook once and reports, before staging.
        let (ended, durable) = write_case("remove-pre", Writer::Remove, Stop::Pre(trip));
        assert_eq!(ended.end, reported(trip));
        let got = (ended.calls, ended.pulls, ended.yielded);
        assert_eq!((got, durable.as_str()), ((1, 1, 0), "++++++"));
        for k in 1..=3 {
            let tag = format!("remove-at-{k}");
            let (ended, durable) = write_case(&tag, Writer::Remove, Stop::At(trip, k));
            assert_eq!(ended.end, reported(trip), "{tag}");
            let got = (ended.calls, ended.pulls, ended.yielded);
            assert_eq!(
                got,
                (k, k, k - 1),
                "{tag}: the input is not pulled past row k"
            );
            let want: String = (0..3).map(|i| if i < k - 1 { '-' } else { '+' }).collect();
            assert_eq!(durable, want + "+++", "{tag}: rows before k staged");
        }
    }
    // Positive controls: uncontrolled, and controlled but never tripped.
    for stop in [Stop::Free, Stop::At(Arm::Both, usize::MAX)] {
        let (ended, durable) = write_case("remove-free", Writer::Remove, stop);
        assert_eq!((ended.end.as_str(), ended.after.as_str()), (OK, OK));
        let got = (ended.calls, ended.pulls, ended.yielded);
        assert_eq!((got, durable.as_str()), ((3, 4, 3), "---+++"));
    }
}

#[test]
fn delete_checks_control_before_each_pull_and_deletion() {
    for trip in ARMS {
        // Pre-fired: refused before the first pull, by `check_control` (no hook call).
        for writer in [Writer::Delete, Writer::Detach] {
            let (ended, durable) = write_case("delete-pre", writer, Stop::Pre(trip));
            assert_eq!(ended.end, reported(trip));
            let got = (ended.calls, ended.pulls, ended.yielded);
            assert_eq!((got, durable.as_str()), ((0, 0, 0), "++++++"));
        }
        // Armed at deletion k of six: `e0`, `e1`, `e2`, then `n0`, `n1`, `n2`, so the first k - 1
        // are staged, every edge before any node; the whole input was drained first.
        for k in 1..=6 {
            let tag = format!("delete-at-{k}");
            let (ended, durable) = write_case(&tag, Writer::Delete, Stop::At(trip, k));
            assert_eq!(ended.end, reported(trip), "{tag}");
            let got = (ended.calls, ended.pulls, ended.yielded);
            assert_eq!(got, (k, 4, 0), "{tag}");
            let order = [3, 4, 5, 0, 1, 2];
            let mut want = *b"++++++";
            for &gone in &order[..k - 1] {
                want[gone] = b'x';
            }
            assert_eq!(durable.as_bytes(), want, "{tag}");
        }
        // A detached node is one deletion, so one checkpoint: armed at 1 it stages nothing.
        let (ended, durable) = write_case("detach-at-1", Writer::Detach, Stop::At(trip, 1));
        assert_eq!(ended.end, reported(trip));
        let got = (ended.calls, ended.pulls, ended.yielded);
        assert_eq!((got, durable.as_str()), ((1, 2, 0), "++++++"));
    }
    for stop in [Stop::Free, Stop::At(Arm::Both, usize::MAX)] {
        let (ended, durable) = write_case("delete-free", Writer::Delete, stop);
        assert_eq!((ended.end.as_str(), ended.after.as_str()), (OK, OK));
        let got = (ended.calls, ended.pulls, ended.yielded);
        assert_eq!((got, durable.as_str()), ((6, 4, 3), "xxxxxx"));
        let (ended, durable) = write_case("detach-free", Writer::Detach, stop);
        assert_eq!((ended.end.as_str(), ended.after.as_str()), (OK, OK));
        let got = (ended.calls, ended.pulls, ended.yielded);
        assert_eq!((got, durable.as_str()), ((1, 2, 1), "x++x+x"));
    }
}

#[test]
fn delete_stops_its_drain_at_a_pull() {
    // A trip raised while the input is drained (the probe cancels on its pull 2) is reported by
    // the next pull's check, before any deletion; the drive pulled twice. A trip raised by the
    // pull that ends the drain (pull 4) is reported by the first deletion's checkpoint instead:
    // nothing checks control between the drain and that checkpoint.
    let _reset = ResetGuard::new();
    let (_authority, owned) = fresh("delete-drain-cancel", WriteLimits::default());
    let (n, e) = triangle(owned.handle());
    let gov = MemoryGovernor::new(1 << 30);
    for (trip, hooked) in [(2, 0), (4, 1)] {
        let token = CancellationToken::new();
        let ctx = far(&gov, &token);
        let calls = arm(None, 0, &token);
        let write = owned.handle().begin_write().expect("write");
        let rows = (0..3)
            .map(|i| vec![EvalCell::EdgeRef(e[i]), EvalCell::NodeRef(n[i])])
            .collect();
        let (probe, seen) = Probe::new(rows, Trip::Cancel(trip, token.clone()));
        let at = |slot: usize| -> ProjectFn<'static> { Box::new(move |f| Ok(f.get(slot).clone())) };
        let mut op = Delete::new(OpId(1), Box::new(probe), false, vec![at(0), at(1)], &write);
        let (rows, end) = drive(&mut op, &ctx);
        assert_eq!(rows, 0);
        assert_err(&end, &TraverseError::Cancelled);
        assert_eq!(
            (seen.pulls.get(), calls.get()),
            (trip, hooked),
            "trip {trip}"
        );
        assert_eq!(write.mutation_progress().0, 0, "nothing deleted");
        drop(op);
        write.rollback();
    }
}

// Loops that can run on without yielding a row.

/// Far more rows than a loop may pull between two control checks.
const MANY: u64 = 10_000;
/// The pull on which the source stops the statement.
const STOP_AT: u64 = 1_000;

/// Yields [`MANY`] rows of the same two nodes, which no topology holds, in slots 0 and 1, and runs
/// `stop` on pull [`STOP_AT`].
struct Fruitless {
    pulls: Rc<Cell<u64>>,
    stop: Box<dyn Fn()>,
}

impl<P: ProfileSink> Operator<P> for Fruitless {
    fn next(&mut self, frame: &mut Frame, _: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        self.pulls.set(self.pulls.get() + 1);
        if self.pulls.get() == STOP_AT {
            (self.stop)();
        }
        frame.set_slot(0, EvalCell::NodeRef(NodeId(1_000_000)));
        frame.set_slot(1, EvalCell::NodeRef(NodeId(1_000_001)));
        Ok(self.pulls.get() <= MANY)
    }
}

type Source<'t> = Box<dyn Operator<NoProfile> + 't>;

/// Drives the operator `over` builds above a [`Fruitless`] source, once cancelled and once past its
/// deadline: each must report it within a few hundred pulls, after `rows` rows.
fn stops_without_a_row<'t>(rows: usize, over: impl Fn(Source<'t>) -> Source<'t>) {
    let gov = MemoryGovernor::new(1 << 20);
    for deadline in [false, true] {
        let _reset = ResetGuard::new();
        let token = CancellationToken::new();
        let ctx = far(&gov, &token);
        let pulls = Rc::new(Cell::new(0));
        let cancel = token.clone();
        let source = Fruitless {
            pulls: Rc::clone(&pulls),
            stop: Box::new(move || {
                if deadline {
                    set_deadline_forced(true);
                } else {
                    cancel.cancel();
                }
            }),
        };
        let (passed, end) = drive(over(Box::new(source)).as_mut(), &ctx);
        let want = if deadline {
            TraverseError::DeadlineExceeded
        } else {
            TraverseError::Cancelled
        };
        assert_err(&end, &want);
        assert_eq!(passed, rows);
        assert!(
            pulls.get() < STOP_AT + 500,
            "stopped after {} pulls",
            pulls.get()
        );
        assert_eq!(gov.in_use(), 0);
    }
}

/// A topology over one node, which none of a [`Fruitless`] source's rows names.
fn beside_one_node(body: impl FnOnce(&StoreProductTopology<SnapshotRead>)) {
    over_graph("control-fruitless", 1, |graph| body(&graph.topo));
}

#[test]
fn a_filter_that_rejects_everything_stops() {
    stops_without_a_row(0, |input| {
        Box::new(Filter::new(OpId(1), input, Box::new(|_| Ok(false))))
    });
}

#[test]
fn a_skip_past_every_row_stops() {
    stops_without_a_row(0, |input| Box::new(Skip::new(OpId(1), input, u64::MAX)));
}

#[test]
fn a_distinct_over_repeated_rows_stops() {
    stops_without_a_row(1, |input| Box::new(Distinct::new(OpId(1), input, vec![0])));
}

#[test]
fn an_expand_that_finds_nothing_stops() {
    beside_one_node(|topo| {
        stops_without_a_row(0, |input| {
            let out = Direction::Outgoing;
            Box::new(Expand::new(OpId(1), input, topo, 0, 2, 3, out, None))
        });
    });
}

#[test]
fn an_expand_into_that_finds_nothing_stops() {
    beside_one_node(|topo| {
        stops_without_a_row(0, |input| {
            let (out, target) = (Direction::Outgoing, IntoTarget::Node(1));
            Box::new(ExpandInto::new(
                OpId(1),
                input,
                topo,
                0,
                2,
                out,
                None,
                target,
            ))
        });
    });
}

#[test]
fn a_shortest_path_that_finds_nothing_stops() {
    beside_one_node(|topo| {
        stops_without_a_row(0, |input| {
            let out = Direction::Outgoing;
            Box::new(ShortestPath::new(
                OpId(1),
                input,
                topo,
                0,
                1,
                2,
                out,
                None,
                0,
            ))
        });
    });
}

#[test]
fn a_write_under_a_filter_that_is_cancelled_stores_nothing() {
    let (authority, owned) = fresh("control-filter-write", WriteLimits::default());
    let db = owned.handle();
    let nodes = 1_000;
    for _ in 0..nodes {
        db.create_node(Vec::new(), PropMap::new()).expect("node");
    }
    {
        let gov = MemoryGovernor::new(1 << 20);
        let token = CancellationToken::new();
        let ctx = far(&gov, &token);
        let view = db.snapshot_read().expect("snapshot");
        let write = db.begin_write().expect("write");
        // Only the first row is written; the statement is cancelled while the rest are rejected.
        let seen = Cell::new(0);
        let cancel = token.clone();
        let filter = Filter::new(
            OpId(1),
            Box::new(AllNodesScan::new(OpId(0), &view, 0)),
            Box::new(move |_| {
                seen.set(seen.get() + 1);
                if seen.get() == 2 {
                    cancel.cancel();
                }
                Ok(seen.get() == 1)
            }),
        );
        let node = CreateNodeSpec {
            slot: 3,
            labels: vec![LabelId(1)],
            props: Vec::new(),
        };
        let mut create = Create::new(OpId(2), Box::new(filter), vec![node], Vec::new(), &write);
        let mut frame = Frame::new(4, 0);
        assert!(create.next(&mut frame, &ctx).expect("the one match"));
        assert_err(&create.next(&mut frame, &ctx), &TraverseError::Cancelled);
    }
    let owned = reopen(&authority, owned);
    assert_eq!(node_ids(owned.handle()).len(), nodes, "nothing stored");
}
