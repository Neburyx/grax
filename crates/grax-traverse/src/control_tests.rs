//! The control seam, read part: the mutation hook runs once per checkpoint and whatever it arms is
//! reported by that same checkpoint. Proven through `Checkpointed`, which checkpoints like a write
//! operator but writes nothing, and through `ApplyUnwind`'s per-item checkpoint. Then the read-side
//! terminals and row-cap admission over materialized trees on a persisted graph.

use std::cell::Cell;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::panic::catch_unwind;
use std::rc::Rc;
use std::time::Duration;

use grax_core::{
    CancellationToken, Deadline, Direction, MemoryGovernor, MemoryOwner, NodeId, Value,
};
use grax_storage::SnapshotRead;

use crate::applyseek::{AppliedSeekFn, ApplySeek};
use crate::cell::EvalCell;
use crate::control_test::{on_mutation, set_deadline_forced, set_on_mutation, ResetGuard};
use crate::cursor::{self, live_cursors};
use crate::eager::Eager;
use crate::error::TraverseError;
use crate::exec::{Caps, ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::materialize::MaterializeResults;
use crate::ops::Expand;
use crate::pipe::{Filter, Project, ProjectFn};
use crate::profile::{CollectProfile, NoProfile, ProfileSink};
use crate::scan::AllNodesScan;
use crate::test_ops::{assert_err, assert_panicked_with, over_graph, stopped, Graph, Rows};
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
