//! The control seam, read part: the mutation hook runs once per checkpoint and whatever it arms is
//! reported by that same checkpoint. Proven through `Checkpointed`, which checkpoints like a write
//! operator but writes nothing, and through `ApplyUnwind`'s per-item checkpoint.

use std::cell::Cell;
use std::collections::HashMap;
use std::panic::catch_unwind;
use std::rc::Rc;
use std::time::Duration;

use grax_core::{CancellationToken, Deadline, MemoryGovernor, Value};

use crate::control_test::{on_mutation, set_deadline_forced, set_on_mutation, ResetGuard};
use crate::error::TraverseError;
use crate::exec::{Caps, ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::profile::{NoProfile, ProfileSink};
use crate::test_ops::{assert_err, assert_panicked_with, Rows};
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
