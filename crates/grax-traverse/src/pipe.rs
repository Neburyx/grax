//! Row-level closures and the uniqueness-scope pass-through.

use crate::cell::EvalCell;
use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator, Pace};
use crate::frame::{cell_size, Frame};
use crate::profile::ProfileSink;

/// A row filter. No `Send` bound: compiled predicates borrow statement-lifetime (`'t`) data.
pub type Predicate<'t> = Box<dyn Fn(&Frame) -> Result<bool, TraverseError> + 't>;

/// A row projection to one cell. No `Send` bound, as [`Predicate`].
pub type ProjectFn<'t> = Box<dyn Fn(&Frame) -> Result<EvalCell, TraverseError> + 't>;

/// Passes its input's rows through and starts a fresh relationship-uniqueness scope for everything
/// downstream, as Cypher does across a `WITH`: clause numbers may start over after it.
///
/// For each row it yields, the frame's scope base is the trail length at that row, so downstream
/// expansions check uniqueness only against their own edges. Before pulling the next input row it
/// restores the base its input left, so the input never sees the raised base.
pub struct ScopeMark<'t, P> {
    id: OpId,
    input: Box<dyn Operator<P> + 't>,
    input_base: Option<usize>,
    done: bool,
}

impl<'t, P> ScopeMark<'t, P> {
    /// Marks a fresh uniqueness scope over `input`'s rows, recording them under `id`.
    pub fn new(id: OpId, input: Box<dyn Operator<P> + 't>) -> Self {
        Self {
            id,
            input,
            input_base: None,
            done: false,
        }
    }
}

impl<P: ProfileSink> Operator<P> for ScopeMark<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        if self.done {
            return Ok(false);
        }
        if let Some(base) = self.input_base.take() {
            frame.set_scope_base(base);
        }
        if !self.input.next(frame, ctx)? {
            self.done = true;
            return Ok(false);
        }
        self.input_base = Some(frame.scope_base());
        frame.set_scope_base(frame.trail_len());
        ctx.profile().record_row(self.id);
        Ok(true)
    }
}

/// Keeps the rows `pred` accepts. Every row examined is one unit of work, so a residual filter's
/// cost shows in `PROFILE` even when it rejects everything.
pub struct Filter<'t, P> {
    id: OpId,
    input: Box<dyn Operator<P> + 't>,
    pred: Predicate<'t>,
    pace: Pace,
    done: bool,
}

impl<'t, P> Filter<'t, P> {
    pub fn new(id: OpId, input: Box<dyn Operator<P> + 't>, pred: Predicate<'t>) -> Self {
        Self {
            id,
            input,
            pred,
            pace: Pace::default(),
            done: false,
        }
    }
}

impl<P: ProfileSink> Operator<P> for Filter<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        while !self.done {
            self.pace.turn(ctx)?;
            if !self.input.next(frame, ctx)? {
                self.done = true;
                break;
            }
            ctx.profile().record_work(self.id, 1);
            if (self.pred)(frame)? {
                ctx.profile().record_row(self.id);
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// A row that holds more checks control each time it has taken this much more.
const CHECKED_BYTES: usize = 1 << 20;

/// Writes each item's cell into its slot. Every item is evaluated against the incoming row before
/// any is written, so an item never sees another's output and a failing row writes nothing. A
/// value that holds memory of its own is charged to the governor before the next is evaluated, for
/// as long as the frame holds it.
pub struct Project<'t, P> {
    id: OpId,
    input: Box<dyn Operator<P> + 't>,
    items: Vec<(usize, ProjectFn<'t>)>,
    done: bool,
}

impl<'t, P> Project<'t, P> {
    pub fn new(
        id: OpId,
        input: Box<dyn Operator<P> + 't>,
        items: Vec<(usize, ProjectFn<'t>)>,
    ) -> Self {
        Self {
            id,
            input,
            items,
            done: false,
        }
    }
}

impl<P> Project<'_, P> {
    /// Every item's cell with its charged bytes.
    fn evaluate(
        &self,
        frame: &mut Frame,
        ctx: &ExecCtx<'_, P>,
    ) -> Result<Vec<(EvalCell, usize)>, TraverseError> {
        let mut cells = Vec::with_capacity(self.items.len());
        let mut unchecked = 0usize;
        for (_, item) in &self.items {
            let cell = item(frame)?;
            let bytes = cell_size(&cell);
            if bytes > 0 {
                frame.hold_pending(bytes, ctx.governor)?;
                unchecked = unchecked.saturating_add(bytes);
                if unchecked >= CHECKED_BYTES {
                    ctx.check_control()?;
                    unchecked = 0;
                }
            }
            cells.push((cell, bytes));
        }
        Ok(cells)
    }
}

impl<P: ProfileSink> Operator<P> for Project<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        if self.done {
            return Ok(false);
        }
        if !self.input.next(frame, ctx)? {
            self.done = true;
            return Ok(false);
        }
        let cells = self
            .evaluate(frame, ctx)
            .inspect_err(|_| frame.abandon_pending())?;
        for ((slot, _), (cell, bytes)) in self.items.iter().zip(cells) {
            frame.set_held(*slot, cell, bytes);
        }
        ctx.profile().record_row(self.id);
        Ok(true)
    }
}

/// Discards its input's first `n` rows and passes the rest.
pub struct Skip<'t, P> {
    id: OpId,
    input: Box<dyn Operator<P> + 't>,
    remaining: u64,
    pace: Pace,
    done: bool,
}

impl<'t, P> Skip<'t, P> {
    pub fn new(id: OpId, input: Box<dyn Operator<P> + 't>, n: u64) -> Self {
        Self {
            id,
            input,
            remaining: n,
            pace: Pace::default(),
            done: false,
        }
    }
}

impl<P: ProfileSink> Operator<P> for Skip<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        while !self.done {
            self.pace.turn(ctx)?;
            if !self.input.next(frame, ctx)? {
                self.done = true;
                break;
            }
            if self.remaining == 0 {
                ctx.profile().record_row(self.id);
                return Ok(true);
            }
            self.remaining -= 1;
        }
        Ok(false)
    }
}

/// Passes at most `n` rows, then stops pulling. `Limit(0)` never pulls its input at all, which the
/// compiled form of a provably empty pattern relies on.
pub struct Limit<'t, P> {
    id: OpId,
    input: Box<dyn Operator<P> + 't>,
    remaining: u64,
}

impl<'t, P> Limit<'t, P> {
    pub fn new(id: OpId, input: Box<dyn Operator<P> + 't>, n: u64) -> Self {
        Self {
            id,
            input,
            remaining: n,
        }
    }
}

impl<P: ProfileSink> Operator<P> for Limit<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        if self.remaining == 0 {
            return Ok(false);
        }
        if !self.input.next(frame, ctx)? {
            self.remaining = 0;
            return Ok(false);
        }
        self.remaining -= 1;
        ctx.profile().record_row(self.id);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::rc::Rc;

    use grax_core::{CancellationToken, MemoryGovernor, NodeId, Value};

    use super::{Filter, Limit, Predicate, Project, ProjectFn, ScopeMark, Skip};
    use crate::cell::EvalCell;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator, SingleRow};
    use crate::frame::Frame;
    use crate::profile::{CollectProfile, NoProfile, ProfileSink};
    use crate::test_ops::{Failing, Rows};
    use crate::timed::Timed;

    fn text(bytes: usize) -> ProjectFn<'static> {
        Box::new(move |_| Ok(EvalCell::Value(Value::Str("x".repeat(bytes)))))
    }

    fn project(items: Vec<(usize, ProjectFn<'static>)>) -> Project<'static, CollectProfile> {
        Project::new(OpId(1), Box::new(Rows::new(OpId(0), 3)), items)
    }

    #[test]
    fn project_holds_a_charge_for_each_value_until_its_row_is_replaced() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut op = project(vec![(1, text(100_000)), (2, text(200_000))]);
        let mut frame = Frame::new(3, 0);
        assert!(op.next(&mut frame, &ctx).expect("a row"));
        assert_eq!(gov.in_use(), 300_000);
        for _ in 0..2 {
            assert!(op.next(&mut frame, &ctx).expect("a row"));
            // The new values are built while the frame still holds the old ones.
            assert!(
                (300_000..=600_000).contains(&gov.in_use()),
                "{}",
                gov.in_use()
            );
        }
        frame.clear_slots();
        assert_eq!(gov.in_use(), 0);
    }

    #[test]
    fn project_stops_within_a_row_and_leaves_no_charge() {
        let gov = MemoryGovernor::new(4 << 20);
        let profile = CollectProfile::new(2);
        let unreached = |_: &Frame| -> Result<EvalCell, TraverseError> { panic!("not evaluated") };

        // Cancelled while the first item's value is charged; the second is large enough for a
        // check to follow it.
        let cancel = CancellationToken::new();
        let ctx = ExecCtx::new(&profile, &gov, Caps::default()).with_cancel(cancel.clone());
        let governor = gov.clone();
        let second: ProjectFn<'static> = Box::new(move |_| {
            assert_eq!(governor.in_use(), 100_000);
            cancel.cancel();
            Ok(EvalCell::Value(Value::Str(
                "x".repeat(super::CHECKED_BYTES),
            )))
        });
        let mut op = project(vec![
            (1, text(100_000)),
            (2, second),
            (0, Box::new(unreached)),
        ]);
        let mut frame = Frame::new(3, 0);
        let cancelled = op.next(&mut frame, &ctx);
        assert!(
            matches!(cancelled, Err(TraverseError::Cancelled)),
            "{cancelled:?}"
        );
        assert_eq!(gov.in_use(), 0);
        assert!(matches!(frame.get(1), EvalCell::Empty), "nothing written");

        // Refused by the budget.
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut op = project(vec![
            (1, text(3 << 20)),
            (2, text(3 << 20)),
            (0, Box::new(unreached)),
        ]);
        let refused = op.next(&mut frame, &ctx);
        assert!(
            matches!(refused, Err(TraverseError::Resource(_))),
            "{refused:?}"
        );
        assert_eq!(gov.in_use(), 0);

        // A panic that unwinds takes the frame's charge with it.
        let failing: ProjectFn<'static> = Box::new(|_| panic!("item"));
        let mut op = project(vec![(1, text(100_000)), (2, failing)]);
        let unwound = catch_unwind(AssertUnwindSafe(|| {
            let mut frame = Frame::new(3, 0);
            op.next(&mut frame, &ctx)
        }));
        assert!(unwound.is_err());
        assert_eq!(gov.in_use(), 0);
    }

    #[test]
    fn scope_mark_passes_rows_and_raises_the_base_downstream() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let rows = Rows::new(OpId(0), 3);
        let seen = Rc::clone(&rows.seen);
        let mut op = ScopeMark::new(OpId(1), Box::new(rows));
        let mut frame = Frame::new(1, 8);
        frame.set_scope_base(0);

        let mut trail_lens = Vec::new();
        for k in 0..3 {
            assert!(matches!(op.next(&mut frame, &ctx), Ok(true)));
            assert!(matches!(frame.get(0), EvalCell::NodeRef(NodeId(id)) if *id == k));
            assert_eq!(frame.scope_base(), frame.trail_len(), "row {k}");
            trail_lens.push(frame.trail_len());
        }
        // Row k pushed k + 1 edges onto a shared trail: 1, 1 + 2, 1 + 2 + 3.
        assert_eq!(trail_lens, [1, 3, 6]);
        assert_eq!(profile.rows_for(OpId(1)), 3);
        assert_eq!(profile.rows_for(OpId(0)), 3);

        // The input saw its own base (0) on every pull, never the raised one.
        assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
        assert_eq!(*seen.bases.borrow(), [0, 0, 0, 0]);
        assert_eq!(frame.scope_base(), 0);
    }

    #[test]
    fn scope_mark_restores_a_nonzero_input_base() {
        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
        let rows = Rows::new(OpId(0), 2);
        let seen = Rc::clone(&rows.seen);
        let mut op = ScopeMark::new(OpId(1), Box::new(rows));
        let mut frame = Frame::new(1, 8);
        frame.set_scope_base(5);
        while matches!(op.next(&mut frame, &ctx), Ok(true)) {}
        assert_eq!(*seen.bases.borrow(), [5, 5, 5]);
    }

    #[test]
    fn scope_mark_is_fused_after_the_end() {
        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
        let rows = Rows::new(OpId(0), 1);
        let seen = Rc::clone(&rows.seen);
        let mut op = ScopeMark::new(OpId(1), Box::new(rows));
        let mut frame = Frame::new(1, 0);
        assert!(matches!(op.next(&mut frame, &ctx), Ok(true)));
        assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
        for _ in 0..3 {
            assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
        }
        assert_eq!(seen.pulls.get(), 2, "the input is not pulled after the end");
    }

    #[test]
    fn scope_mark_passes_errors_through() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut op = ScopeMark::new(OpId(1), Box::new(Failing));
        let mut frame = Frame::new(0, 0);
        assert!(matches!(
            op.next(&mut frame, &ctx),
            Err(TraverseError::Dangling("test"))
        ));
        assert_eq!(profile.rows_for(OpId(1)), 0);
    }

    fn boxed<'t, P: ProfileSink + 't>() -> Vec<Box<dyn Operator<P> + 't>> {
        vec![
            Box::new(SingleRow::new(OpId(0))),
            Box::new(ScopeMark::new(OpId(1), Box::new(SingleRow::new(OpId(1))))),
            Box::new(Timed::new(OpId(2), Box::new(SingleRow::new(OpId(2))))),
        ]
    }

    fn drain<P: ProfileSink>(ops: Vec<Box<dyn Operator<P> + '_>>, profile: &P) -> usize {
        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(profile, &gov, Caps::default());
        let mut frame = Frame::new(0, 0);
        let mut rows = 0;
        for mut op in ops {
            while matches!(op.next(&mut frame, &ctx), Ok(true)) {
                rows += 1;
            }
        }
        rows
    }

    #[test]
    fn boxed_operators_and_aliases() {
        assert_eq!(drain(boxed::<NoProfile>(), &NoProfile), 3);
        let profile = CollectProfile::new(3);
        assert_eq!(drain(boxed::<CollectProfile>(), &profile), 3);

        let local = Rc::new(7_i64);
        let keep: Predicate<'_> = Box::new(|_frame| Ok(*local > 0));
        let project: ProjectFn<'_> = Box::new(|frame| Ok(frame.get(0).clone()));
        let mut frame = Frame::new(1, 0);
        frame.set_slot(0, EvalCell::Value(Value::Int(*local)));
        assert!(matches!(keep(&frame), Ok(true)));
        assert!(matches!(
            project(&frame),
            Ok(EvalCell::Value(Value::Int(7)))
        ));
    }

    type Boxed<'t> = Box<dyn Operator<CollectProfile> + 't>;

    /// Drains `op`, collecting the raw id bound in slot 0 of each row, then checks it stays fused.
    fn ids(mut op: Boxed<'_>, profile: &CollectProfile) -> Vec<u64> {
        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(profile, &gov, Caps::default());
        let mut frame = Frame::new(3, 64);
        let mut out = Vec::new();
        while op.next(&mut frame, &ctx).expect("pull") {
            out.push(frame.node_at(0).expect("a node row").get());
        }
        for _ in 0..3 {
            assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
        }
        out
    }

    fn even(frame: &Frame) -> Result<bool, TraverseError> {
        Ok(frame.node_at(0)?.get() % 2 == 0)
    }

    #[test]
    fn filter_keeps_only_true_rows_and_counts_examined_work() {
        let rows = Rows::new(OpId(0), 5);
        let seen = Rc::clone(&rows.seen);
        let profile = CollectProfile::new(2);
        let op = Filter::new(OpId(1), Box::new(rows), Box::new(even));
        assert_eq!(ids(Box::new(op), &profile), [0, 2, 4]);
        assert_eq!(profile.work_for(OpId(1)), 5);
        assert_eq!(profile.rows_for(OpId(1)), 3);
        assert_eq!(seen.pulls.get(), 6, "not pulled again after the end");
    }

    #[test]
    fn filter_returns_a_predicate_error_unchanged() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let mut op = Filter::new(
            OpId(1),
            Box::new(Rows::new(OpId(0), 3)),
            Box::new(|_frame| Err(TraverseError::Arithmetic("planted"))),
        );
        let mut frame = Frame::new(1, 64);
        assert!(matches!(
            op.next(&mut frame, &ctx),
            Err(TraverseError::Arithmetic("planted"))
        ));
        assert_eq!(profile.rows_for(OpId(1)), 0);
    }

    #[test]
    fn project_writes_every_item() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let tenfold: ProjectFn<'_> = Box::new(|frame| {
            let id = frame.node_at(0)?.get() as i64;
            Ok(EvalCell::Value(Value::Int(id * 10)))
        });
        let name: ProjectFn<'_> = Box::new(|_frame| Ok(EvalCell::Value(Value::Str("n".into()))));
        let mut op = Project::new(
            OpId(1),
            Box::new(Rows::new(OpId(0), 2)),
            vec![(1, tenfold), (2, name)],
        );
        let mut frame = Frame::new(3, 64);
        for k in 0..2_i64 {
            assert!(matches!(op.next(&mut frame, &ctx), Ok(true)));
            assert!(matches!(frame.get(1), EvalCell::Value(Value::Int(v)) if *v == k * 10));
            assert!(matches!(frame.get(2), EvalCell::Value(Value::Str(s)) if s.as_str() == "n"));
        }
        assert!(matches!(op.next(&mut frame, &ctx), Ok(false)));
        assert_eq!(profile.rows_for(OpId(1)), 2);
        assert_eq!(profile.work_for(OpId(1)), 0);
    }

    #[test]
    fn project_on_an_item_error_writes_nothing() {
        let gov = MemoryGovernor::new(1 << 20);
        let profile = CollectProfile::new(2);
        let ctx = ExecCtx::new(&profile, &gov, Caps::default());
        let ok: ProjectFn<'_> = Box::new(|_frame| Ok(EvalCell::Value(Value::Int(1))));
        let failing: ProjectFn<'_> = Box::new(|_frame| Err(TraverseError::Arithmetic("planted")));
        let mut op = Project::new(
            OpId(1),
            Box::new(Rows::new(OpId(0), 1)),
            vec![(1, ok), (2, failing)],
        );
        let mut frame = Frame::new(3, 64);
        frame.set_slot(1, EvalCell::Value(Value::Int(-1)));
        frame.set_slot(2, EvalCell::Value(Value::Int(-1)));
        assert!(matches!(
            op.next(&mut frame, &ctx),
            Err(TraverseError::Arithmetic("planted"))
        ));
        assert!(matches!(frame.get(1), EvalCell::Value(Value::Int(-1))));
        assert!(matches!(frame.get(2), EvalCell::Value(Value::Int(-1))));
        assert_eq!(profile.rows_for(OpId(1)), 0);
    }

    #[test]
    fn skip_discards_the_first_n_rows() {
        let profile = CollectProfile::new(2);
        let op = Skip::new(OpId(1), Box::new(Rows::new(OpId(0), 5)), 2);
        assert_eq!(ids(Box::new(op), &profile), [2, 3, 4]);
        assert_eq!(profile.rows_for(OpId(1)), 3);
        assert_eq!(profile.work_for(OpId(1)), 0);
    }

    #[test]
    fn skip_past_the_end_yields_nothing() {
        let rows = Rows::new(OpId(0), 3);
        let seen = Rc::clone(&rows.seen);
        let profile = CollectProfile::new(2);
        let op = Skip::new(OpId(1), Box::new(rows), 5);
        assert!(ids(Box::new(op), &profile).is_empty());
        assert_eq!(seen.pulls.get(), 4, "not pulled again after the end");
        assert_eq!(profile.rows_for(OpId(1)), 0);
    }

    #[test]
    fn limit_stops_pulling_after_n() {
        let rows = Rows::new(OpId(0), 5);
        let seen = Rc::clone(&rows.seen);
        let profile = CollectProfile::new(2);
        let op = Limit::new(OpId(1), Box::new(rows), 2);
        assert_eq!(ids(Box::new(op), &profile), [0, 1]);
        assert_eq!(seen.pulls.get(), 2);
        assert_eq!(profile.rows_for(OpId(1)), 2);
    }

    #[test]
    fn limit_zero_never_pulls_its_input() {
        let rows = Rows::new(OpId(0), 5);
        let seen = Rc::clone(&rows.seen);
        let profile = CollectProfile::new(2);
        let op = Limit::new(OpId(1), Box::new(rows), 0);
        assert!(ids(Box::new(op), &profile).is_empty());
        assert_eq!(seen.pulls.get(), 0);
    }

    #[test]
    fn limit_past_the_end_is_fused() {
        let rows = Rows::new(OpId(0), 2);
        let seen = Rc::clone(&rows.seen);
        let profile = CollectProfile::new(2);
        let op = Limit::new(OpId(1), Box::new(rows), 5);
        assert_eq!(ids(Box::new(op), &profile), [0, 1]);
        assert_eq!(seen.pulls.get(), 3, "not pulled again after the end");
    }

    #[test]
    fn pipes_pass_input_errors_through() {
        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
        let ops: Vec<Box<dyn Operator<NoProfile>>> = vec![
            Box::new(Filter::new(
                OpId(0),
                Box::new(Failing),
                Box::new(|_| Ok(true)),
            )),
            Box::new(Project::new(OpId(0), Box::new(Failing), Vec::new())),
            Box::new(Skip::new(OpId(0), Box::new(Failing), 1)),
            Box::new(Limit::new(OpId(0), Box::new(Failing), 1)),
        ];
        for mut op in ops {
            let mut frame = Frame::new(1, 0);
            assert!(matches!(
                op.next(&mut frame, &ctx),
                Err(TraverseError::Dangling("test"))
            ));
        }
    }

    #[test]
    fn pipes_accept_non_send_closures_borrowing_locals() {
        let threshold = Rc::new(1_u64);
        let label = String::from("local");
        let keep: Predicate<'_> = Box::new(|frame| Ok(frame.node_at(0)?.get() >= *threshold));
        let item: ProjectFn<'_> =
            Box::new(|_frame| Ok(EvalCell::Value(Value::Str(label.as_str().into()))));
        let filtered: Boxed<'_> =
            Box::new(Filter::new(OpId(1), Box::new(Rows::new(OpId(0), 3)), keep));
        let projected: Boxed<'_> = Box::new(Project::new(OpId(2), filtered, vec![(1, item)]));
        let profile = CollectProfile::new(3);
        assert_eq!(ids(projected, &profile), [1, 2]);
        assert_eq!(profile.rows_for(OpId(2)), 2);
    }
}
