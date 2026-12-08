//! Row-level closures and the uniqueness-scope pass-through.

use crate::cell::EvalCell;
use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::profile::ProfileSink;

/// A row filter. No `Send` bound: compiled predicates borrow statement-lifetime (`'t`) data.
pub type Predicate<'t> = Box<dyn Fn(&Frame) -> Result<bool, TraverseError> + 't>;

/// A row projection to one cell. No `Send` bound, as [`Predicate`].
pub type ProjectFn<'t> = Box<dyn Fn(&Frame) -> Result<EvalCell, TraverseError> + 't>;

/// Passes its input's rows through and starts a fresh relationship-uniqueness scope for everything
/// downstream, as Cypher does across a `WITH`.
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

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use grax_core::{MemoryGovernor, NodeId, Value};

    use super::{Predicate, ProjectFn, ScopeMark};
    use crate::cell::EvalCell;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator, SingleRow};
    use crate::frame::Frame;
    use crate::profile::{CollectProfile, NoProfile, ProfileSink};
    use crate::test_ops::{Failing, Rows};
    use crate::timed::Timed;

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
}
