//! Runs a statement's write clauses before anything reads past them.
//!
//! The write operators are breakers: the first pull performs the whole write. They run only if
//! something pulls them, and an operator above one may end without pulling its input (`LIMIT 0`, a
//! pattern that cannot match, an empty path range). So each write clause is also held by the
//! statement's root, [`AfterWrites`], which pulls every one of them, in clause order, before it
//! pulls the plan.

use std::cell::RefCell;
use std::rc::Rc;

use crate::error::TraverseError;
use crate::exec::{ExecCtx, Operator};
use crate::frame::{Frame, FrameSnapshot};
use crate::profile::ProfileSink;

enum State {
    NotRun,
    /// The first pull's result, not yet handed to the plan: its row, or the end.
    Held(Option<FrameSnapshot>),
    Passing,
}

struct Clause<'t, P> {
    op: Box<dyn Operator<P> + 't>,
    state: State,
}

impl<P: ProfileSink> Clause<'_, P> {
    /// Pulls the write once, keeping what it yielded for the plan.
    fn run(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<(), TraverseError> {
        if !matches!(self.state, State::NotRun) {
            return Ok(());
        }
        self.state = State::Passing;
        // Moved, not copied: `op` keeps the row charged until it is pulled again.
        let held = if self.op.next(frame, ctx)? {
            Some(frame.take_snapshot())
        } else {
            None
        };
        self.state = State::Held(held);
        Ok(())
    }
}

/// One write clause, shared between its place in the plan and the statement's [`AfterWrites`]. It
/// yields what the write yields, whether or not it has already been run.
pub struct WriteClause<'t, P>(Rc<RefCell<Clause<'t, P>>>);

impl<'t, P> WriteClause<'t, P> {
    /// `op` must run its whole write on its first pull, and keep the row it yields charged until
    /// it is pulled again: the clause moves that row aside until the plan asks for it, and charges
    /// nothing itself.
    pub fn new(op: Box<dyn Operator<P> + 't>) -> Self {
        Self(Rc::new(RefCell::new(Clause {
            op,
            state: State::NotRun,
        })))
    }
}

impl<P> Clone for WriteClause<'_, P> {
    fn clone(&self) -> Self {
        Self(Rc::clone(&self.0))
    }
}

impl<P: ProfileSink> Operator<P> for WriteClause<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let mut clause = self.0.borrow_mut();
        match std::mem::replace(&mut clause.state, State::Passing) {
            State::Held(Some(snapshot)) => {
                frame.restore(snapshot);
                Ok(true)
            }
            State::Held(None) => Ok(false),
            State::NotRun | State::Passing => clause.op.next(frame, ctx),
        }
    }
}

/// A statement's root: runs `writes` in order on the first pull, then yields `root`'s rows.
pub struct AfterWrites<'t, P> {
    writes: Vec<WriteClause<'t, P>>,
    /// `None` after an error.
    root: Option<Box<dyn Operator<P> + 't>>,
}

impl<'t, P> AfterWrites<'t, P> {
    pub fn new(writes: Vec<WriteClause<'t, P>>, root: Box<dyn Operator<P> + 't>) -> Self {
        Self {
            writes,
            root: Some(root),
        }
    }
}

impl<P: ProfileSink> Operator<P> for AfterWrites<'_, P> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        let Some(root) = self.root.as_mut() else {
            return Ok(false);
        };
        for write in std::mem::take(&mut self.writes) {
            if let Err(error) = write.0.borrow_mut().run(frame, ctx) {
                self.root = None;
                return Err(error);
            }
        }
        root.next(frame, ctx)
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use grax_core::{CancellationToken, MemoryGovernor, MemoryOwner, NodeId, Value};

    use super::{AfterWrites, WriteClause};
    use crate::cell::EvalCell;
    use crate::eager::Eager;
    use crate::error::TraverseError;
    use crate::exec::{Caps, ExecCtx, OpId, Operator, SingleRow};
    use crate::frame::Frame;
    use crate::pipe::Limit;
    use crate::profile::{NoProfile, ProfileSink};
    use crate::test_ops::Rows;

    const ID: OpId = OpId(0);

    #[test]
    fn a_write_the_plan_never_pulls_is_drained_once() {
        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
        let rows = Rows::new(ID, 3);
        let seen = Rc::clone(&rows.seen);
        let write = WriteClause::new(Box::new(Eager::new(ID, Box::new(rows))));
        let plan = Limit::new(ID, Box::new(write.clone()), 0);
        let mut root = AfterWrites::new(vec![write], Box::new(plan));
        let mut frame = Frame::new(1, 8);
        for _ in 0..2 {
            assert!(!root.next(&mut frame, &ctx).expect("pull"));
            assert_eq!(seen.pulls.get(), 4);
        }
    }

    #[test]
    fn the_plan_gets_every_row_of_a_write_that_has_run() {
        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
        let rows = Rows::new(ID, 3);
        let seen = Rc::clone(&rows.seen);
        let first = WriteClause::new(Box::new(Eager::new(ID, Box::new(rows))));
        let second = WriteClause::new(Box::new(Eager::new(ID, Box::new(first.clone()))));
        let mut root = AfterWrites::new(vec![first, second.clone()], Box::new(second));
        let mut frame = Frame::new(1, 8);
        for k in 0..3 {
            assert!(root.next(&mut frame, &ctx).expect("pull"));
            assert_eq!(frame.node_at(0).expect("node"), NodeId(k));
        }
        assert!(!root.next(&mut frame, &ctx).expect("end"));
        assert_eq!(seen.pulls.get(), 4);
        assert_eq!(gov.in_use(), 0);
    }

    /// The row set aside for the plan is moved out of the frame, and only its buffer charges it.
    #[test]
    fn the_row_kept_for_the_plan_is_charged_once() {
        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
        let write = WriteClause::new(Box::new(Eager::new(ID, Box::new(OneList(true)))));
        let mut frame = Frame::new(1, 0);
        write.0.borrow_mut().run(&mut frame, &ctx).expect("run");
        assert!(matches!(frame.get(0), EvalCell::Empty), "moved, not copied");
        let kept = gov.in_use_by(MemoryOwner::EagerFrontier);
        let mut plan = write.clone();
        assert!(plan.next(&mut frame, &ctx).expect("row"));
        assert_eq!(kept, frame.measured_bytes().expect("measure"));
        drop(plan);
        drop(write);
        assert_eq!(gov.in_use(), 0);
    }

    #[test]
    fn a_cancelled_drain_is_an_error_and_the_plan_is_not_pulled() {
        let gov = MemoryGovernor::new(1 << 20);
        let cancel = CancellationToken::new();
        cancel.cancel();
        let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default()).with_cancel(cancel);
        let write = WriteClause::new(Box::new(Eager::new(ID, Box::new(Rows::new(ID, 3)))));
        let mut root = AfterWrites::new(vec![write], Box::new(SingleRow::new(ID)));
        let mut frame = Frame::new(1, 8);
        assert!(matches!(
            root.next(&mut frame, &ctx),
            Err(TraverseError::Cancelled)
        ));
        assert!(!root.next(&mut frame, &ctx).expect("fused"));
    }

    /// One row holding a long list, then the end. It charges nothing itself.
    struct OneList(bool);

    impl<P: ProfileSink> Operator<P> for OneList {
        fn next(
            &mut self,
            frame: &mut Frame,
            _ctx: &ExecCtx<'_, P>,
        ) -> Result<bool, TraverseError> {
            let first = std::mem::replace(&mut self.0, false);
            if first {
                let items = vec![EvalCell::Value(Value::Int(1)); 1000];
                frame.set_slot(0, EvalCell::List(items));
            }
            Ok(first)
        }
    }

    #[test]
    fn the_replayed_row_stays_charged() {
        let gov = MemoryGovernor::new(1 << 20);
        let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
        let mut write = WriteClause::new(Box::new(Eager::new(ID, Box::new(OneList(true)))));
        let mut frame = Frame::new(1, 0);
        write.0.borrow_mut().run(&mut frame, &ctx).expect("run");
        assert!(write.next(&mut frame, &ctx).expect("row"));
        assert_eq!(
            gov.in_use_by(MemoryOwner::EagerFrontier),
            frame.measured_bytes().expect("measure")
        );

        assert!(!write.next(&mut frame, &ctx).expect("end"));
        assert_eq!(gov.in_use(), 0);
        assert!(matches!(frame.get(0), EvalCell::Empty));
        frame.set_slot(0, EvalCell::NodeRef(NodeId(7)));
        for _ in 0..2 {
            assert!(!write.next(&mut frame, &ctx).expect("past the end"));
            assert!(matches!(frame.get(0), EvalCell::NodeRef(NodeId(7))));
        }
    }

    /// Two write clauses over one large row hold two copies of it at most: the row the first one
    /// keeps, moved into the frame for the second, and the second's buffered copy.
    #[test]
    fn two_clauses_hold_a_large_row_twice_at_most() {
        let mut frame = Frame::new(1, 0);
        frame.set_slot(
            0,
            EvalCell::List(vec![EvalCell::Value(Value::Int(1)); 1000]),
        );
        let row = frame.measured_bytes().expect("measure");
        for cap in [2 * row, 2 * row - 1] {
            let gov = MemoryGovernor::new(cap);
            let ctx = ExecCtx::new(&NoProfile, &gov, Caps::default());
            let source = Eager::new(ID, Box::new(OneList(true)));
            let first = WriteClause::new(Box::new(source));
            let second = WriteClause::new(Box::new(Eager::new(ID, Box::new(first.clone()))));
            let mut root = AfterWrites::new(vec![first, second.clone()], Box::new(second));
            let mut frame = Frame::new(1, 0);
            let got = root.next(&mut frame, &ctx);
            if cap < 2 * row {
                assert!(matches!(got, Err(TraverseError::Resource(_))), "{got:?}");
                continue;
            }
            assert!(got.expect("both copies fit"));
            assert_eq!(gov.in_use_by(MemoryOwner::EagerFrontier), row);
            assert!(!root.next(&mut frame, &ctx).expect("end"));
            assert_eq!(gov.in_use(), 0);
            assert!(matches!(frame.get(0), EvalCell::Empty));
        }
    }
}
