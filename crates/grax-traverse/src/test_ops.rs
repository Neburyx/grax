//! Synthetic operators for the unit tests.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use grax_core::{EdgeId, NodeId};

use crate::cell::EvalCell;
use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::profile::ProfileSink;

/// What a [`Rows`] source saw, shared with the test after the source is boxed.
#[derive(Default)]
pub(crate) struct Seen {
    /// The scope base on entry to each pull.
    pub(crate) bases: RefCell<Vec<usize>>,
    pub(crate) pulls: Cell<usize>,
}

/// Yields `n` rows. Row `k` binds `NodeRef(k)` in slot 0, pushes `k + 1` edges onto the trail and
/// records one row under `id`.
pub(crate) struct Rows {
    pub(crate) id: OpId,
    pub(crate) n: u64,
    pub(crate) sleep: Duration,
    pub(crate) seen: Rc<Seen>,
    next_row: u64,
}

impl Rows {
    pub(crate) fn new(id: OpId, n: u64) -> Self {
        Self {
            id,
            n,
            sleep: Duration::ZERO,
            seen: Rc::default(),
            next_row: 0,
        }
    }
}

impl<P: ProfileSink> Operator<P> for Rows {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        self.seen.pulls.set(self.seen.pulls.get() + 1);
        self.seen.bases.borrow_mut().push(frame.scope_base());
        if self.next_row == self.n {
            return Ok(false);
        }
        let k = self.next_row;
        self.next_row += 1;
        std::thread::sleep(self.sleep);
        frame.set_slot(0, EvalCell::NodeRef(NodeId(k)));
        for e in 0..=k {
            frame.push_edge(EdgeId(k * 10 + e));
        }
        ctx.profile().record_row(self.id);
        Ok(true)
    }
}

pub(crate) struct Failing;

impl<P: ProfileSink> Operator<P> for Failing {
    fn next(&mut self, _frame: &mut Frame, _ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        Err(TraverseError::Dangling("test"))
    }
}
