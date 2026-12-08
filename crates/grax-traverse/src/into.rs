//! Expansion that closes onto an already-bound target.

use grax_core::{Direction, RelTypeId};
use grax_topology::Topology;

use crate::cell::EvalCell;
use crate::cursor::{self, Counted};
use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::profile::ProfileSink;

/// What an [`ExpandInto`] closes onto.
pub enum IntoTarget {
    /// The node bound in this slot.
    Node(usize),
}

/// For each input row, binds into `edge_slot` every relationship (in `direction`, optionally of one
/// type) joining the node in `from` to the target, in the topology's order. A relationship already
/// bound in the current uniqueness scope is examined but skipped (ADR-040).
///
/// The relationship stream opens lazily per input row and is dropped at its end. After the input
/// ends, or after any error, the operator holds nothing and returns `Ok(false)` (crate rule R-F).
pub struct ExpandInto<'t, P, T: Topology + ?Sized> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    topology: &'t T,
    from: usize,
    edge_slot: usize,
    direction: Direction,
    rel_type: Option<RelTypeId>,
    target: IntoTarget,
    stream: Option<Counted<T::Neighbors<'t>>>,
    pushed: bool,
}

impl<'t, P, T: Topology + ?Sized> ExpandInto<'t, P, T> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: OpId,
        input: Box<dyn Operator<P> + 't>,
        topology: &'t T,
        from: usize,
        edge_slot: usize,
        direction: Direction,
        rel_type: Option<RelTypeId>,
        target: IntoTarget,
    ) -> Self {
        Self {
            id,
            input: Some(input),
            topology,
            from,
            edge_slot,
            direction,
            rel_type,
            target,
            stream: None,
            pushed: false,
        }
    }

    fn fuse(&mut self, error: TraverseError) -> TraverseError {
        self.stream = None;
        self.input = None;
        error
    }

    fn open(&self, frame: &Frame) -> Result<Counted<T::Neighbors<'t>>, TraverseError> {
        let from = frame.node_at(self.from)?;
        let into = match self.target {
            IntoTarget::Node(slot) => frame.node_at(slot)?,
        };
        Ok(cursor::connecting(
            self.topology,
            from,
            into,
            self.direction,
            self.rel_type,
        )?)
    }
}

impl<P: ProfileSink, T: Topology + ?Sized> Operator<P> for ExpandInto<'_, P, T> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        // As in `Expand`: the previous row's edge leaves the trail before anything else moves.
        if std::mem::take(&mut self.pushed) {
            frame.pop_edge();
        }
        loop {
            if let Some(stream) = self.stream.as_mut() {
                match stream.next() {
                    Some(Ok(rel)) => {
                        ctx.profile().record_work(self.id, 1);
                        if frame.edge_in_scope(rel.edge) {
                            continue;
                        }
                        frame.set_slot(self.edge_slot, EvalCell::EdgeRef(rel.edge));
                        frame.push_edge(rel.edge);
                        self.pushed = true;
                        ctx.profile().record_row(self.id);
                        return Ok(true);
                    }
                    Some(Err(e)) => return Err(self.fuse(e.into())),
                    None => self.stream = None,
                }
            }
            let Some(input) = self.input.as_mut() else {
                return Ok(false);
            };
            match input.next(frame, ctx) {
                Ok(true) => {}
                Ok(false) => {
                    self.input = None;
                    return Ok(false);
                }
                Err(e) => return Err(self.fuse(e)),
            }
            match self.open(frame) {
                Ok(stream) => self.stream = Some(stream),
                Err(e) => return Err(self.fuse(e)),
            }
        }
    }
}
