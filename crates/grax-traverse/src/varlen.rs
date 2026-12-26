//! Variable-length expansion: a depth-first walk over relationship paths.

use std::mem::size_of;

use grax_core::{Direction, EdgeId, MemoryOwner, NodeId, RelTypeId, Reservation, ResourceLimit};
use grax_topology::Topology;

use crate::cell::EvalCell;
use crate::cursor::{self, Counted};
use crate::error::TraverseError;
use crate::exec::{Caps, ExecCtx, OpId, Operator};
use crate::frame::Frame;
use crate::into::BoundSet;
use crate::profile::ProfileSink;

/// Which path ends a [`VarLengthExpand`] emits.
pub enum VarTarget {
    /// Every path end.
    Any,
    /// Only the node bound in this slot, read once per input row.
    Node(usize),
    /// Only members of the set.
    Set(BoundSet),
}

impl VarTarget {
    /// `goal` is the row's node for a `Node` target.
    fn accepts(&self, end: NodeId, goal: Option<NodeId>) -> bool {
        match self {
            VarTarget::Any => true,
            VarTarget::Node(_) => goal == Some(end),
            VarTarget::Set(set) => set.contains(end),
        }
    }
}

/// `Cap("max_path_len")` when a path of `max` relationships is longer than the caps allow.
pub(crate) fn check_path_len(max: usize, caps: Caps) -> Result<(), TraverseError> {
    if max > caps.max_path_len {
        return Err(TraverseError::Cap("max_path_len"));
    }
    Ok(())
}

/// The walk's stack for paths of up to `max` relationships: a stream, an edge and a node per
/// relationship, plus the root node.
fn stack_bytes<S>(max: usize) -> Option<usize> {
    let per_level = size_of::<S>() + size_of::<EdgeId>() + size_of::<NodeId>();
    max.checked_mul(per_level)?.checked_add(size_of::<NodeId>())
}

/// The current path and one open stream per expanded path node.
struct Walk<S> {
    streams: Vec<S>,
    nodes: Vec<NodeId>,
    edges: Vec<EdgeId>,
    goal: Option<NodeId>,
    _reservation: Reservation,
}

/// For each input row, emits every path of `min..=max` relationships (in `direction`, optionally of
/// one type) starting at the node in `from`, depth-first and in pre-order: a path is emitted before
/// its extensions. `to` is bound to the path's end and `path_slot` to the path, its edges in walk
/// order from `from`. A relationship its clause has already bound, or already on
/// the path, is examined but not walked (ADR-040). Only paths whose end the target accepts are
/// emitted (the zero-hop row included); every other end is still walked through.
///
/// The cap on `max` is checked on the first poll, before the input is pulled. The walk holds one
/// stream per expanded path node, and its stack is charged to `MemoryOwner::Query` from the first
/// poll. Control is checked before every step of the walk (not before a zero-hop row). After the
/// input ends, or after any error, the operator holds nothing (a set target included) and returns
/// `Ok(false)` (crate rule R-F).
pub struct VarLengthExpand<'t, P, T: Topology + ?Sized> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    topology: &'t T,
    from: usize,
    to: usize,
    path_slot: usize,
    direction: Direction,
    rel_type: Option<RelTypeId>,
    min: usize,
    max: usize,
    target: Option<VarTarget>,
    /// No maximum was written: `max` is the cap, and a path that would go past it is an error.
    unbounded: bool,
    walk: Option<Walk<Counted<T::Neighbors<'t>>>>,
    clause: u32,
}

impl<'t, P, T: Topology + ?Sized> VarLengthExpand<'t, P, T> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: OpId,
        input: Box<dyn Operator<P> + 't>,
        topology: &'t T,
        from: usize,
        to: usize,
        path_slot: usize,
        direction: Direction,
        rel_type: Option<RelTypeId>,
        min: usize,
        max: usize,
        target: VarTarget,
    ) -> Self {
        Self {
            id,
            input: Some(input),
            topology,
            from,
            to,
            path_slot,
            direction,
            rel_type,
            min,
            max,
            target: Some(target),
            unbounded: false,
            walk: None,
            clause: 0,
        }
    }

    /// The `MATCH` clause this expansion belongs to (0 unless set): it skips only relationships
    /// that clause has bound.
    pub fn in_clause(mut self, clause: u32) -> Self {
        self.clause = clause;
        self
    }

    /// For a pattern with no written maximum, `max` being the cap: `Cap("max_path_len")` when a
    /// walk could go on past `max` relationships, or `min` is above it.
    pub fn unbounded(mut self) -> Self {
        self.unbounded = true;
        self
    }

    /// Whether a relationship not yet on the trail leaves `node`.
    fn goes_on(&self, node: NodeId, frame: &Frame) -> Result<bool, TraverseError> {
        for rel in cursor::adjacent(self.topology, node, self.direction, self.rel_type)? {
            if !frame.edge_in_scope(rel?.edge, self.clause) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The first poll: the cap, then the stack. `Ok(false)` when no path can be emitted.
    fn start(&mut self, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        check_path_len(self.max, ctx.caps())?;
        if self.min > self.max {
            if self.unbounded {
                return Err(TraverseError::Cap("max_path_len"));
            }
            return Ok(false);
        }
        let bytes = stack_bytes::<Counted<T::Neighbors<'t>>>(self.max)
            .ok_or(TraverseError::Cap("max_path_len"))?;
        let reservation = ctx.governor.try_reserve(MemoryOwner::Query, bytes)?;
        let refused = |_| {
            TraverseError::Resource(ResourceLimit {
                owner: MemoryOwner::Query,
                requested: bytes,
                in_use: ctx.governor.in_use(),
                cap: ctx.governor.cap(),
            })
        };
        let mut walk = Walk {
            streams: Vec::new(),
            nodes: Vec::new(),
            edges: Vec::new(),
            goal: None,
            _reservation: reservation,
        };
        walk.streams.try_reserve_exact(self.max).map_err(refused)?;
        walk.nodes
            .try_reserve_exact(self.max + 1)
            .map_err(refused)?;
        walk.edges.try_reserve_exact(self.max).map_err(refused)?;
        self.walk = Some(walk);
        Ok(true)
    }

    fn release(&mut self, frame: &mut Frame) {
        if let Some(walk) = self.walk.take() {
            for _ in &walk.edges {
                frame.pop_edge();
            }
        }
        self.input = None;
        self.target = None;
    }

    fn fuse(&mut self, frame: &mut Frame, error: TraverseError) -> TraverseError {
        self.release(frame);
        error
    }
}

/// Steps back from the path's end, taking its edge off the trail; at the root this ends the row.
fn backtrack<S>(walk: &mut Walk<S>, frame: &mut Frame) {
    if walk.edges.pop().is_some() {
        frame.pop_edge();
    }
    walk.nodes.pop();
}

/// A released operator's target accepts nothing (it is never asked: the walk goes with it).
fn accepts(target: &Option<VarTarget>, end: NodeId, goal: Option<NodeId>) -> bool {
    target.as_ref().is_some_and(|t| t.accepts(end, goal))
}

fn bind<S>(walk: &Walk<S>, frame: &mut Frame, to: usize, path_slot: usize, end: NodeId) {
    frame.set_slot(to, EvalCell::NodeRef(end));
    frame.set_slot(
        path_slot,
        EvalCell::PathRef {
            nodes: walk.nodes.clone(),
            edges: walk.edges.clone(),
        },
    );
}

impl<P: ProfileSink, T: Topology + ?Sized> Operator<P> for VarLengthExpand<'_, P, T> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        if self.walk.is_none() && self.input.is_some() {
            match self.start(ctx) {
                Ok(true) => {}
                Ok(false) => {
                    self.release(frame);
                    return Ok(false);
                }
                Err(e) => return Err(self.fuse(frame, e)),
            }
        }
        loop {
            let Some(walk) = self.walk.as_mut() else {
                return Ok(false);
            };
            let Some(&top) = walk.nodes.last() else {
                let Some(input) = self.input.as_mut() else {
                    return Ok(false);
                };
                match input.next(frame, ctx) {
                    Ok(true) => {}
                    Ok(false) => {
                        self.release(frame);
                        return Ok(false);
                    }
                    Err(e) => return Err(self.fuse(frame, e)),
                }
                let root = match frame.node_at(self.from) {
                    Ok(root) => root,
                    Err(e) => return Err(self.fuse(frame, e)),
                };
                walk.goal = match &self.target {
                    Some(VarTarget::Node(slot)) => match frame.node_at(*slot) {
                        Ok(goal) => Some(goal),
                        Err(e) => return Err(self.fuse(frame, e)),
                    },
                    _ => None,
                };
                walk.nodes.push(root);
                if self.min == 0 && accepts(&self.target, root, walk.goal) {
                    bind(walk, frame, self.to, self.path_slot, root);
                    ctx.profile().record_row(self.id);
                    return Ok(true);
                }
                continue;
            };
            if let Err(e) = ctx.check_control() {
                return Err(self.fuse(frame, e));
            }
            if walk.streams.len() < walk.nodes.len() {
                if walk.edges.len() == self.max {
                    if self.unbounded {
                        match self.goes_on(top, frame) {
                            Ok(false) => {}
                            Ok(true) => {
                                let error = TraverseError::Cap("max_path_len");
                                return Err(self.fuse(frame, error));
                            }
                            Err(e) => return Err(self.fuse(frame, e)),
                        }
                    }
                    let Some(walk) = self.walk.as_mut() else {
                        continue;
                    };
                    backtrack(walk, frame);
                    continue;
                }
                match cursor::adjacent(self.topology, top, self.direction, self.rel_type) {
                    Ok(stream) => walk.streams.push(stream),
                    Err(e) => return Err(self.fuse(frame, e.into())),
                }
            }
            let Some(stream) = walk.streams.last_mut() else {
                continue;
            };
            match stream.next() {
                Some(Ok(rel)) => {
                    ctx.profile().record_work(self.id, 1);
                    if frame.edge_in_scope(rel.edge, self.clause) {
                        continue;
                    }
                    frame.push_edge(rel.edge, self.clause);
                    walk.edges.push(rel.edge);
                    walk.nodes.push(rel.other);
                    if walk.edges.len() >= self.min && accepts(&self.target, rel.other, walk.goal) {
                        bind(walk, frame, self.to, self.path_slot, rel.other);
                        ctx.profile().record_row(self.id);
                        return Ok(true);
                    }
                }
                Some(Err(e)) => return Err(self.fuse(frame, e.into())),
                None => {
                    walk.streams.pop();
                    backtrack(walk, frame);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use grax_core::MemoryGovernor;

    use super::*;
    use crate::cell::EvalCell;
    use crate::exec::Caps;
    use crate::profile::NoProfile;
    use crate::scan::NodesByIds;
    use crate::test_ops::over_graph;

    /// An unbounded walk at its cap goes on by a relationship that another clause has bound.
    #[test]
    fn the_cap_counts_a_relationship_that_another_clause_bound() {
        over_graph("varlen-cap-clause", 3, |g| {
            let governor = MemoryGovernor::new(1 << 20);
            let caps = Caps {
                max_path_len: 1,
                ..Caps::default()
            };
            let ctx: ExecCtx<'_, NoProfile> = ExecCtx::new(&NoProfile, &governor, caps);
            // The only relationship leaving the node at the end of the walk's one step.
            let onward = cursor::adjacent(&g.topo, g.nodes[1], Direction::Outgoing, None)
                .expect("adjacent")
                .next()
                .expect("one relationship")
                .expect("read")
                .edge;
            let input = Box::new(NodesByIds::new(OpId(0), vec![g.nodes[0]], 0));
            let mut walk = VarLengthExpand::new(
                OpId(1),
                input,
                &g.topo,
                0,
                1,
                2,
                Direction::Outgoing,
                None,
                1,
                1,
                VarTarget::Any,
            )
            .in_clause(1)
            .unbounded();
            let mut frame = Frame::new(3, 8);
            frame.push_edge(onward, 0);
            assert!(walk.next(&mut frame, &ctx).expect("the first path"));
            let second = walk.next(&mut frame, &ctx);
            assert!(
                matches!(second, Err(TraverseError::Cap("max_path_len"))),
                "{second:?}"
            );
            assert!(matches!(frame.get(1), EvalCell::NodeRef(_)));
        });
    }
}
