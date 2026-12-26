//! Expansion that closes onto an already-bound target: one bound node, or membership in a
//! governor-charged set of candidates.

use std::collections::HashSet;
use std::mem::size_of;

use grax_core::{
    Direction, MemoryGovernor, MemoryOwner, NodeId, RelTypeId, Reservation, ResourceLimit,
};
use grax_topology::Topology;

use crate::cell::EvalCell;
use crate::cursor::{self, Counted};
use crate::error::TraverseError;
use crate::exec::{ExecCtx, OpId, Operator, Pace};
use crate::frame::Frame;
use crate::profile::ProfileSink;

/// A set of candidate nodes, charged to `MemoryOwner::Query` for as long as it lives.
pub struct BoundSet {
    members: HashSet<NodeId>,
    _reservation: Reservation,
}

impl BoundSet {
    /// Builds the set from `ids` (duplicates collapse). The table's memory is reserved before it is
    /// allocated: a governor refusal is `Resource(_)` with nothing grown, and a size that cannot be
    /// computed is `Cap("bound-set candidate capacity overflow")`.
    pub fn build(ids: Vec<NodeId>, governor: &MemoryGovernor) -> Result<BoundSet, TraverseError> {
        let bytes = bound_set_bytes(ids.len())?;
        let reservation = governor.try_reserve(MemoryOwner::Query, bytes)?;
        let mut members = HashSet::new();
        members.try_reserve(ids.len()).map_err(|_| {
            TraverseError::Resource(ResourceLimit {
                owner: MemoryOwner::Query,
                requested: bytes,
                in_use: governor.in_use(),
                cap: governor.cap(),
            })
        })?;
        members.extend(ids);
        Ok(BoundSet {
            members,
            _reservation: reservation,
        })
    }

    pub(crate) fn contains(&self, node: NodeId) -> bool {
        self.members.contains(&node)
    }
}

// The bound counts no alignment padding, which holds only while a `NodeId` is 8-byte sized.
const _: () = assert!(size_of::<NodeId>() == 8);

/// An upper bound on the hashed table for `len` entries: at least twice `len` buckets (the load
/// factor is 7/8 and the bucket count a power of two), each a `NodeId` and a control byte, plus one
/// trailing control group.
pub(crate) fn bound_set_bytes(len: usize) -> Result<usize, TraverseError> {
    const CONTROL_GROUP: usize = 16;
    len.checked_mul(2)
        .map(|buckets| buckets.max(4))
        .and_then(usize::checked_next_power_of_two)
        .and_then(|buckets| buckets.checked_mul(size_of::<NodeId>() + 1))
        .and_then(|bytes| bytes.checked_add(CONTROL_GROUP))
        .ok_or(TraverseError::Cap("bound-set candidate capacity overflow"))
}

/// What an [`ExpandInto`] closes onto.
pub enum IntoTarget {
    /// The node bound in this slot.
    Node(usize),
    /// Any member of `set`, bound into `to_slot`.
    Set { set: BoundSet, to_slot: usize },
}

/// For each input row, binds into `edge_slot` every relationship (in `direction`, optionally of one
/// type) joining the node in `from` to the target, in the topology's order. A relationship its
/// clause has already bound is examined but skipped (ADR-040), as is one whose other
/// end is not a member of a set target.
///
/// The relationship stream opens lazily per input row and is dropped at its end. After the input
/// ends, or after any error, the operator holds nothing (a set target included) and returns
/// `Ok(false)` (crate rule R-F).
pub struct ExpandInto<'t, P, T: Topology + ?Sized> {
    id: OpId,
    input: Option<Box<dyn Operator<P> + 't>>,
    topology: &'t T,
    from: usize,
    edge_slot: usize,
    direction: Direction,
    rel_type: Option<RelTypeId>,
    target: Option<IntoTarget>,
    stream: Option<Counted<T::Neighbors<'t>>>,
    pushed: bool,
    clause: u32,
    pace: Pace,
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
            target: Some(target),
            stream: None,
            pushed: false,
            clause: 0,
            pace: Pace::default(),
        }
    }

    /// The `MATCH` clause this expansion belongs to (0 unless set): it skips only relationships
    /// that clause has bound.
    pub fn in_clause(mut self, clause: u32) -> Self {
        self.clause = clause;
        self
    }

    fn release(&mut self) {
        self.stream = None;
        self.input = None;
        self.target = None;
    }

    fn fuse(&mut self, error: TraverseError) -> TraverseError {
        self.release();
        error
    }

    fn open(&self, frame: &Frame) -> Result<Counted<T::Neighbors<'t>>, TraverseError> {
        let from = frame.node_at(self.from)?;
        let stream = match &self.target {
            Some(IntoTarget::Node(slot)) => cursor::connecting(
                self.topology,
                from,
                frame.node_at(*slot)?,
                self.direction,
                self.rel_type,
            ),
            Some(IntoTarget::Set { .. }) => {
                cursor::adjacent(self.topology, from, self.direction, self.rel_type)
            }
            // The target is cleared only together with the input, so this never opens.
            None => return Err(TraverseError::Dangling("released expand-into target")),
        };
        Ok(stream?)
    }
}

impl<P: ProfileSink, T: Topology + ?Sized> Operator<P> for ExpandInto<'_, P, T> {
    fn next(&mut self, frame: &mut Frame, ctx: &ExecCtx<'_, P>) -> Result<bool, TraverseError> {
        // As in `Expand`: the previous row's edge leaves the trail before anything else moves.
        if std::mem::take(&mut self.pushed) {
            frame.pop_edge();
        }
        loop {
            if self.input.is_some() {
                if let Err(e) = self.pace.turn(ctx) {
                    return Err(self.fuse(e));
                }
            }
            if let Some(stream) = self.stream.as_mut() {
                match stream.next() {
                    Some(Ok(rel)) => {
                        ctx.profile().record_work(self.id, 1);
                        if frame.edge_in_scope(rel.edge, self.clause) {
                            continue;
                        }
                        if let Some(IntoTarget::Set { set, to_slot }) = &self.target {
                            if !set.contains(rel.other) {
                                continue;
                            }
                            frame.set_slot(*to_slot, EvalCell::NodeRef(rel.other));
                        }
                        frame.set_slot(self.edge_slot, EvalCell::EdgeRef(rel.edge));
                        frame.push_edge(rel.edge, self.clause);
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
                    self.release();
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

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::mem::size_of;

    use grax_core::{MemoryGovernor, MemoryOwner, NodeId};

    use super::{bound_set_bytes, BoundSet};
    use crate::error::TraverseError;

    fn ids(raw: &[u64]) -> Vec<NodeId> {
        raw.iter().copied().map(NodeId).collect()
    }

    #[test]
    fn build_reserves_the_sized_bytes_until_drop() {
        let gov = MemoryGovernor::new(1 << 20);
        let _held = gov.try_reserve(MemoryOwner::Query, 100).expect("held");
        let set = BoundSet::build(ids(&[1, 2, 2, 3]), &gov).expect("build");
        let bytes = bound_set_bytes(4).expect("size");
        assert_eq!(gov.in_use_by(MemoryOwner::Query), 100 + bytes);
        drop(set);
        assert_eq!(gov.in_use_by(MemoryOwner::Query), 100, "released on drop");
    }

    #[test]
    fn duplicates_collapse_and_membership_holds() {
        let gov = MemoryGovernor::new(1 << 20);
        let set = BoundSet::build(ids(&[1, 2, 2, 3]), &gov).expect("build");
        assert_eq!(set.members.len(), 3);
        for n in 1..=3 {
            assert!(set.contains(NodeId(n)), "{n}");
        }
        assert!(!set.contains(NodeId(4)));
        let empty = BoundSet::build(Vec::new(), &gov).expect("build");
        assert!(!empty.contains(NodeId(1)));
    }

    /// hashbrown's bucket count for a table of this usable capacity (inverse of its 7/8 rule).
    fn buckets_for(capacity: usize) -> usize {
        match capacity {
            0 => 0,
            1..=3 => 4,
            4..=7 => 8,
            _ => (capacity * 8 / 7).next_power_of_two(),
        }
    }

    #[test]
    fn the_charge_covers_the_table() {
        for len in 0..=200 {
            let buckets = buckets_for(HashSet::<NodeId>::with_capacity(len).capacity());
            // Buckets of a `NodeId` and a control byte, plus one trailing 16-byte control group.
            let table = if buckets == 0 {
                0
            } else {
                buckets * (size_of::<NodeId>() + 1) + 16
            };
            let bytes = bound_set_bytes(len).expect("size");
            assert!(table <= bytes, "{len}: table {table} > charge {bytes}");
        }
    }

    #[test]
    fn sizing_overflow_is_the_capacity_cap() {
        for len in [usize::MAX / 2, usize::MAX] {
            assert!(
                matches!(
                    bound_set_bytes(len),
                    Err(TraverseError::Cap("bound-set candidate capacity overflow"))
                ),
                "{len}"
            );
        }
    }

    #[test]
    fn a_refusal_is_a_resource_error_with_nothing_grown() {
        let bytes = bound_set_bytes(3).expect("size");
        let gov = MemoryGovernor::new(100 + bytes - 1);
        let _held = gov.try_reserve(MemoryOwner::Query, 100).expect("held");
        match BoundSet::build(ids(&[1, 2, 3]), &gov) {
            Err(TraverseError::Resource(limit)) => assert_eq!(limit.owner, MemoryOwner::Query),
            Err(other) => panic!("unexpected error {other:?}"),
            Ok(_) => panic!("built past the cap"),
        }
        assert_eq!(gov.in_use(), 100, "nothing grown");

        let gov = MemoryGovernor::new(100 + bytes);
        let _held = gov.try_reserve(MemoryOwner::Query, 100).expect("held");
        assert!(
            BoundSet::build(ids(&[1, 2, 3]), &gov).is_ok(),
            "exactly fits"
        );
    }
}
