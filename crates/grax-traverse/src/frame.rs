//! The row a pipeline builds slot by slot.

use grax_core::{EdgeId, NodeId};

use crate::cell::EvalCell;
use crate::error::TraverseError;

/// One row under construction: a fixed number of slots, each an [`EvalCell`]. Owned by value by
/// the driver and lent to each operator.
///
/// It also carries the used-edge trail: the relationships bound by the current chain of
/// expansions. Relationship uniqueness is checked against `trail[scope_base..]`, and `ScopeMark`
/// moves the base so a `WITH` starts a fresh scope.
#[derive(Debug)]
pub struct Frame {
    slots: Vec<EvalCell>,
    trail: Vec<EdgeId>,
    scope_base: usize,
}

impl Frame {
    /// A frame of `total_slots` empty slots. The trail is pre-sized to `max_path_edges`, so
    /// expansions within the path cap never reallocate it.
    pub fn new(total_slots: usize, max_path_edges: usize) -> Self {
        Self {
            slots: vec![EvalCell::Empty; total_slots],
            trail: Vec::with_capacity(max_path_edges),
            scope_base: 0,
        }
    }

    /// The cell in `slot`.
    ///
    /// # Panics
    ///
    /// If `slot` is out of range: slot indices come from the planner, so a bad one is a bug.
    pub fn get(&self, slot: usize) -> &EvalCell {
        &self.slots[slot]
    }

    /// The node bound in `slot`, or `SlotNotNode(slot)` for any other cell.
    ///
    /// # Panics
    ///
    /// If `slot` is out of range, as [`Frame::get`].
    pub fn node_at(&self, slot: usize) -> Result<NodeId, TraverseError> {
        match self.get(slot) {
            EvalCell::NodeRef(id) => Ok(*id),
            _ => Err(TraverseError::SlotNotNode(slot)),
        }
    }

    // V3's expansions add the production push and pop, and check uniqueness against
    // `trail[scope_base..]`.
    pub(crate) fn trail_len(&self) -> usize {
        self.trail.len()
    }

    pub(crate) fn scope_base(&self) -> usize {
        self.scope_base
    }

    pub(crate) fn set_scope_base(&mut self, base: usize) {
        self.scope_base = base;
    }

    /// The synthetic sources' hook; production has no push until V3.
    #[cfg(test)]
    pub(crate) fn push_edge(&mut self, edge: EdgeId) {
        self.trail.push(edge);
    }

    #[cfg(test)]
    pub(crate) fn set_slot(&mut self, slot: usize, cell: EvalCell) {
        self.slots[slot] = cell;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use grax_core::{EdgeId, NodeId, Value};

    use super::Frame;
    use crate::cell::EvalCell;
    use crate::error::TraverseError;

    fn assert_send<T: Send>() {}

    #[test]
    fn new_frames_are_all_empty() {
        assert_send::<Frame>();
        let frame = Frame::new(3, 8);
        assert_eq!(frame.slots.len(), 3);
        for slot in 0..3 {
            assert!(matches!(frame.get(slot), EvalCell::Empty));
        }
        assert!(Frame::new(0, 0).slots.is_empty());
    }

    #[test]
    fn get_returns_the_stored_cell() {
        let mut frame = Frame::new(2, 0);
        frame.slots[1] = EvalCell::Value(Value::Int(7));
        assert!(matches!(frame.get(1), EvalCell::Value(Value::Int(7))));
        assert!(matches!(frame.get(0), EvalCell::Empty));
    }

    #[test]
    fn node_at_accepts_only_node_refs() {
        let mut frame = Frame::new(7, 0);
        frame.slots = vec![
            EvalCell::NodeRef(NodeId(9)),
            EvalCell::Empty,
            EvalCell::Value(Value::Null),
            EvalCell::EdgeRef(EdgeId(1)),
            EvalCell::PathRef {
                nodes: vec![NodeId(9)],
                edges: Vec::new(),
            },
            EvalCell::List(vec![EvalCell::NodeRef(NodeId(9))]),
            EvalCell::Map(BTreeMap::new()),
        ];
        assert_eq!(frame.node_at(0).ok(), Some(NodeId(9)));
        for slot in 1..7 {
            assert!(
                matches!(frame.node_at(slot), Err(TraverseError::SlotNotNode(s)) if s == slot),
                "slot {slot}"
            );
        }
    }

    #[test]
    #[should_panic]
    fn get_panics_out_of_range() {
        Frame::new(3, 0).get(3);
    }

    #[test]
    #[should_panic]
    fn node_at_panics_out_of_range() {
        let _ = Frame::new(3, 0).node_at(3);
    }

    #[test]
    #[should_panic]
    fn an_empty_frame_has_no_slot_zero() {
        Frame::new(0, 0).get(0);
    }

    #[test]
    fn trail_is_presized_and_the_scope_base_starts_at_zero() {
        let frame = Frame::new(2, 8);
        assert_eq!(frame.trail_len(), 0);
        assert!(frame.trail.capacity() >= 8);
        assert_eq!(frame.scope_base(), 0);
    }

    #[test]
    fn trail_grows_and_the_scope_base_is_settable() {
        let mut frame = Frame::new(0, 0);
        frame.push_edge(EdgeId(1));
        frame.push_edge(EdgeId(2));
        assert_eq!(frame.trail_len(), 2);
        frame.set_scope_base(2);
        assert_eq!(frame.scope_base(), 2);
    }
}
