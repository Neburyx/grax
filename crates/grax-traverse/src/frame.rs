//! The row a pipeline builds slot by slot.

use grax_core::NodeId;

use crate::cell::EvalCell;
use crate::error::TraverseError;

/// One row under construction: a fixed number of slots, each an [`EvalCell`]. Owned by value by
/// the driver and lent to each operator. p4 (V1-5) adds the used-edge trail and its scope base.
#[derive(Debug)]
pub struct Frame {
    slots: Vec<EvalCell>,
}

impl Frame {
    /// A frame of `total_slots` empty slots. `_max_path_edges` will size the used-edge trail
    /// (V1-5); it is accepted now because consumers already pass it.
    pub fn new(total_slots: usize, _max_path_edges: usize) -> Self {
        Self {
            slots: vec![EvalCell::Empty; total_slots],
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
}
