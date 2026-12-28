//! The row a pipeline builds slot by slot.

use std::fmt;
use std::mem::size_of;

use grax_core::resultcell::value_extra_bytes;
use grax_core::{EdgeId, MemoryGovernor, MemoryOwner, NodeId, Reservation, Value};

use crate::cell::EvalCell;
use crate::error::TraverseError;
use crate::preflight::{deeper, value_depth};

/// One row under construction: a fixed number of slots, each an [`EvalCell`]. Owned by value by
/// the driver and lent to each operator.
///
/// It also carries the used-edge trail: the relationships bound by the current chain of
/// expansions, each with the number of the `MATCH` clause that bound it. A clause uses a
/// relationship once: uniqueness is checked against the entries of `trail[scope_base..]` with the
/// expansion's own clause number, and `ScopeMark` moves the base so a `WITH` starts a fresh scope.
#[derive(Debug)]
pub struct Frame {
    slots: Vec<EvalCell>,
    trail: Vec<TrailEdge>,
    scope_base: usize,
    /// What the values that a projection wrote into slots are charged.
    held: Option<Box<Held>>,
}

/// The charge for the values a projection wrote, kept by slot: a value's charge is released when
/// its slot is overwritten or cleared, and all of them with the frame. A value that an operator
/// moves or restores into a slot is charged by that operator and is not counted here.
struct Held {
    reservation: Reservation,
    by_slot: Vec<usize>,
    /// The bytes of the values: those in `by_slot` and the `pending` ones.
    used: usize,
    /// Charged for a row that is being evaluated and is not in its slots yet.
    pending: usize,
}

/// A reservation that exceeds what is used by no more than this is not reduced, so that rows of
/// about the same size do not each go to the governor.
const KEPT_BYTES: usize = 64 << 10;

impl Held {
    fn release(&mut self, bytes: usize) {
        self.used = self.used.saturating_sub(bytes);
        let surplus = self.reservation.bytes().saturating_sub(self.used);
        if surplus > KEPT_BYTES {
            self.reservation.shrink(surplus);
        }
    }

    fn release_slot(&mut self, slot: usize) {
        let bytes = std::mem::take(&mut self.by_slot[slot]);
        if bytes > 0 {
            self.release(bytes);
        }
    }

    /// Releases everything, what was charged ahead included, and keeps no surplus: the row is
    /// gone, not being replaced.
    fn release_all(&mut self) {
        self.by_slot.fill(0);
        self.used = 0;
        self.pending = 0;
        self.reservation.shrink(self.reservation.bytes());
    }
}

impl fmt::Debug for Held {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Held")
    }
}

/// A trail entry: a relationship and the clause that bound it.
pub(crate) type TrailEdge = (EdgeId, u32);

impl Frame {
    /// A frame of `total_slots` empty slots. The trail is pre-sized to `max_path_edges`, so
    /// expansions within the path cap never reallocate it.
    pub fn new(total_slots: usize, max_path_edges: usize) -> Self {
        Self {
            slots: vec![EvalCell::Empty; total_slots],
            trail: Vec::with_capacity(max_path_edges),
            scope_base: 0,
            held: None,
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

    pub(crate) fn trail_len(&self) -> usize {
        self.trail.len()
    }

    pub(crate) fn scope_base(&self) -> usize {
        self.scope_base
    }

    pub(crate) fn set_scope_base(&mut self, base: usize) {
        self.scope_base = base;
    }

    /// Records `edge` as bound by an expansion of `clause`; the expansion pops it before it
    /// advances again.
    pub(crate) fn push_edge(&mut self, edge: EdgeId, clause: u32) {
        self.trail.push((edge, clause));
    }

    pub(crate) fn pop_edge(&mut self) {
        self.trail.pop();
    }

    /// Whether `clause` has already bound `edge` in the current uniqueness scope,
    /// `trail[scope_base..]`.
    pub(crate) fn edge_in_scope(&self, edge: EdgeId, clause: u32) -> bool {
        self.trail
            .get(self.scope_base..)
            .is_some_and(|scope| scope.contains(&(edge, clause)))
    }

    #[cfg(test)]
    pub(crate) fn trail(&self) -> Vec<EdgeId> {
        self.trail.iter().map(|&(edge, _)| edge).collect()
    }

    pub(crate) fn set_slot(&mut self, slot: usize, cell: EvalCell) {
        self.slots[slot] = cell;
        if let Some(held) = &mut self.held {
            held.release_slot(slot);
        }
    }

    /// Charges `bytes` for a value that is about to go into a slot, ahead of
    /// [`set_held`](Self::set_held).
    pub(crate) fn hold_pending(
        &mut self,
        bytes: usize,
        governor: &MemoryGovernor,
    ) -> Result<(), TraverseError> {
        let held = match &mut self.held {
            Some(held) => held,
            none => none.insert(Box::new(Held {
                reservation: governor.try_reserve(MemoryOwner::Query, 0)?,
                by_slot: vec![0; self.slots.len()],
                used: 0,
                pending: 0,
            })),
        };
        let used = held.used.saturating_add(bytes);
        if used > held.reservation.bytes() {
            held.reservation.try_grow(used - held.reservation.bytes())?;
        }
        held.used = used;
        held.pending = held.pending.saturating_add(bytes);
        Ok(())
    }

    /// Releases what was charged ahead for values that will not be written.
    pub(crate) fn abandon_pending(&mut self) {
        if let Some(held) = &mut self.held {
            let bytes = std::mem::take(&mut held.pending);
            held.release(bytes);
        }
    }

    /// [`set_slot`](Self::set_slot) of a value whose `bytes` were charged ahead.
    pub(crate) fn set_held(&mut self, slot: usize, cell: EvalCell, bytes: usize) {
        self.set_slot(slot, cell);
        if bytes > 0 {
            if let Some(held) = &mut self.held {
                held.pending = held.pending.saturating_sub(bytes);
                held.by_slot[slot] = bytes;
            }
        }
    }

    /// Empties every slot, keeping the trail and the scope base: an operator that charged the row
    /// in the frame does this before it releases the charge at its end.
    pub(crate) fn clear_slots(&mut self) {
        self.slots.fill(EvalCell::Empty);
        if let Some(held) = &mut self.held {
            held.release_all();
        }
    }

    pub(crate) fn snapshot(&self) -> FrameSnapshot {
        FrameSnapshot {
            slots: self.slots.clone(),
            trail: self.trail.clone(),
            scope_base: self.scope_base,
        }
    }

    /// [`snapshot`](Self::snapshot) without the copy: the frame is left empty until it is restored,
    /// and the charge for its values goes with them.
    pub(crate) fn take_snapshot(&mut self) -> TakenRow {
        let empty = vec![EvalCell::Empty; self.slots.len()];
        let trail = self.trail.clone();
        self.trail.clear();
        TakenRow {
            snapshot: FrameSnapshot {
                slots: std::mem::replace(&mut self.slots, empty),
                trail,
                scope_base: self.scope_base,
            },
            held: self.held.take(),
        }
    }

    /// Puts back a row that [`take_snapshot`](Self::take_snapshot) moved out, with its charge.
    pub(crate) fn restore_taken(&mut self, row: TakenRow) {
        self.restore(row.snapshot);
        self.held = row.held;
    }

    /// Puts `snap` back, refilling the trail in place so its pre-sized capacity is kept.
    pub(crate) fn restore(&mut self, snap: FrameSnapshot) {
        self.slots = snap.slots;
        // Whoever kept the row charged it.
        if let Some(held) = &mut self.held {
            held.release_all();
        }
        self.trail.clear();
        self.trail.extend_from_slice(&snap.trail);
        self.scope_base = snap.scope_base;
    }

    /// The bytes a snapshot of this frame holds, for `EagerFrontier` accounting. Nesting past
    /// `MAX_RESULT_NESTING_DEPTH` is refused, as in preflight.
    pub(crate) fn measured_bytes(&self) -> Result<usize, TraverseError> {
        let mut total = self.slots.len().saturating_mul(size_of::<EvalCell>());
        for cell in &self.slots {
            total = total.saturating_add(cell_bytes(cell, 0)?);
        }
        Ok(total.saturating_add(self.trail.len().saturating_mul(size_of::<TrailEdge>())))
    }
}

/// A frame's slots, trail and scope base, as `Eager` buffers them.
pub(crate) struct FrameSnapshot {
    slots: Vec<EvalCell>,
    trail: Vec<TrailEdge>,
    scope_base: usize,
}

/// A row moved out of its frame, and the charge for its values.
pub(crate) struct TakenRow {
    snapshot: FrameSnapshot,
    held: Option<Box<Held>>,
}

impl FrameSnapshot {
    pub(crate) fn slots(&self) -> &[EvalCell] {
        &self.slots
    }
}

pub(crate) fn cell_bytes(cell: &EvalCell, depth: usize) -> Result<usize, TraverseError> {
    measure(cell, Some(depth))
}

/// The bytes `cell` holds beyond its own size, as a charge counts them: the length of each text,
/// byte string and map key, and a slot for each element or entry of a list or map. As
/// [`cell_bytes`], with no limit on nesting.
pub fn cell_size(cell: &EvalCell) -> usize {
    match cell {
        EvalCell::Empty | EvalCell::NodeRef(_) | EvalCell::EdgeRef(_) => 0,
        EvalCell::Value(Value::Null | Value::Bool(_) | Value::Int(_) | Value::Float(_)) => 0,
        // Only the limit on nesting can fail.
        _ => measure(cell, None).unwrap_or(usize::MAX),
    }
}

/// With `depth`, nesting past `MAX_RESULT_NESTING_DEPTH` is refused.
fn measure(cell: &EvalCell, depth: Option<usize>) -> Result<usize, TraverseError> {
    Ok(match cell {
        EvalCell::Empty | EvalCell::NodeRef(_) | EvalCell::EdgeRef(_) => 0,
        EvalCell::Value(value) => {
            if let Some(depth) = depth {
                value_depth(value, depth)?;
            }
            value_extra_bytes(value)
        }
        EvalCell::PathRef { nodes, edges } => nodes
            .len()
            .saturating_mul(size_of::<NodeId>())
            .saturating_add(edges.len().saturating_mul(size_of::<EdgeId>())),
        EvalCell::List(items) => {
            let mut total = 0usize;
            for item in items {
                let inner = depth.map(deeper).transpose()?;
                total = total
                    .saturating_add(size_of::<EvalCell>())
                    .saturating_add(measure(item, inner)?);
            }
            total
        }
        EvalCell::Map(map) => {
            let mut total = 0usize;
            for (key, value) in map {
                let inner = depth.map(deeper).transpose()?;
                total = total
                    .saturating_add(size_of::<String>())
                    .saturating_add(key.len())
                    .saturating_add(size_of::<EvalCell>())
                    .saturating_add(measure(value, inner)?);
            }
            total
        }
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use grax_core::{EdgeId, MemoryGovernor, NodeId, Value};

    use std::mem::size_of;

    use super::{Frame, TrailEdge};
    use crate::cell::EvalCell;
    use crate::error::TraverseError;

    fn assert_send<T: Send>() {}

    fn held(frame: &mut Frame, slot: usize, bytes: usize, governor: &MemoryGovernor) {
        frame.hold_pending(bytes, governor).expect("charge");
        frame.set_held(slot, EvalCell::Value(Value::Int(0)), bytes);
    }

    #[test]
    fn a_held_charge_goes_with_its_value() {
        let gov = MemoryGovernor::new(1 << 30);
        let mut frame = Frame::new(3, 0);
        held(&mut frame, 0, 100_000, &gov);
        held(&mut frame, 1, 200_000, &gov);
        assert_eq!(gov.in_use(), 300_000);

        // A small surplus is kept for the next row, a large one is given back.
        frame.set_slot(0, EvalCell::Empty);
        assert_eq!(gov.in_use(), 200_000);
        held(&mut frame, 0, 1_000, &gov);
        frame.set_slot(0, EvalCell::Empty);
        assert_eq!(gov.in_use(), 201_000);

        // A copy is its keeper's to charge, and restoring one replaces what was held.
        let copy = frame.snapshot();
        frame.restore(copy);
        assert_eq!(gov.in_use(), 0);

        // A row moved out keeps its charge.
        held(&mut frame, 2, 100_000, &gov);
        let row = frame.take_snapshot();
        frame.set_slot(2, EvalCell::Empty);
        assert_eq!(gov.in_use(), 100_000);
        frame.restore_taken(row);
        assert_eq!(gov.in_use(), 100_000);
        frame.clear_slots();
        assert_eq!(gov.in_use(), 0);

        // So does what was charged ahead for a row that never reached its slots.
        frame.hold_pending(100_000, &gov).expect("charge");
        frame.clear_slots();
        assert_eq!(gov.in_use(), 0);
        let copy = frame.snapshot();
        frame.hold_pending(100_000, &gov).expect("charge");
        frame.restore(copy);
        assert_eq!(gov.in_use(), 0);
    }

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
        frame.push_edge(EdgeId(1), 0);
        frame.push_edge(EdgeId(2), 0);
        assert_eq!(frame.trail_len(), 2);
        assert!(frame.edge_in_scope(EdgeId(1), 0) && frame.edge_in_scope(EdgeId(2), 0));
        frame.set_scope_base(1);
        assert!(
            !frame.edge_in_scope(EdgeId(1), 0),
            "below the base is out of scope"
        );
        assert!(frame.edge_in_scope(EdgeId(2), 0));
        frame.pop_edge();
        assert_eq!(frame.trail(), [EdgeId(1)]);
        assert!(!frame.edge_in_scope(EdgeId(2), 0));
        frame.set_scope_base(2);
        assert_eq!(frame.scope_base(), 2);
        assert!(
            !frame.edge_in_scope(EdgeId(1), 0),
            "a base past the end is an empty scope"
        );
    }

    #[test]
    fn snapshot_and_restore_round_trip() {
        let mut frame = Frame::new(4, 8);
        frame.set_slot(0, EvalCell::NodeRef(NodeId(4)));
        frame.set_slot(1, EvalCell::Value(Value::Str("kept".to_owned())));
        frame.set_slot(
            2,
            EvalCell::PathRef {
                nodes: vec![NodeId(1), NodeId(2)],
                edges: vec![EdgeId(5)],
            },
        );
        let mut map = BTreeMap::new();
        map.insert("k".to_owned(), EvalCell::Value(Value::Int(3)));
        frame.set_slot(3, EvalCell::Map(map));
        frame.push_edge(EdgeId(1), 0);
        frame.push_edge(EdgeId(2), 0);
        frame.set_scope_base(1);
        let snap = frame.snapshot();

        frame.set_slot(0, EvalCell::Empty);
        frame.set_slot(1, EvalCell::NodeRef(NodeId(9)));
        frame.set_slot(2, EvalCell::Empty);
        frame.set_slot(3, EvalCell::Value(Value::Null));
        frame.push_edge(EdgeId(3), 0);
        frame.set_scope_base(3);
        frame.restore(snap);

        assert!(matches!(frame.get(0), EvalCell::NodeRef(NodeId(4))));
        assert!(matches!(frame.get(1), EvalCell::Value(Value::Str(s)) if s == "kept"));
        assert!(matches!(
            frame.get(2),
            EvalCell::PathRef { nodes, edges }
                if nodes == &[NodeId(1), NodeId(2)] && edges == &[EdgeId(5)]
        ));
        assert!(matches!(
            frame.get(3),
            EvalCell::Map(m) if m.len() == 1 && matches!(m.get("k"), Some(EvalCell::Value(Value::Int(3))))
        ));
        assert_eq!(frame.trail(), [EdgeId(1), EdgeId(2)]);
        assert_eq!(frame.scope_base(), 1);
        assert!(frame.trail.capacity() >= 8, "the pre-sized trail is kept");
    }

    fn wrapped(levels: usize) -> EvalCell {
        (0..levels).fold(EvalCell::Value(Value::Int(1)), |cell, _| {
            EvalCell::List(vec![cell])
        })
    }

    #[test]
    fn the_measure_is_exact_and_bounded() {
        let cell = size_of::<EvalCell>();
        let mut frame = Frame::new(6, 4);
        frame.set_slot(1, EvalCell::NodeRef(NodeId(1)));
        frame.set_slot(2, EvalCell::Value(Value::Str("abcde".to_owned())));
        frame.set_slot(
            3,
            EvalCell::PathRef {
                nodes: vec![NodeId(1), NodeId(2)],
                edges: vec![EdgeId(7)],
            },
        );
        frame.set_slot(
            4,
            EvalCell::List(vec![
                EvalCell::EdgeRef(EdgeId(7)),
                EvalCell::Value(Value::Bytes(vec![0; 3])),
            ]),
        );
        let mut map = BTreeMap::new();
        map.insert(
            "key".to_owned(),
            EvalCell::Value(Value::Str("xy".to_owned())),
        );
        frame.set_slot(5, EvalCell::Map(map));
        for e in 0..3 {
            frame.push_edge(EdgeId(e), 0);
        }
        let expected = 6 * cell
            + 5
            + (2 * size_of::<NodeId>() + size_of::<EdgeId>())
            + (2 * cell + 3)
            + (size_of::<String>() + 3 + cell + 2)
            + 3 * size_of::<TrailEdge>();
        assert_eq!(frame.measured_bytes().expect("measure"), expected);

        let mut deep = Frame::new(1, 0);
        deep.set_slot(0, wrapped(64));
        assert!(deep.measured_bytes().is_ok());
        deep.set_slot(0, wrapped(65));
        assert!(matches!(
            deep.measured_bytes(),
            Err(TraverseError::Cap("max_result_nesting_depth"))
        ));
    }
}
