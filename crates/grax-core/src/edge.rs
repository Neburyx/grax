//! Traversal-facing edge types. The `Topology` trait itself lives in `grax-topology` (ADR-023);
//! these value types are shared, so they live in core.

use crate::ids::{EdgeId, NodeId, RelTypeId};

/// Traversal direction. `Both` unions orientations and emits a self-loop once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Direction {
    Outgoing,
    Incoming,
    Both,
}

/// A neighbor produced by a topology scan. `other` (the neighbor id) is producible **without an
/// edge-record fetch** under the P0B-chosen **B + E** layout (ADR-017). `dir` is always the
/// primitive stored orientation (`Outgoing`/`Incoming`, never `Both`); a self-loop deduplicated
/// under `Both` is canonically `Outgoing`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EdgeRef {
    pub edge: EdgeId,
    pub other: NodeId,
    pub ty: RelTypeId,
    pub dir: Direction,
}

impl EdgeRef {
    /// Invariant: a returned `EdgeRef` never reports `Both`.
    pub fn is_primitive(&self) -> bool {
        !matches!(self.dir, Direction::Both)
    }
}
