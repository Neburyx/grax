//! The CLI's rendering error, distinguishing an unresolved schema name, a genuine storage read
//! failure, an invalid path structure, and a machine (JSON/NDJSON) rendering failure.

use grax::{EdgeId, NodeId};

/// A path could not be hydrated or rendered because its structure or referenced records are
/// invalid, distinct from a missing dictionary name or a genuine storage read failure.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum PathRenderError {
    /// The selected [`crate::RenderSource`]'s `node` method returned `Ok(None)` for a node id the
    /// path references — the whole record is gone, not merely one of its schema names.
    #[error("path references missing node {0}")]
    MissingNode(NodeId),
    /// The selected [`crate::RenderSource`]'s `edge` method returned `Ok(None)` for an edge id the
    /// path references.
    #[error("path references missing edge {0}")]
    MissingEdge(EdgeId),
    /// The path's `nodes`/`edges` vectors do not satisfy `nodes.len() == edges.len() + 1`.
    #[error("invalid path shape: {nodes} nodes for {edges} edges")]
    LengthMismatch { nodes: usize, edges: usize },
    /// The hydrated edge at `index` connects neither `(preceding, following)` nor
    /// `(following, preceding)` — the path's positioning is inconsistent with the edge's actual
    /// stored endpoints, so no direction can be honored without fabricating topology.
    #[error(
        "path segment {index} positions edge {edge} ({src} -> {dst}) between {preceding} and {following}"
    )]
    InconsistentSegment {
        index: usize,
        edge: EdgeId,
        preceding: NodeId,
        following: NodeId,
        src: NodeId,
        dst: NodeId,
    },
}

/// A rendering operation that requires resolving a schema name, reading storage, hydrating a
/// path, or encoding machine output failed.
///
/// The five variants are never conflated: [`RenderError::UnresolvedName`] means the referenced id
/// has no name in the catalog (`Ok(None)`); [`RenderError::Storage`] means a genuine storage-layer
/// read failure (`Err(grax_storage::StorageError)`) — an I/O or admission failure, not an absence —
/// **regardless of which [`crate::RenderSource`] implementer produced it**: a committed
/// [`grax_storage::Database`]'s own inherent methods already return this type directly, and a live
/// [`grax::WriteTxn`]'s own inherent `node`/`edge` (Phase 6 Slice 4c, Story 3) return it wrapped in
/// [`grax::Error::Storage`], which the `From<grax::Error>` impl below unwraps back into this same
/// variant — so a name-lookup failure (which always surfaces as a raw `StorageError`, via
/// [`grax_storage::Catalog`]'s own trait methods, regardless of backing) and a hydration failure
/// through a `WriteTxn` classify identically, rather than depending on which `RenderSource` happened
/// to produce them. [`RenderError::Facade`] exists only for the (today unreachable through this
/// crate's own call sites, but not assumed impossible) case of a [`grax::Error`] variant that is
/// *not* [`grax::Error::Storage`] — the `From` impl handles it explicitly rather than panicking, in
/// case `grax::WriteTxn::node`/`.edge`'s own contract ever admits another failure mode.
/// [`RenderError::InvalidPath`] means a whole graph record a path references is gone, or the path's
/// structure/topology is invalid — neither a missing name nor a storage read failure. Every
/// `WireError` reaching [`RenderError::UnresolvedName`] in this crate is specifically a
/// [`grax_wire::WireError::UnresolvedName`]. [`RenderError::Machine`] wraps a JSON or NDJSON
/// rendering failure from the machine-presentation seam (sub-slice 3b).
#[derive(Debug, thiserror::Error)]
pub enum RenderError {
    #[error(transparent)]
    UnresolvedName(#[from] grax_wire::WireError),
    #[error(transparent)]
    Storage(#[from] grax_storage::StorageError),
    /// A [`grax::Error`] that is not itself [`grax::Error::Storage`] (see the enum-level doc
    /// comment) — never constructed directly via `#[from]`; see the `From<grax::Error>` impl below.
    #[error(transparent)]
    Facade(grax::Error),
    #[error(transparent)]
    InvalidPath(#[from] PathRenderError),
    /// A JSON or NDJSON rendering failure (sub-slice 3b).
    #[error(transparent)]
    Machine(#[from] crate::MachineRenderError),
}

/// Classifies a `grax::Error` from a [`crate::RenderSource`]-backed `grax::WriteTxn` by its actual
/// failure kind rather than by which `RenderSource` implementer produced it: `Error::Storage`
/// unwraps to the same [`RenderError::Storage`] a committed [`grax_storage::Database`] would have
/// produced for the identical underlying failure; every other `grax::Error` variant falls back to
/// [`RenderError::Facade`] (see that variant's doc comment for why this is a safe fallback, not an
/// assumed-unreachable case).
impl From<grax::Error> for RenderError {
    fn from(err: grax::Error) -> Self {
        match err {
            grax::Error::Storage(storage_err) => RenderError::Storage(storage_err),
            other => RenderError::Facade(other),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::RenderError;

    /// Phase 6 Slice 4c, Story 3 (Codex review round 2): a `grax::Error::Storage` must unwrap to
    /// `RenderError::Storage`, not `RenderError::Facade` -- so a `WriteTxn`-backed hydration failure
    /// classifies identically to the same underlying failure surfaced through a committed
    /// `Database`'s own raw `StorageError`, regardless of which `RenderSource` produced it.
    #[test]
    fn grax_error_storage_unwraps_to_render_error_storage() {
        let facade_err = grax::Error::Storage(grax_storage::StorageError::Cancelled);
        let rendered: RenderError = facade_err.into();
        assert!(
            matches!(
                rendered,
                RenderError::Storage(grax_storage::StorageError::Cancelled)
            ),
            "expected Error::Storage to unwrap into RenderError::Storage, got {rendered:?}"
        );
    }

    /// A `grax::Error` that is *not* `Error::Storage` falls back to `RenderError::Facade` rather
    /// than panicking or being silently misclassified as `Storage`.
    #[test]
    fn other_grax_errors_fall_back_to_render_error_facade() {
        let facade_err = grax::Error::RollbackOnly;
        let rendered: RenderError = facade_err.into();
        assert!(
            matches!(rendered, RenderError::Facade(grax::Error::RollbackOnly)),
            "expected a non-Storage Error to fall back to RenderError::Facade, got {rendered:?}"
        );
    }
}
