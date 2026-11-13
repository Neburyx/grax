//! The rendering source abstraction: either a committed [`grax_storage::Database`] snapshot
//! (opened fresh per call) or a live, possibly-uncommitted [`grax::WriteTxn`] (read-your-own-writes).
//! Object-safe, mirroring this codebase's existing `Catalog`/`EntityNameResolver` precedent for this
//! same rendering chain -- rendering is a cold path relative to traversal, so this trait's two real
//! costs (neither present before this story) are accepted rather than optimized away: one small
//! `Box` allocation per rendered node/edge/path *cell* (not per table -- proportional to result-set
//! size), and a virtual-dispatch call through the trait object for every `catalog`/`node`/`edge`
//! call this rendering chain already made, in place of what was a direct, statically-dispatched
//! `grax_storage::Database` method call before this story. Both are per-cell, not per-row-of-a-hot-
//! traversal-loop costs, so neither matters for a REPL/CLI result the way either would on the
//! traversal hot path ADR-013 protects.
//!
//! The trait's error type is [`crate::RenderError`] itself, not a shared storage-layer error type:
//! `grax_storage::Database`'s own inherent `catalog`/`node`/`edge` return a raw
//! [`grax_storage::StorageError`], while `grax::WriteTxn`'s new inherent `node`/`edge` (Phase 6
//! Slice 4c, Story 3) return the facade's own [`grax::Error`], consistent with every other fallible
//! method on that facade. Normalizing both into `RenderError` here -- a `grax-cli`-owned type --
//! means every caller of these trait methods (already returning `Result<_, RenderError>` throughout
//! this rendering chain) needs no extra conversion. `RenderError`'s own `From<grax::Error>` impl
//! (see `error.rs`) classifies by the *underlying* failure kind, not by which `RenderSource`
//! produced it: a `grax::Error::Storage` unwraps to the same `RenderError::Storage` a
//! `grax_storage::Database`-backed failure already produces, so a storage-layer read failure
//! classifies identically regardless of which `RenderSource` implementer surfaced it.

use grax_core::{EdgeId, EdgeSnapshot, NodeId, NodeSnapshot};
use grax_storage::Catalog;

use crate::RenderError;

/// A source of already-open graph state a renderer can read entity names and records through.
pub trait RenderSource {
    fn catalog(&self) -> Result<Box<dyn Catalog + '_>, RenderError>;
    fn node(&self, id: NodeId) -> Result<Option<NodeSnapshot>, RenderError>;
    fn edge(&self, id: EdgeId) -> Result<Option<EdgeSnapshot>, RenderError>;
}

impl RenderSource for grax_storage::Database {
    fn catalog(&self) -> Result<Box<dyn Catalog + '_>, RenderError> {
        Ok(Box::new(self.catalog()?))
    }
    fn node(&self, id: NodeId) -> Result<Option<NodeSnapshot>, RenderError> {
        Ok(self.node(id)?)
    }
    fn edge(&self, id: EdgeId) -> Result<Option<EdgeSnapshot>, RenderError> {
        Ok(self.edge(id)?)
    }
}

impl RenderSource for grax::WriteTxn<'_> {
    fn catalog(&self) -> Result<Box<dyn Catalog + '_>, RenderError> {
        Ok(Box::new(self.catalog()))
    }
    fn node(&self, id: NodeId) -> Result<Option<NodeSnapshot>, RenderError> {
        Ok(self.node(id)?)
    }
    fn edge(&self, id: EdgeId) -> Result<Option<EdgeSnapshot>, RenderError> {
        Ok(self.edge(id)?)
    }
}
