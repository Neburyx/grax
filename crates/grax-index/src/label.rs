//! [`label_seek`] — the label index seek surface (P3 scope item 1, ADR-031). `label_index` is P1's
//! mandatory, transactionally-maintained `(LabelId, NodeId)` durable B-tree; there is no P3 backfill
//! and no in-memory bitmap (that's deferred to P7, where a bitmap gets the same
//! `cache_applied_seq`/fallback treatment as `CachedTopology` rather than weaker snapshot-coherence
//! guarantees here). This module just exposes the storage-layer prefix seek to the planner.
//!
//! **Correctness comes from the selected transaction view** — a [`grax_storage::SnapshotRead`] uses
//! the store's MVCC snapshot isolation, while a [`grax_storage::LocalRead`] uses the live write
//! transaction's read-your-own-writes view. No special coherence protocol is needed (the same
//! reasoning as `prop_index`, see `phase-3-indexing.md`): `label_index` is maintained with
//! node/label mutations, so a seek agrees with node data visible to that same product.
//! Explicit-product callers preserve the corresponding backing behavior through the same generic
//! core.
//!
//! **Performance comes from the B-tree range itself, not from anything this module does**: a
//! bounded prefix range over `[label,0]..=[label,MAX]` never iterates entries outside that prefix
//! — `O(log N + nodes with this label)`, not `O(total nodes)` — the identical guarantee
//! `Topology::edges_between` relies on for the E-index (ADR-017).
//!
//! This public wrapper is compatibility-qualified by focused API tests. Production label scans
//! consume the storage product's selected label cursor directly (owned for snapshots, lifetime-bound
//! for local writes); Phase R does not invent a production caller for this wrapper.

use grax_core::{LabelId, MemoryGovernor, NodeId};
use grax_storage::{IndexReadProduct, SnapshotRead};

use crate::IndexError;

/// A streaming label seek: yields every node id carrying `label`, in ascending `NodeId` order (the
/// `label_index` key's natural byte order). Identity refs only — no hydration; the caller (the
/// executor, a later slice) is responsible for turning a survivor into a bound row.
pub struct LabelSeek<'read, R: IndexReadProduct = SnapshotRead>
where
    R: 'read,
{
    cursor: Option<R::LabelCursor<'read>>,
}

impl<R: IndexReadProduct> Iterator for LabelSeek<'_, R> {
    type Item = Result<NodeId, IndexError>;
    fn next(&mut self) -> Option<Self::Item> {
        let result = self
            .cursor
            .as_mut()?
            .next()
            .map(|r| r.map(NodeId).map_err(IndexError::from));
        if !matches!(result, Some(Ok(_))) {
            self.cursor = None;
        }
        result
    }
}

/// Seek every node carrying `label` through the selected product's transaction view. `governor`,
/// when present, charges a fixed per-cursor reservation held for the seek's life (mirrors
/// `Topology::neighbors`).
pub fn label_seek<'read, R: IndexReadProduct>(
    view: &'read R,
    label: LabelId,
    governor: Option<&MemoryGovernor>,
) -> Result<LabelSeek<'read, R>, IndexError> {
    Ok(LabelSeek {
        cursor: Some(view.label_cursor(label.get(), governor)?),
    })
}
