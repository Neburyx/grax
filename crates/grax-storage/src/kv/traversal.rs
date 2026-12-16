//! Backend-neutral owned snapshot traversal contract.
use crate::StorageError;

use super::{codec::LogicalValue, family::CfId};

/// One logical endpoint of a backend-neutral traversal range.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TraversalBound<'a> {
    Included(LogicalValue<'a>),
    Excluded(LogicalValue<'a>),
    Unbounded,
}

/// Independently specified lower and upper traversal endpoints.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TraversalBounds<'a> {
    pub(crate) start: TraversalBound<'a>,
    pub(crate) end: TraversalBound<'a>,
}

impl TraversalBounds<'_> {
    pub(crate) const UNBOUNDED: Self = Self {
        start: TraversalBound::Unbounded,
        end: TraversalBound::Unbounded,
    };
}

const _: () = {
    let vocabulary = [
        TraversalBound::Included(LogicalValue::Bytes(&[])),
        TraversalBound::Excluded(LogicalValue::Bytes(&[])),
        TraversalBound::Unbounded,
    ];
    let _ = TraversalBounds::UNBOUNDED;
    let mut index = 0;
    while index < vocabulary.len() {
        let _ = vocabulary[index];
        index += 1;
    }
};

/// One producer-bounded key/value pair.
pub(crate) struct TraversalEntry<'a> {
    key: &'a [u8],
    value: &'a [u8],
}

impl<'a> TraversalEntry<'a> {
    pub(crate) const fn new(key: &'a [u8], value: &'a [u8]) -> Self {
        Self { key, value }
    }

    pub(crate) const fn key(&self) -> &'a [u8] {
        self.key
    }

    pub(crate) const fn value(&self) -> &'a [u8] {
        self.value
    }
}

/// Exclusive, lending advancement over one owned snapshot traversal.
pub(crate) trait OwnedTraversal {
    fn next_entry(&mut self) -> Result<Option<TraversalEntry<'_>>, StorageError>;
}

/// Transaction-local lending advancement over a cursor borrowing one live mutation batch.
///
/// This is deliberately distinct from [`OwnedTraversal`]: it has no worker-mobility or owned
/// lifetime contract.
pub(crate) trait BorrowingCursor {
    fn next_entry(&mut self) -> Result<Option<TraversalEntry<'_>>, StorageError>;
}

/// Construction of a transaction-local cursor whose lifetime is tied to the borrowed batch.
pub(crate) trait BorrowingTraversal {
    type Cursor<'batch>: BorrowingCursor
    where
        Self: 'batch;

    fn traverse<'batch>(
        &'batch self,
        family: CfId,
        bounds: TraversalBounds<'_>,
    ) -> Result<Self::Cursor<'batch>, StorageError>;
}

/// Statically selected construction of an owned cursor from one snapshot.
pub(crate) trait SnapshotTraversal {
    type Cursor: OwnedTraversal + Send + 'static;

    fn traverse(
        &self,
        family: CfId,
        bounds: TraversalBounds<'_>,
    ) -> Result<Self::Cursor, StorageError>;

    /// The total persisted entry count for `family`, independent of any traversal bound (Phase R
    /// Slice 5 sub-slice 5a Story 4) -- the neutral preflight a charged enumeration reserves its
    /// complete backing capacity against before allocating, mirroring the redb-specific
    /// `ReadableTable::len()` call it replaces.
    fn entry_count(&self, family: CfId) -> Result<u64, StorageError>;
}

/// An explicitly backend-specific physical-storage diagnostic. Unlike [`SnapshotTraversal`] and
/// [`OwnedTraversal`], this capability makes no claim of being meaningful across engines: "bytes
/// actually stored" is a concept the selected backend's own storage layout defines, not a logical
/// property of the graph data. It exists only to let space and compaction test diagnostics keep
/// reading a real backend statistic without holding a raw engine handle outside the storage
/// boundary.
pub(crate) trait SnapshotDiagnostics {
    /// Bytes the selected backend reports as actually stored for `family`, by its own definition.
    ///
    /// The scope of the figure differs by backend. redb reports the family's table statistics
    /// (stored bytes plus metadata bytes) as of this snapshot, so the figure is snapshot-scoped.
    /// RocksDB reports the family's table-file bytes plus its memtable bytes, read from the live
    /// store, so the figure is not snapshot-scoped: it also reflects writes committed after the
    /// snapshot was taken, and changes when the engine flushes or compacts. Compare a figure only
    /// with another figure of the same backend.
    fn family_stored_bytes(&self, family: CfId) -> Result<u64, StorageError>;
}
