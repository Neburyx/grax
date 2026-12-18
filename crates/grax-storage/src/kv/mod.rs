//! Backend-neutral storage vocabulary. See `BACKEND_ADDITION.md` (in this same directory) for the
//! checked map from every obligation this module declares to its selected implementation.

#[cfg(test)]
mod backend_map;
pub(crate) mod batch;
pub(crate) mod codec;
pub(crate) mod family;
#[cfg(any(test, feature = "fault-injection"))]
pub(crate) mod fault;
pub(crate) mod identity;
pub(crate) mod lifecycle;
#[cfg(test)]
mod ordering_cases;
pub(crate) mod owner;
pub(crate) mod point;
mod rocks_impl;
pub(crate) mod traversal;
pub(crate) mod write;

// The RocksDB arms also require the other backend to be absent, so selecting both reports only
// the selection error above.
pub(crate) type SelectedLocalRead<'txn> = rocks_impl::RocksLocalRead<'txn>;
pub(crate) type SelectedLocalTraversal<'txn> = rocks_impl::RocksBorrowingTraversal<'txn>;
pub(crate) type SelectedOwnedTraversal =
    rocks_impl::RocksTraversal<std::sync::Arc<crate::db::SnapshotPin>>;
