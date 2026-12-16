//! Backend-neutral storage vocabulary. See `BACKEND_ADDITION.md` (in this same directory) for the
//! checked map from every obligation this module declares to its selected implementation.

#[cfg(test)]
mod backend_map;
pub(crate) mod batch;
pub(crate) mod codec;
pub(crate) mod family;
#[cfg(all(
    any(test, feature = "fault-injection"),
    any(feature = "backend-redb", feature = "backend-rocksdb")
))]
pub(crate) mod fault;
pub(crate) mod identity;
pub(crate) mod lifecycle;
#[cfg(test)]
mod ordering_cases;
pub(crate) mod owner;
pub(crate) mod point;
#[cfg(feature = "backend-redb")]
pub(crate) mod redb;
#[cfg(feature = "backend-rocksdb")]
mod rocks_impl;
pub(crate) mod traversal;
pub(crate) mod write;

#[cfg(not(any(feature = "backend-redb", feature = "backend-rocksdb")))]
compile_error!(
    "grax-storage: no storage backend selected; enable `backend-redb` or `backend-rocksdb`"
);
#[cfg(all(feature = "backend-redb", feature = "backend-rocksdb"))]
compile_error!("grax-storage: more than one storage backend selected; enable only one");

#[cfg(feature = "backend-redb")]
pub(crate) type SelectedLocalRead<'txn> = redb::RedbLocalRead<'txn>;
#[cfg(feature = "backend-redb")]
pub(crate) type SelectedLocalTraversal<'txn> = redb::RedbLocalTraversal<'txn>;
#[cfg(feature = "backend-redb")]
pub(crate) type SelectedOwnedTraversal =
    redb::RedbTraversal<std::sync::Arc<crate::db::SnapshotPin>>;

// The RocksDB arms also require the other backend to be absent, so selecting both reports only
// the selection error above.
#[cfg(all(feature = "backend-rocksdb", not(feature = "backend-redb")))]
pub(crate) type SelectedLocalRead<'txn> = rocks_impl::RocksLocalRead<'txn>;
#[cfg(all(feature = "backend-rocksdb", not(feature = "backend-redb")))]
pub(crate) type SelectedLocalTraversal<'txn> = rocks_impl::RocksBorrowingTraversal<'txn>;
#[cfg(all(feature = "backend-rocksdb", not(feature = "backend-redb")))]
pub(crate) type SelectedOwnedTraversal =
    rocks_impl::RocksTraversal<std::sync::Arc<crate::db::SnapshotPin>>;
