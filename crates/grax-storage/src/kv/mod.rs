//! Backend-neutral storage vocabulary. See `BACKEND_ADDITION.md` (in this same directory) for the
//! checked map from every obligation this module declares to its currently selected `redb`
//! implementation.

pub(crate) mod batch;
pub(crate) mod codec;
pub(crate) mod family;
#[cfg(any(test, feature = "fault-injection"))]
pub(crate) mod fault;
pub(crate) mod lifecycle;
pub(crate) mod owner;
pub(crate) mod point;
#[cfg(feature = "backend-redb")]
pub(crate) mod redb;
#[cfg(test)]
mod rocks_impl;
pub(crate) mod traversal;
pub(crate) mod write;

#[cfg(not(feature = "backend-redb"))]
compile_error!("grax-storage: no storage backend selected; enable feature `backend-redb`");

#[cfg(feature = "backend-redb")]
pub(crate) type SelectedLocalRead<'txn> = redb::RedbLocalRead<'txn>;
#[cfg(feature = "backend-redb")]
pub(crate) type SelectedLocalTraversal<'txn> = redb::RedbLocalTraversal<'txn>;
#[cfg(feature = "backend-redb")]
pub(crate) type SelectedOwnedTraversal =
    redb::RedbTraversal<std::sync::Arc<crate::db::SnapshotPin>>;
