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
pub(crate) mod latch;
pub(crate) mod lifecycle;
#[cfg(test)]
mod ordering_cases;
pub(crate) mod owner;
pub(crate) mod point;
#[cfg(test)]
pub(crate) mod read_fault;
mod rocks_impl;
pub(crate) mod traversal;
pub(crate) mod write;

pub(crate) use rocks_impl::engine_file_name;
#[cfg(any(test, feature = "fault-injection"))]
pub use rocks_impl::BulkEngineSettings;
#[cfg(any(test, feature = "fault-injection"))]
pub use rocks_impl::{
    closed_store_fingerprint, fabricate_refused_store, mutate_closed_store, RefusedStore,
    StoreEdit, StoreFingerprint,
};
pub use rocks_impl::{FamilyPart, FamilyWriter, BULK_FILTER_KEYS};
pub(crate) type SelectedBulkStore = rocks_impl::RocksBulkStore;
#[cfg(test)]
pub(crate) use rocks_impl::{
    damage_nodes_tables_at_for_test, damage_nodes_tables_for_test, deleted_entries_skipped,
    plant_rows_for_test, remove_row_for_test,
};
#[cfg(any(test, feature = "fault-injection"))]
pub(crate) use rocks_impl::{
    plant_malformed_index_definition_for_test, plant_malformed_node_key_for_test,
    plant_malformed_schema_version_for_test,
};
pub(crate) type SelectedLocalRead<'txn> = rocks_impl::RocksLocalRead<'txn>;
pub(crate) type SelectedLocalTraversal<'txn> = rocks_impl::RocksBorrowingTraversal<'txn>;
pub(crate) use rocks_impl::KeyProbe;
pub(crate) type SelectedOwnedTraversal =
    rocks_impl::RocksTraversal<std::sync::Arc<crate::db::SnapshotPin>>;
