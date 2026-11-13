//! Governed embedded administration projections (Phase 6 Slice 4a/4b). [`AdminRead<T>`] is the
//! reservation-owning result wrapper every `grax::Database` administration method returns: it
//! keeps a `MemoryOwner::Query` charge alive for as long as the caller retains the projection,
//! modeled on (but independent of) `grax-server`'s own `pub(crate) AdminRead<T>`
//! (`crates/grax-server/src/read_executor.rs`) — this version has no admission/lifecycle
//! `_registration` field (no such concept exists embedded) and is `pub`, since it is returned from
//! public `grax::Database` methods.

use grax_core::Reservation;

/// Every currently interned label, relationship type, and property key, in the storage-defined
/// (ascending dictionary-id / insertion) order `grax_storage::SnapshotRead`'s own charged enumeration
/// methods already return — never re-sorted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaView {
    pub labels: Vec<String>,
    pub relationship_types: Vec<String>,
    pub property_keys: Vec<String>,
}

/// One current logical `(label, property)` index mapping (Phase 6 Slice 4a, Story 2): its index id,
/// current build generation, and current catalog state. Never a physical scan of `prop_index`, and
/// never an inference from entry counts or elapsed time — see
/// [`grax_storage::SnapshotRead::list_index_definitions`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexDescriptorView {
    pub label: String,
    pub property: String,
    pub index_id: u32,
    pub generation: u32,
    pub state: grax_storage::IndexState,
}

/// One durable asynchronous index job's full observed state (Phase 6 Slice 4b): its kind, target
/// (resolved label/property names, index id, generation), core-owned lifecycle state, and any
/// retained progress/error — exactly as durably recorded, never predicted or inferred. Mirrors
/// `grax-server`'s own internal `IndexJobView` (`crates/grax-server/src/service.rs`) shape as a
/// design reference only; this type has no dependency on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexJobView {
    pub job_id: u32,
    pub kind: grax_storage::JobKind,
    pub index_id: u32,
    pub generation: u32,
    pub label: String,
    pub property: String,
    pub state: grax_core::IndexJobState,
    pub error: Option<String>,
    pub progress: Option<u64>,
}

/// A reservation-owning administration result. The wrapped value is reachable only through
/// [`AdminRead::value`]; there is no way to move it out independent of the reservation, and no
/// `Clone` (cloning the value without also re-charging a reservation for the copy would let data
/// outlive its own accounting). Dropping an `AdminRead<T>` releases its charge.
pub struct AdminRead<T> {
    value: T,
    _charge: Reservation,
}

impl<T: std::fmt::Debug> std::fmt::Debug for AdminRead<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdminRead")
            .field("value", &self.value)
            .finish()
    }
}

impl<T> AdminRead<T> {
    pub(crate) fn new(value: T, charge: Reservation) -> Self {
        AdminRead {
            value,
            _charge: charge,
        }
    }

    /// Borrow the governed projection. The reservation backing it stays charged for as long as
    /// this `AdminRead<T>` (or any borrow taken through it) is alive.
    pub fn value(&self) -> &T {
        &self.value
    }
}
