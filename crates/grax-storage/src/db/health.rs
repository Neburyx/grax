//! What the store can say about its own condition without asking the engine.

use super::Database;
use crate::kv::owner::DatabaseOwner;
use crate::StorageError;

impl Database {
    /// The refusal a write would get now, or `None` if the store admits writes. Never calls the
    /// engine.
    ///
    /// For a caller that must read before it writes and would otherwise meet a failed store's read
    /// error instead of the refusal. A failure recorded after this returns is refused at the write
    /// entrance.
    #[must_use]
    pub fn write_refusal(&self) -> Option<StorageError> {
        self.core.owner.admit_write().err()
    }

    /// Whether a writer, a maintenance run or a backup holds the write lane now. Never calls the
    /// engine, and answers on a store that refuses writes (introspection/tests).
    #[cfg(any(test, feature = "fault-injection"))]
    #[must_use]
    pub fn write_lane_held(&self) -> bool {
        self.core.gate.permit_held()
    }
}
