//! The open store's own account of its condition.

use grax_storage::StorageHealth;

use super::Database;

impl Database {
    /// The engine's stall and failure figures, and the failure the store has recorded. It writes
    /// nothing and never fails. A healthy answer means that no stall was read and no failure is
    /// recorded, not that a write will succeed.
    ///
    /// It can wait on the engine, so an async caller must run it on a blocking thread.
    #[must_use]
    pub fn storage_health(&self) -> StorageHealth {
        self.inner.storage.storage_health()
    }
}
