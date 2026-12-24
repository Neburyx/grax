//! The engine's work and backpressure figures of an open database.

use super::Database;
use crate::kv::owner::DatabaseOwner;
use crate::{StoreFileSignals, StoreSignals};

impl Database {
    /// The engine's figures for its background work, backpressure, files by level and snapshots.
    /// It writes nothing, takes no read lease and no write lane, and runs during maintenance.
    ///
    /// It reads engine properties, which can wait on the engine's mutex, so it must not be called
    /// from an async worker.
    #[must_use]
    pub fn store_signals(&self) -> StoreSignals {
        self.core.owner.store_signals()
    }

    /// The store's log, directory, table-file and free-space figures. It writes nothing, takes no
    /// read lease and no write lane, and runs during maintenance.
    ///
    /// It walks the store directory, at a cost that grows with the number of files, so it must not
    /// be called from an async worker.
    #[must_use]
    pub fn store_file_signals(&self) -> StoreFileSignals {
        self.core.owner.store_file_signals(&self.core.path)
    }
}
