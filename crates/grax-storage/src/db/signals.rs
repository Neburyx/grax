//! The engine's work and backpressure figures of an open database.

use super::Database;
use crate::kv::owner::DatabaseOwner;
use crate::StoreSignals;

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
}
