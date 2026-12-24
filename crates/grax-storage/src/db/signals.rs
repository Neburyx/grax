//! The engine's work and backpressure figures of an open database.

use super::Database;
use crate::kv::owner::DatabaseOwner;
use crate::{StoreFileSignals, StoreSignals};

impl Database {
    /// The engine's figures for its background work, backpressure, files by level and snapshots.
    /// It writes nothing, takes no read lease and no write lane, and runs during maintenance.
    ///
    /// It takes and holds the engine's mutex many times, for most figures once for each family,
    /// at a cost that grows with the table files and with the older versions iterators keep. It
    /// is meant for a periodic sampler, not a tight loop, and must not be called from an async
    /// worker.
    ///
    /// A sampler that keeps a `Database` handle makes [`close`](Self::close) refuse, so stop it
    /// before closing.
    #[must_use]
    pub fn store_signals(&self) -> StoreSignals {
        self.core.owner.store_signals()
    }

    /// The store's log, directory, table-file and free-space figures. It writes nothing, takes no
    /// read lease and no write lane, and runs during maintenance.
    ///
    /// It walks the store directory, at a cost that grows with the number of files, and holds the
    /// engine's mutex while it copies the list of live table files, so it must not be called from
    /// an async worker.
    #[must_use]
    pub fn store_file_signals(&self) -> StoreFileSignals {
        self.core.owner.store_file_signals(&self.core.path)
    }
}
