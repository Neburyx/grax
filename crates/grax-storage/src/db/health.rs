//! What the store can say about its own condition: the recorded refusal of writes, and its health.

use super::Database;
use crate::kv::owner::DatabaseOwner;
#[cfg(any(test, feature = "fault-injection"))]
use crate::{FaultSite, FaultStatusKind, StallSignal};
use crate::{StorageError, StorageHealth};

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

    /// Whether the engine answered the latest commit with an I/O error, whatever that error
    /// became. A commit that succeeds clears it, a refused or otherwise failed write leaves it,
    /// and a new open starts without it. Never calls the engine.
    #[must_use]
    pub fn latest_commit_failed_io(&self) -> bool {
        self.core.owner.latest_commit_failed_io()
    }

    /// The store's condition now: the engine's stall and background-failure figures, and the
    /// failure the store has recorded. It writes nothing, takes no write lane and never fails. A
    /// healthy answer promises neither that a write nor that a read will succeed.
    ///
    /// It reads engine properties, which can wait on the engine's mutex, so an async caller must
    /// run it on a blocking thread.
    #[must_use]
    pub fn storage_health(&self) -> StorageHealth {
        self.core.owner.storage_health()
    }

    /// **Test seam**: reports an engine status at `site` as a failing engine call would, and returns
    /// what it becomes.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    #[must_use]
    pub fn report_status_for_test(
        &self,
        kind: FaultStatusKind,
        message: &str,
        site: FaultSite,
    ) -> StorageError {
        self.core.owner.report_status_for_test(kind, message, site)
    }

    /// **Test seam**: makes [`Database::storage_health`] report `signal` in place of the engine's
    /// stall figures; `None` reads the engine again.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn force_stall_signal_for_test(&self, signal: Option<StallSignal>) {
        self.core.owner.force_stall_signal_for_test(signal);
    }

    /// **Test seam**: changes the level-0 file counts at which one family of the open store
    /// compacts, delays writes and stops them.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn set_level0_triggers_for_test(
        &self,
        family: &str,
        compaction: u32,
        slowdown: u32,
        stop: u32,
    ) -> Result<(), StorageError> {
        self.core
            .owner
            .set_level0_triggers_for_test(family, compaction, slowdown, stop)
    }

    /// Whether a writer, a maintenance run or a backup holds the write lane now. Never calls the
    /// engine, and answers on a store that refuses writes (introspection/tests).
    #[cfg(any(test, feature = "fault-injection"))]
    #[must_use]
    pub fn write_lane_held(&self) -> bool {
        self.core.gate.permit_held()
    }
}
