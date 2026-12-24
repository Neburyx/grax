//! What the open store and its scheduler say of their own condition.

use grax_storage::{MemoryPressure, SchedulerObservation, StorageError, StorageHealth};

use super::Database;
use crate::Result;

impl Database {
    /// The engine's stall and failure figures, and the failure the store has recorded. It writes
    /// nothing and never fails. A healthy answer means that no stall was read and no failure is
    /// recorded. It promises neither that a write nor that a read will succeed.
    ///
    /// It can wait on the engine, so an async caller must run it on a blocking thread.
    #[must_use]
    pub fn storage_health(&self) -> StorageHealth {
        self.inner.storage.storage_health()
    }

    /// The refusal a write would get now, or `None` if the store admits writes. Never calls the
    /// engine.
    #[must_use]
    pub fn write_refusal(&self) -> Option<StorageError> {
        self.inner.storage.write_refusal()
    }

    /// Whether the engine answered the latest commit with an I/O error and none has succeeded
    /// since. Never calls the engine.
    #[must_use]
    pub fn latest_commit_failed_io(&self) -> bool {
        self.inner.storage.latest_commit_failed_io()
    }

    /// The store's memory pressure now; see [`MemoryPressure`].
    ///
    /// It reads engine figures, so an async caller must run it on a blocking thread.
    pub fn memory_pressure(&self) -> Result<MemoryPressure> {
        Ok(self.inner.storage.memory_pressure()?)
    }

    /// Failed scheduler ticks since its last successful one.
    #[must_use]
    pub fn scheduler_consecutive_failures(&self) -> u64 {
        self.inner.scheduler.consecutive_failures()
    }

    /// The failure count and whether the scheduler's back-off is at its ceiling, read together.
    #[must_use]
    pub fn scheduler_observation(&self) -> SchedulerObservation {
        self.inner.scheduler.observation()
    }
}
