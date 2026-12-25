//! What the open store and its scheduler say of their own condition.

use grax_storage::{
    MemoryPressure, SchedulerFailures, SchedulerObservation, StorageError, StorageHealth,
    StoreReadCheck, StoreWriteCheck,
};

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

    /// Asks the engine, with an empty write, whether it takes writes now. It changes no data, but
    /// can carry out work the engine has pending. A store with a recorded failure answers from the
    /// record, and passing promises nothing about the next write.
    ///
    /// It can wait behind a writer with no limit, so an async caller must run it on a blocking
    /// thread.
    #[must_use]
    pub fn can_accept_write(&self) -> StoreWriteCheck {
        self.inner.storage.can_accept_write()
    }

    /// Reads the first entry of every family. In one family it steps over at most 1,000 stored
    /// entries without a visible row (deletions, and the versions they cover), then takes the
    /// family as readable. Passing does not prove that every row can be read: a bad block or a
    /// single bad file elsewhere goes unseen.
    ///
    /// It can wait on the device with no limit, so an async caller must run it on a blocking
    /// thread.
    #[must_use]
    pub fn can_read(&self) -> StoreReadCheck {
        self.inner.storage.can_read()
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

    /// The background work the scheduler has had to leave undone; see
    /// [`grax_storage::IndexScheduler::failures`]. Never calls the engine.
    #[must_use]
    pub fn scheduler_failures(&self) -> SchedulerFailures {
        self.inner.scheduler.failures()
    }

    /// The failure count and whether the scheduler's back-off is at its ceiling, read together.
    #[must_use]
    pub fn scheduler_observation(&self) -> SchedulerObservation {
        self.inner.scheduler.observation()
    }
}
