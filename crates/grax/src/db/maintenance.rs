//! Compaction, backup and the shutdown seal of the open store, forwarded to storage.

use std::path::Path;

use grax_storage::{
    BackupLimits, BackupReport, MaintenanceError, MaintenanceLimits, MaintenanceReport,
};

use super::Database;
use crate::{CancellationToken, Result};

impl Database {
    /// Flushes and compacts every family on the live database, within `limits` and until `stop`
    /// ends it. Index work pauses for the run, and new reads are refused from the moment it holds
    /// the write lane until it ends. The bounds, the refusals and what a failed step leaves behind
    /// are those of [`grax_storage::Database::maintain_with_cancel`].
    ///
    /// It blocks, so an async caller must run it on a blocking thread.
    pub fn maintain_with_cancel(
        &self,
        limits: MaintenanceLimits,
        stop: &CancellationToken,
    ) -> std::result::Result<MaintenanceReport, MaintenanceError> {
        self.inner.storage.maintain_with_cancel(limits, stop)
    }

    /// Writes a backup of this database into `destination`, a path that does not exist and whose
    /// parent does, within `limits` and until `stop` ends it. The waits, the refusals and what the
    /// backup holds are those of [`grax_storage::Database::backup_with_cancel`].
    ///
    /// It blocks, so an async caller must run it on a blocking thread.
    pub fn backup_with_cancel(
        &self,
        destination: impl AsRef<Path>,
        limits: BackupLimits,
        stop: &CancellationToken,
    ) -> Result<BackupReport> {
        Ok(self
            .inner
            .storage
            .backup_with_cancel(destination, limits, stop)?)
    }

    /// Seals the database for shutdown: no index-scheduler tick, compaction or backup starts after
    /// this; a tick or backup already running is not stopped. Reads a compaction has already
    /// refused stay refused. There is no way back but a new open. See
    /// [`grax_storage::Database::seal_for_shutdown`].
    pub fn seal_for_shutdown(&self) {
        self.inner.storage.seal_for_shutdown();
    }

    /// Whether new reads are refused for maintenance. Never calls the engine.
    #[must_use]
    pub fn reads_held_by_maintenance(&self) -> bool {
        self.inner.storage.reads_held_by_maintenance()
    }
}
