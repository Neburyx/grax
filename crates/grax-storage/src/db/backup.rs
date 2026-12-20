//! Online backup of a live [`Database`].

use std::path::Path;

use super::Database;
use crate::backup::BackupReport;
use crate::gate::WriterClass;
use crate::kv::lifecycle::{backup_store, DatabaseLifecycle, SelectedDatabaseLifecycle};
use crate::tables::SCHEMA_VERSION;
use crate::StorageError;

impl Database {
    /// Writes a backup of this database into `destination`, a path that does not exist and whose
    /// parent does. The backup is a complete store: it opens as this database's lineage, holds
    /// exactly the commits up to the reported cut and none after, and can itself be copied with
    /// [`copy_database`](crate::copy_database) or removed with
    /// [`destroy_database`](crate::destroy_database).
    ///
    /// The cut is taken once the write lane is held, so a writer waits for the cut, the engine's
    /// checkpoint and the check of what it left; readers, open snapshots and cursors are not
    /// disturbed. The engine's call cannot be interrupted.
    ///
    /// The checkpoint is asked to flush first, so it holds every commit up to the cut; the engine
    /// may also include write-ahead-log files, which opening the backup replays. Table files are
    /// hard-linked when the destination is on the source's device, and every file is copied when
    /// it is not or when the filesystem reports that it cannot link; the lane stays held for the
    /// whole copy. The cut is read through a counted snapshot, so the call is refused with `Busy`,
    /// before anything is created, when `max_open_read_txns` snapshots are already open.
    ///
    /// This entry point is incomplete. It has no limits: it waits for the lane without bound, a
    /// second backup queues for the lane behind the first as a foreground writer, and is refused
    /// with `Busy` only when the lane's existing bound on queued foreground writers is full, it
    /// checks no free space before it starts, and it reports no cost.
    ///
    /// A destination that exists, or is created independently while the call runs, is preserved
    /// and the call fails. A failure the call handles before publication otherwise leaves no
    /// destination, apart from the exceptions the copy operation documents for a failed
    /// rollback. It removes the staging directory the
    /// call made beside it, unless the checkpoint left an entry the call did not establish as its
    /// own, or the directory could not be removed; then it is kept, and the error names it as
    /// `retained at <path>` when it still is the attempt's, and says the state of the path is
    /// unknown when that cannot be told. A kept directory may hold an openable store. A
    /// `.grax-copy-dir-*` or `.grax-destroy-*` directory is deleted by hand only after confirming
    /// its attempt is abandoned; an unlocked or absent `LOCK` alone is not enough. A full device
    /// is `NoSpace` when the cleanup succeeded and an I/O error naming the residue when not.
    pub fn backup(&self, destination: impl AsRef<Path>) -> Result<BackupReport, StorageError> {
        let commit_seq = backup_store(
            &self.core.owner,
            &self.core.path,
            destination.as_ref(),
            || {
                let lane = self
                    .core
                    .gate
                    .acquire(WriterClass::Foreground, None, None)?;
                Ok((lane, self.commit_seq()?))
            },
        )?;
        Ok(BackupReport {
            database_id: self.core.uuid,
            commit_seq,
            schema: SCHEMA_VERSION,
            engine: SelectedDatabaseLifecycle::ENGINE,
        })
    }
}
