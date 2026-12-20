//! The engine's checkpoint of a live store.

use std::path::Path;

use rocksdb::checkpoint::Checkpoint;

use super::status::{engine_status, Site};
use super::RocksDatabaseOwner;
use crate::StorageError;

impl RocksDatabaseOwner {
    /// Takes a checkpoint of the live store into `destination`, which must not exist. The
    /// checkpoint is asked to flush the memtables first (log size 0), so it holds every commit
    /// made before the call; the engine may still include write-ahead-log files, which open
    /// replays. It links the store's table files when `destination` is on the same device, and
    /// copies every file when it is not or when the filesystem reports that it cannot link, so
    /// the cost then grows with the store. It holds no `LOCK` file.
    pub(super) fn checkpoint_to(&self, destination: &Path) -> Result<(), StorageError> {
        let checkpoint = Checkpoint::new(&*self.inner)
            .map_err(|error| engine_status(&error, Site::Checkpoint))?;
        checkpoint
            .create_checkpoint(destination)
            .map_err(|error| engine_status(&error, Site::Checkpoint))
    }
}
