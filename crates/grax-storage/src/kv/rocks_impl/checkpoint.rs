//! The engine's checkpoint of a live store.

use std::path::Path;

use rocksdb::{checkpoint::Checkpoint, properties::CUR_SIZE_ALL_MEM_TABLES};

use super::status::Site;
use super::{definitions::family_names, RocksDatabaseOwner};
use crate::{kv::owner::TableFile, StorageError};

impl RocksDatabaseOwner {
    /// Takes a checkpoint of the live store into `destination`, which must not exist. The
    /// checkpoint is asked to flush the memtables first (log size 0), so it holds every commit
    /// made before the call; the engine may still include write-ahead-log files, which open
    /// replays. It links the store's table files when `destination` is on the same device, and
    /// copies every file when it is not or when the filesystem reports that it cannot link, so
    /// the cost then grows with the store. It holds no `LOCK` file.
    pub(super) fn checkpoint_to(&self, destination: &Path) -> Result<(), StorageError> {
        let checkpoint = Checkpoint::new(&*self.inner)
            .map_err(|error| self.latch.engine_status(&error, Site::Checkpoint))?;
        #[cfg(any(test, feature = "fault-injection"))]
        self.pause_checkpoint_for_test();
        checkpoint
            .create_checkpoint(destination)
            .map_err(|error| self.latch.engine_status(&error, Site::Checkpoint))
    }

    /// The sum of the engine's current memtable sizes over every column family, `default` included.
    pub(super) fn memtable_bytes_total(&self) -> Result<u64, StorageError> {
        let mut total = 0u64;
        for name in family_names() {
            let handle = self
                .inner
                .cf_handle(name)
                .ok_or_else(|| StorageError::Io(format!("column family {name} is not open")))?;
            let size = self
                .inner
                .property_int_value_cf(&handle, CUR_SIZE_ALL_MEM_TABLES.as_c_str())
                .map_err(|error| self.latch.engine_status(&error, Site::Measure))?
                .ok_or_else(|| {
                    StorageError::Io(format!(
                        "the engine reported no memtable size for column family {name}"
                    ))
                })?;
            total = total
                .checked_add(size)
                .ok_or_else(|| StorageError::Io("memtable size total overflowed".to_owned()))?;
        }
        Ok(total)
    }

    /// The live table files, as the engine lists them.
    pub(super) fn live_tables(&self) -> Result<Vec<TableFile>, StorageError> {
        let files = self
            .inner
            .live_files()
            .map_err(|error| self.latch.engine_status(&error, Site::Measure))?;
        Ok(files
            .into_iter()
            .map(|file| TableFile {
                name: file.name,
                level: file.level,
            })
            .collect())
    }
}
