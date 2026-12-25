//! Test-only observation of a whole store: every row of every family, as bytes.

use rocksdb::{IteratorMode, ReadOptions, WaitForCompactOptions};

use super::{definitions::column_family_name, status::Site, RocksDatabaseOwner};
use crate::{
    db::StoreRows,
    kv::{family::CfId, fault::LiveTableFile},
    StorageError,
};

impl RocksDatabaseOwner {
    /// Writes refused so far because a cursor or read was live on the session that made them.
    pub(crate) fn refused_writes_for_test(&self) -> u64 {
        self.refused_writes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Flushes the write-buffer manager has asked for since the store opened. Zero when the
    /// statistics are not recording.
    pub(crate) fn manager_flush_requests_for_test(&self) -> u64 {
        self.resources.statistics.get().map_or(0, |options| {
            options.get_ticker_count(
                rocksdb::statistics::Ticker::AtomicFlushRequestReasonWriteBufferManager,
            )
        })
    }

    /// Sets of maintenance figures read so far.
    pub(crate) fn figure_reads_for_test(&self) -> u64 {
        self.figure_reads.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Every live table file with the key range the engine records for it, sorted by family, then
    /// name.
    pub(crate) fn live_table_files_for_test(&self) -> Result<Vec<LiveTableFile>, StorageError> {
        let mut files: Vec<_> = self
            .inner
            .live_files()
            .map_err(|error| self.latch.engine_status(&error, Site::Measure))?
            .into_iter()
            .map(|file| LiveTableFile {
                family: file.column_family_name,
                name: file.name,
                level: file.level,
                start_key: file.start_key,
                end_key: file.end_key,
            })
            .collect();
        files.sort_by(|a, b| (&a.family, &a.name).cmp(&(&b.family, &b.name)));
        Ok(files)
    }

    /// Waits for the engine's outstanding flush and compaction jobs on a quiet fixture: a
    /// compaction it started on its own after a flush has finished, or failed, before this
    /// returns. The wait is bounded (60 s) and gives up if the engine pauses background work; a
    /// bound that runs out panics, since a fixture that never settles proves nothing. It starts no
    /// flush of its own.
    pub(crate) fn settle_background_work_for_test(&self) -> Result<(), StorageError> {
        let mut options = WaitForCompactOptions::default();
        options.set_flush(false);
        options.set_abort_on_pause(true);
        options.set_timeout(60_000_000);
        self.inner.wait_for_compact(&options).map_err(|error| {
            assert!(
                error.kind() != rocksdb::ErrorKind::TimedOut,
                "the engine's background work did not settle within 60 seconds: {error}"
            );
            self.latch.engine_status(&error, Site::Measure)
        })
    }

    /// Every row of the 25 families, read at one snapshot, in `CfId::ALL` order. The `default`
    /// family, which Grax never writes, is not read.
    pub(crate) fn store_rows_for_test(&self) -> Result<StoreRows, StorageError> {
        let snapshot = self.inner.snapshot();
        CfId::ALL
            .into_iter()
            .map(|family| {
                let handle = self.family_handle(family)?;
                let mut options = ReadOptions::default();
                options.set_snapshot(&snapshot);
                let rows = self
                    .inner
                    .iterator_cf_opt(&handle, options, IteratorMode::Start)
                    .map(|row| {
                        row.map(|(k, v)| (k.to_vec(), v.to_vec()))
                            .map_err(|error| self.latch.engine_status(&error, Site::Read))
                    })
                    .collect::<Result<_, _>>()?;
                Ok((column_family_name(family), rows))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        fixtures::{fresh_owner, samples, write_all_samples},
        scratch::ScratchDir,
    };

    /// Every family of the sample fixture shows its sample row, so no family is left unobserved.
    #[test]
    fn every_family_shows_its_sample_row() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);
        write_all_samples(&owner);
        let rows = owner.store_rows_for_test().unwrap();
        assert_eq!(rows.len(), 25);
        for (sample, (name, family_rows)) in samples().iter().zip(&rows) {
            assert_eq!(sample.family.descriptor().name, *name);
            assert!(
                family_rows.contains(&(sample.raw_key.clone(), sample.raw_value.clone())),
                "{name}: sample row observed"
            );
        }
    }
}
