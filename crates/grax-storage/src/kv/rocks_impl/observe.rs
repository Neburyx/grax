//! Test-only observation of a whole store: every row of every family, as bytes.

use rocksdb::{IteratorMode, ReadOptions};

use super::{
    definitions::column_family_name,
    status::{engine_status, Site},
    RocksDatabaseOwner,
};
use crate::{db::StoreRows, kv::family::CfId, StorageError};

impl RocksDatabaseOwner {
    /// Writes refused so far because a cursor or read was live on the session that made them.
    pub(crate) fn refused_writes_for_test(&self) -> u64 {
        self.refused_writes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Sets of maintenance figures read so far.
    pub(crate) fn figure_reads_for_test(&self) -> u64 {
        self.figure_reads.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Every row of the 24 families, read at one snapshot, in `CfId::ALL` order. The `default`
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
                            .map_err(|error| engine_status(&error, Site::Read))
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
        assert_eq!(rows.len(), 24);
        for (sample, (name, family_rows)) in samples().iter().zip(&rows) {
            assert_eq!(sample.family.descriptor().name, *name);
            assert!(
                family_rows.contains(&(sample.raw_key.clone(), sample.raw_value.clone())),
                "{name}: sample row observed"
            );
        }
    }
}
