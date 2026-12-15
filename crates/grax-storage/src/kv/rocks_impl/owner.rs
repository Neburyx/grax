//! The neutral owner contract for the RocksDB database owner. The trait impl is compiled out when
//! both backends are selected, so that the selection error stands alone.

use rocksdb::properties::ESTIMATE_LIVE_DATA_SIZE;

use crate::{
    kv::{
        family::CfId,
        lifecycle::{
            maintain_to_fixed_point, DatabaseLifecycle, DatabaseTarget, MaintenanceOutcome,
            MeasurementAvailability,
        },
        owner::{BackendMeasurements, DatabaseOwner},
        traversal::SnapshotDiagnostics,
    },
    StorageError,
};

use super::{
    bound_family, busy_or_io,
    definitions::{create_native, first_missing_family, listed_families, open_native},
    io, RocksDatabaseLifecycle, RocksDatabaseOwner, RocksSnapshot, RocksWriteSession,
};

/// The families whose stored bytes make up the backend's stored-byte total, the same set the
/// snapshot's stored-byte diagnostic answers for.
const STORED_BYTES_FAMILIES: [CfId; 11] = [
    CfId::Nodes,
    CfId::Edges,
    CfId::OutAdj,
    CfId::InAdj,
    CfId::OutPair,
    CfId::LabelIndex,
    CfId::Degree,
    CfId::SelfLoopDegree,
    CfId::StatLabelCount,
    CfId::StatReltypeCount,
    CfId::PropIndex,
];

#[cfg(not(feature = "backend-redb"))]
impl DatabaseOwner for RocksDatabaseOwner {
    /// Creates a store at a target that does not exist. The engine also refuses an existing store.
    /// The cache size is accepted and not applied.
    fn create(target: &DatabaseTarget, _cache_size: usize) -> Result<Self, StorageError> {
        RocksDatabaseLifecycle::validate_create(target)?;
        let path = target.path();
        let inner = create_native(path).map_err(|error| busy_or_io(path, &error))?;
        Ok(Self::from_native(inner))
    }

    /// Opens an existing complete store and nothing else: never creates a directory, a store or
    /// a column family, and never repairs one. Every rejection that is decided before the native
    /// open leaves the directory untouched.
    fn open(target: &DatabaseTarget, _cache_size: usize) -> Result<Self, StorageError> {
        RocksDatabaseLifecycle::validate_open(target)?;
        let path = target.path();
        let listed = listed_families(path).map_err(|error| {
            StorageError::Io(format!(
                "not a Grax column-family store: {}: {error}",
                path.display()
            ))
        })?;
        if let Some(missing) = first_missing_family(&listed) {
            return Err(StorageError::Io(format!(
                "column family {missing} is missing from {}",
                path.display()
            )));
        }
        let inner = open_native(path).map_err(|error| busy_or_io(path, &error))?;
        Ok(Self::from_native(inner))
    }

    fn begin_read(&self) -> Result<RocksSnapshot<()>, StorageError> {
        Ok(RocksSnapshot::begin(self))
    }

    fn begin_write(&self) -> Result<RocksWriteSession<'_>, StorageError> {
        Ok(RocksWriteSession::begin(self))
    }

    /// Flushes and compacts every family until a pass leaves the table-file layout as it found
    /// it, in at most eight passes. Refused while a snapshot lease is alive.
    fn maintain(&mut self) -> Result<MaintenanceOutcome, StorageError> {
        if self.leases.live() > 0 {
            return Err(StorageError::Busy {
                reason: "maintenance requires that no snapshot lease is alive".to_owned(),
            });
        }
        maintain_to_fixed_point(|| self.maintenance_pass())
    }

    /// The engine's own figures: the stored bytes of the same eleven families redb reports, an
    /// estimate of live data and the table-file count over every family, and no WAL figure.
    fn backend_measurements(
        &self,
        snapshot: &impl SnapshotDiagnostics,
    ) -> Result<BackendMeasurements, StorageError> {
        let mut stored_bytes = 0u64;
        for family in STORED_BYTES_FAMILIES {
            stored_bytes = stored_bytes
                .checked_add(snapshot.family_stored_bytes(family)?)
                .ok_or_else(|| {
                    StorageError::Io("backend stored-byte total overflowed".to_owned())
                })?;
        }
        let mut live_bytes = 0u64;
        for family in CfId::ALL {
            let handle = bound_family(&self.inner, family)?;
            let estimate = self
                .inner
                .property_int_value_cf(&handle, ESTIMATE_LIVE_DATA_SIZE.as_c_str())
                .map_err(io)?
                .ok_or_else(|| {
                    StorageError::Io(format!(
                        "the engine reported no {} for column family {}",
                        ESTIMATE_LIVE_DATA_SIZE.as_str(),
                        family.descriptor().name
                    ))
                })?;
            live_bytes = live_bytes
                .checked_add(estimate)
                .ok_or_else(|| StorageError::Io("backend live-byte total overflowed".to_owned()))?;
        }
        let files = self.inner.live_files().map_err(io)?.len() as u64;
        Ok(BackendMeasurements {
            stored_bytes: MeasurementAvailability::Available(stored_bytes),
            live_bytes: MeasurementAvailability::Available(live_bytes),
            wal_bytes: MeasurementAvailability::Unavailable,
            store_file_count: MeasurementAvailability::Available(files),
        })
    }
}

impl RocksDatabaseOwner {
    /// One flush and one full-range compaction of every family. Whether the pass changed anything
    /// is read from the engine's table-file list before and after, never assumed.
    fn maintenance_pass(&self) -> Result<bool, StorageError> {
        let before = self.table_files()?;
        for family in CfId::ALL {
            let handle = bound_family(&self.inner, family)?;
            self.inner.flush_cf(&handle).map_err(io)?;
            self.inner
                .compact_range_cf(&handle, None::<&[u8]>, None::<&[u8]>);
        }
        Ok(before != self.table_files()?)
    }

    /// Every live table file as (family, file name, level), sorted.
    fn table_files(&self) -> Result<Vec<(String, String, i32)>, StorageError> {
        let mut files: Vec<_> = self
            .inner
            .live_files()
            .map_err(io)?
            .into_iter()
            .map(|file| (file.column_family_name, file.name, file.level))
            .collect();
        files.sort();
        Ok(files)
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        kv::{
            lifecycle::{MaintenanceOutcome, MeasurementAvailability},
            owner::DatabaseOwner,
            traversal::SnapshotDiagnostics,
        },
        tables::{self, SCHEMA_VERSION},
        Database, StorageError,
    };

    use super::super::{
        definitions::{is_complete_family_set, listed_families, open_or_create_native},
        fixtures::{expect_err, fresh_owner, raw_rows, write_all_samples},
        scratch::{fabricate_store, ScratchDir},
    };
    use super::*;

    /// A stored-byte diagnostic answering every family with `answer`.
    struct Diagnostics(fn() -> Result<u64, StorageError>);

    impl SnapshotDiagnostics for Diagnostics {
        fn family_stored_bytes(&self, _family: CfId) -> Result<u64, StorageError> {
            (self.0)()
        }
    }

    fn all_rows(owner: &RocksDatabaseOwner) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
        CfId::ALL
            .into_iter()
            .map(|family| raw_rows(&owner.inner, family))
            .collect()
    }

    #[test]
    fn maintain_reaches_a_fixed_point_and_keeps_every_row() {
        let dir = ScratchDir::new();
        let mut owner = fresh_owner(&dir);
        write_all_samples(&owner);
        let before = all_rows(&owner);

        assert_eq!(owner.maintain().unwrap(), MaintenanceOutcome::WorkPerformed);
        assert!(!owner.table_files().unwrap().is_empty());
        assert_eq!(
            owner.maintain().unwrap(),
            MaintenanceOutcome::AlreadyAtFixedPoint
        );
        assert_eq!(all_rows(&owner), before);

        drop(owner);
        let mut reopened =
            RocksDatabaseOwner::open(&super::super::fixtures::resolve(&dir.store()), 0).unwrap();
        assert_eq!(
            reopened.maintain().unwrap(),
            MaintenanceOutcome::AlreadyAtFixedPoint
        );
        assert_eq!(all_rows(&reopened), before);
    }

    #[test]
    fn maintain_is_refused_while_a_snapshot_lease_is_alive() {
        let dir = ScratchDir::new();
        let mut owner = fresh_owner(&dir);
        let snapshot = owner.begin_read().unwrap();
        assert!(matches!(owner.maintain(), Err(StorageError::Busy { .. })));
        drop(snapshot);
        assert!(owner.maintain().is_ok());
    }

    #[test]
    fn backend_measurements_are_the_engines_own_figures() {
        let dir = ScratchDir::new();
        let mut owner = fresh_owner(&dir);
        write_all_samples(&owner);
        owner.maintain().unwrap();
        let snapshot = owner.begin_read().unwrap();

        let measured = owner.backend_measurements(&snapshot).unwrap();
        let expected_stored: u64 = STORED_BYTES_FAMILIES
            .into_iter()
            .map(|family| snapshot.family_stored_bytes(family).unwrap())
            .sum();
        assert_eq!(
            measured.stored_bytes,
            MeasurementAvailability::Available(expected_stored)
        );
        assert!(expected_stored > 0);
        assert!(matches!(
            measured.live_bytes,
            MeasurementAvailability::Available(bytes) if bytes > 0
        ));
        assert_eq!(
            measured.store_file_count,
            MeasurementAvailability::Available(owner.inner.live_files().unwrap().len() as u64)
        );
        assert_eq!(measured.wal_bytes, MeasurementAvailability::Unavailable);
    }

    #[test]
    fn backend_measurements_propagate_an_observation_failure_and_an_overflow() {
        let dir = ScratchDir::new();
        let owner = fresh_owner(&dir);

        let failing = Diagnostics(|| Err(StorageError::Io("observation failed".to_owned())));
        assert!(matches!(
            owner.backend_measurements(&failing),
            Err(StorageError::Io(text)) if text == "observation failed"
        ));
        let overflowing = Diagnostics(|| Ok(u64::MAX));
        assert!(matches!(
            owner.backend_measurements(&overflowing),
            Err(StorageError::Io(text)) if text == "backend stored-byte total overflowed"
        ));
    }

    #[test]
    fn database_create_then_open_round_trips_through_the_production_path() {
        let dir = ScratchDir::new();
        let path = dir.store();

        let created = Database::create(&path).unwrap();
        let id = created.database_id();
        assert_eq!(created.commit_seq().unwrap(), 0);
        drop(created);

        let native = open_or_create_native(&path).unwrap();
        assert!(is_complete_family_set(&listed_families(&path).unwrap()));
        let meta = raw_rows(&native, CfId::Meta);
        assert_eq!(meta.len(), 13);
        assert!(meta.contains(&(
            tables::M_SCHEMA_VERSION.as_bytes().to_vec(),
            (SCHEMA_VERSION as u64).to_be_bytes().to_vec()
        )));
        for family in CfId::ALL.into_iter().filter(|family| *family != CfId::Meta) {
            assert!(raw_rows(&native, family).is_empty(), "{family:?}");
        }
        drop(native);

        let reopened = Database::open(&path).unwrap();
        assert_eq!(reopened.database_id(), id);
        assert_eq!(reopened.commit_seq().unwrap(), 0);
    }

    #[test]
    fn database_create_refuses_an_existing_store() {
        let dir = ScratchDir::new();
        let path = dir.store();
        drop(Database::create(&path).unwrap());
        let error = expect_err(Database::create(&path).map(drop));
        assert!(matches!(&error, StorageError::Io(text) if text.contains("already exists")));
    }

    #[test]
    fn database_open_of_an_interrupted_initialization_fails_in_the_schema_read() {
        let dir = ScratchDir::new();
        let path = dir.store();
        fabricate_store(&path, None, None);
        let listed_before = listed_families(&path).unwrap();

        let error = expect_err(Database::open(&path).map(drop));
        assert!(matches!(
            error,
            StorageError::MigrationRequired { found: 0, expected }
                if expected == SCHEMA_VERSION as u64
        ));

        let native = open_or_create_native(&path).unwrap();
        assert!(raw_rows(&native, CfId::Meta).is_empty());
        drop(native);
        let mut listed_after = listed_families(&path).unwrap();
        let mut listed_before = listed_before;
        listed_before.sort();
        listed_after.sort();
        assert_eq!(listed_after, listed_before);
    }

    #[test]
    fn database_open_of_an_incomplete_family_set_fails_without_repair() {
        let dir = ScratchDir::new();
        let path = dir.store();
        fabricate_store(&path, Some("index_jobs"), None);
        let mut listed_before = listed_families(&path).unwrap();
        listed_before.sort();

        let error = expect_err(Database::open(&path).map(drop));
        assert!(matches!(&error, StorageError::Io(text)
            if text.starts_with("column family index_jobs is missing")));
        let mut listed_after = listed_families(&path).unwrap();
        listed_after.sort();
        assert_eq!(listed_after, listed_before);
    }
}
