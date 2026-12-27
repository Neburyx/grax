//! RocksDB implementation of the backend-neutral storage contracts: column-family layout, the
//! native create and open, directory lifecycle, the initialization session, and the write path
//! (write sessions, mutation batches, local reads, borrowing traversal).

mod ascending;
#[cfg(test)]
mod auto_traits;
mod batch;
#[cfg_attr(
    not(any(test, feature = "fault-injection")),
    expect(dead_code, reason = "the import command is not written yet")
)]
mod bulk;
mod checkpoint;
mod checks;
#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
mod copy_files;
#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
mod copy_inventory;
mod definitions;
#[cfg(test)]
mod discarded_writes;
mod fault;
mod figures;
#[cfg(test)]
mod fixtures;
mod health;
#[cfg(test)]
mod latch_tests;
mod lease;
mod lifecycle;
mod maintenance;
#[cfg(any(test, feature = "fault-injection"))]
mod observe;
#[cfg(test)]
mod ordering;
mod owner;
#[cfg(test)]
mod pending_view;
mod read;
#[cfg(any(test, feature = "fault-injection"))]
mod rejection_fixtures;
#[cfg(test)]
mod scratch;
#[cfg(test)]
mod seam_scans;
mod shared;
mod shutdown;
mod signals;
mod snapshot;
mod status;
mod traversal;
mod write;

use std::{path::Path, sync::Arc};

use rocksdb::{BoundColumnFamily, OptimisticTransactionOptions, WriteOptions};

use crate::{kv::latch::WriteLatch, StorageError};

#[cfg(any(test, feature = "fault-injection"))]
use super::fault::OpenRecordStep;
use super::{
    codec::{CodecError, LogicalValue},
    family::CfId,
    identity::{refuse_existing_target, refuse_unresolved_target},
    lifecycle::{resolve_portable_target, DatabaseLifecycle, DatabaseTarget, DatabaseTargetKind},
    owner::InitializationSession,
};
pub(crate) use ascending::Ascending;
pub(crate) use batch::RocksMutationBatch;
pub(crate) use bulk::engine_file_name;
#[cfg(any(test, feature = "fault-injection"))]
pub use bulk::BulkEngineSettings;
pub(crate) use bulk::RocksBulkStore;
pub use bulk::{FamilyPart, FamilyWriter, BULK_FILTER_KEYS};
use definitions::{column_family_name, NativeDb, NativeTxn};
use lease::LeaseRegistry;
pub(crate) use lifecycle::RocksDatabaseLifecycle;
pub(crate) use read::RocksLocalRead;
#[cfg(test)]
pub(crate) use read::RocksValueGuard;
#[cfg(any(test, feature = "fault-injection"))]
pub use rejection_fixtures::{
    closed_store_fingerprint, fabricate_refused_store, mutate_closed_store, RefusedStore,
    StoreEdit, StoreFingerprint,
};
pub(crate) use shared::Share;
pub(crate) use snapshot::{KeyProbe, RocksSnapshot, RocksTraversal};
use status::Site;
pub(crate) use traversal::RocksBorrowingTraversal;
pub(crate) use write::RocksWriteSession;

/// The RocksDB database owner. Its neutral owner contract is implemented in `owner`.
pub(crate) struct RocksDatabaseOwner {
    /// Shared so that a snapshot lease and its cursors keep the engine open after the owner is gone.
    inner: Arc<NativeDb>,
    /// The cache and write-buffer manager the engine was opened with.
    resources: definitions::StoreResources,
    leases: Arc<LeaseRegistry>,
    /// Shared with what reads the engine without holding the owner: leases and scans.
    latch: Arc<WriteLatch>,
    /// Writes refused because a cursor or read was live on the session, over every session.
    #[cfg(any(test, feature = "fault-injection"))]
    refused_writes: Arc<std::sync::atomic::AtomicU64>,
    /// Sets of maintenance figures read so far.
    #[cfg(any(test, feature = "fault-injection"))]
    figure_reads: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "fault-injection"))]
    faults: Option<crate::kv::fault::FaultPlan>,
    /// The stall signal a test reports in place of the engine's.
    #[cfg(any(test, feature = "fault-injection"))]
    forced_stall: std::sync::Mutex<Option<crate::StallSignal>>,
}

/// Runs `run` on this thread and also returns how many deleted entries the engine's iterators
/// stepped over during it. Committed deletions count; a transaction's own pending ones do not.
#[cfg(test)]
pub(crate) fn deleted_entries_skipped<T>(run: impl FnOnce() -> T) -> (T, u64) {
    use rocksdb::{
        perf::{set_perf_stats, PerfStatsLevel},
        PerfContext, PerfMetric,
    };

    set_perf_stats(PerfStatsLevel::EnableCount);
    let mut context = PerfContext::default();
    context.reset();
    let out = run();
    let skipped = context.metric(PerfMetric::InternalDeleteSkippedCount);
    set_perf_stats(PerfStatsLevel::Disable);
    (out, skipped)
}

/// A closed store's native handle for the helpers below. Automatic compaction is off: the engine
/// rewrites a lone table on its own, and meets a damaged one at a time of its choosing.
#[cfg(test)]
fn open_uncompacted_native_for_test(store: &Path) -> definitions::NativeDb {
    let mut options =
        crate::kv::owner::StoreOptions::from(crate::MemoryConfig::DEFAULT_STORE_CACHE);
    options.no_automatic_compaction = true;
    definitions::open_native(
        store,
        definitions::DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
        &definitions::StoreResources::new(&options),
    )
    .unwrap()
}

/// Writes rows straight into the families of a closed store, bypassing the neutral writers that
/// reject malformed keys. The store must not be open elsewhere.
#[cfg(test)]
pub(crate) fn plant_rows_for_test(store: &Path, rows: &[(CfId, Vec<u8>, Vec<u8>)]) {
    let native = open_uncompacted_native_for_test(store);
    for (family, key, value) in rows {
        fixtures::raw_put(&native, *family, key, value);
    }
}

/// [`plant_rows_for_test`] for a row that must be gone.
#[cfg(test)]
pub(crate) fn remove_row_for_test(store: &Path, family: CfId, key: &[u8]) {
    let native = open_uncompacted_native_for_test(store);
    fixtures::raw_delete(&native, family, key);
}

/// Writes one row whose key is nine `0xff` bytes into the `Nodes` family of an existing, closed
/// store. Every valid node key is an eight-byte big-endian id, so this key sorts after all of them
/// and fails width decoding. A missing store is refused, never created.
#[cfg(any(test, feature = "fault-injection"))]
pub(crate) fn plant_malformed_node_key_for_test(store: &Path) -> Result<(), StorageError> {
    plant_row_for_test(store, CfId::Nodes, [0xff_u8; 9], [0xab_u8; 8])
}

/// Writes a three-byte value under the key of `(label, prop)` in the `IndexByDefinition` family of
/// an existing, closed store. A valid value is eight bytes, so the next lookup of that definition
/// fails to decode. A missing store is refused, never created.
#[cfg(any(test, feature = "fault-injection"))]
pub(crate) fn plant_malformed_index_definition_for_test(
    store: &Path,
    label: u32,
    prop: u32,
) -> Result<(), StorageError> {
    plant_row_for_test(
        store,
        CfId::IndexByDefinition,
        crate::tables::k_index_def(label, prop),
        [0xab_u8; 3],
    )
}

/// Writes a three-byte value (a valid one is eight) as the stored schema version of an existing,
/// closed store, so the next open recovers and then fails to read it. A missing store is refused,
/// never created.
#[cfg(any(test, feature = "fault-injection"))]
pub(crate) fn plant_malformed_schema_version_for_test(store: &Path) -> Result<(), StorageError> {
    plant_row_for_test(
        store,
        CfId::Meta,
        crate::tables::M_SCHEMA_VERSION.as_bytes(),
        [0xab_u8; 3],
    )
}

/// The one commit the planting seams make: one row into `family` of a closed store.
#[cfg(any(test, feature = "fault-injection"))]
fn plant_row_for_test(
    store: &Path,
    family: CfId,
    key: impl AsRef<[u8]>,
    value: impl AsRef<[u8]>,
) -> Result<(), StorageError> {
    let resources = definitions::default_resources();
    let owner = RocksDatabaseOwner::from_native(
        definitions::open_native(
            store,
            definitions::DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
            &resources,
        )?,
        resources,
    );
    let handle = owner.family_handle(family)?;
    let txn = owner.native_txn();
    txn.put_cf(&handle, key, value)
        .map_err(|error| StorageError::Io(error.to_string()))?;
    txn.commit()
        .map_err(|error| StorageError::Io(error.to_string()))
}

/// Flushes the `Nodes` family of a closed store and flips a byte in each of its table files, so a
/// later read of a damaged block is a real engine failure. The store must not be open elsewhere.
#[cfg(test)]
pub(crate) fn damage_nodes_tables_for_test(store: &Path) {
    damage_nodes_tables_at_for_test(store, 50);
}

/// The same, with the byte at `offset` of each file, so that only the block holding it is damaged.
#[cfg(test)]
pub(crate) fn damage_nodes_tables_at_for_test(store: &Path, offset: usize) {
    let native = open_uncompacted_native_for_test(store);
    let handle = native.cf_handle(column_family_name(CfId::Nodes)).unwrap();
    native.flush_cf(&handle).unwrap();
    let files: Vec<_> = native
        .live_files()
        .unwrap()
        .into_iter()
        .filter(|file| file.column_family_name == column_family_name(CfId::Nodes))
        .map(|file| store.join(file.name.trim_start_matches('/')))
        .collect();
    drop(handle);
    drop(native);
    assert!(!files.is_empty(), "the flush wrote no table file");
    for path in files {
        let mut contents = std::fs::read(&path).unwrap();
        contents[offset] ^= 0xFF;
        std::fs::write(&path, contents).unwrap();
    }
}

#[cfg(any(test, feature = "fault-injection"))]
impl RocksDatabaseOwner {
    /// Read leases opened so far, released or not.
    pub(crate) fn leases_opened_for_test(&self) -> u64 {
        self.leases.opened() as u64
    }
}

#[cfg(test)]
impl RocksDatabaseOwner {
    /// Leased snapshot iterators requested so far (not transaction-local ones). Kept apart from the lease observation, whose equality
    /// other tests compare across successful traversals.
    pub(crate) fn iterators_opened_for_test(&self) -> u64 {
        self.leases.iterators() as u64
    }

    pub(crate) fn lease_observation_for_test(&self) -> crate::kv::owner::LeaseObservation {
        crate::kv::owner::LeaseObservation {
            live_leases: self.leases.live() as u64,
            leases_opened: self.leases.opened() as u64,
            engine_snapshots: self
                .inner
                .property_int_value(rocksdb::properties::NUM_SNAPSHOTS.as_c_str())
                .expect("the engine reports its snapshot count")
                .expect("the snapshot count is an integer property"),
        }
    }
}

impl RocksDatabaseOwner {
    fn from_native(inner: NativeDb, resources: definitions::StoreResources) -> Self {
        Self {
            inner: Arc::new(inner),
            resources,
            leases: Arc::default(),
            latch: Arc::default(),
            #[cfg(any(test, feature = "fault-injection"))]
            refused_writes: Arc::default(),
            #[cfg(any(test, feature = "fault-injection"))]
            figure_reads: std::sync::atomic::AtomicU64::default(),
            #[cfg(any(test, feature = "fault-injection"))]
            faults: None,
            #[cfg(any(test, feature = "fault-injection"))]
            forced_stall: std::sync::Mutex::default(),
        }
    }

    #[cfg(any(test, feature = "fault-injection"))]
    fn live_reads(&self) -> traversal::LiveReads {
        traversal::LiveReads::counting(Arc::clone(&self.refused_writes))
    }

    #[cfg(not(any(test, feature = "fault-injection")))]
    fn live_reads(&self) -> traversal::LiveReads {
        traversal::LiveReads::default()
    }

    fn family_handle(&self, family: CfId) -> Result<Arc<BoundColumnFamily<'_>>, StorageError> {
        bound_family(&self.inner, family)
    }

    /// Rewrites the schema row with the value it holds and flushes its family. An open that
    /// replays a log makes the engine write a new manifest and delete that log, and nothing
    /// written later would show a manifest cut back past those records; the flush adds records
    /// after them. Not a write session, so `commit_seq` stays as it is.
    fn write_open_record(&self) -> Result<(), StorageError> {
        #[cfg(any(test, feature = "fault-injection"))]
        if self.resources.untracked_logs || self.resources.no_open_record {
            return Ok(());
        }
        let meta = self.family_handle(CfId::Meta)?;
        let key = crate::tables::M_SCHEMA_VERSION.as_bytes();
        let txn = self.native_txn();
        let Some(value) = txn
            .get_cf(&meta, key)
            .map_err(|error| self.latch.engine_status(&error, Site::Read))?
        else {
            return Ok(());
        };
        txn.put_cf(&meta, key, value)
            .map_err(|error| self.latch.engine_status(&error, Site::Write))?;
        #[cfg(any(test, feature = "fault-injection"))]
        self.open_record_step(OpenRecordStep::BeforeWrite)?;
        #[cfg(any(test, feature = "fault-injection"))]
        self.before_commit(&txn)?;
        txn.commit()
            .map_err(|error| self.latch.engine_status(&error, Site::Commit))?;
        self.latch.commit_succeeded();
        #[cfg(any(test, feature = "fault-injection"))]
        self.open_record_step(OpenRecordStep::BeforeFlush)?;
        self.inner
            .flush_cf(&meta)
            .map_err(|error| self.latch.engine_status(&error, Site::Flush))?;
        #[cfg(any(test, feature = "fault-injection"))]
        self.open_record_step(OpenRecordStep::AfterFlush)?;
        Ok(())
    }

    /// One optimistic transaction with a synced commit and no snapshot: the transaction every
    /// session type starts from.
    fn native_txn(&self) -> NativeTxn<'_> {
        let mut write_options = WriteOptions::default();
        write_options.set_sync(true);
        self.inner
            .transaction_opt(&write_options, &OptimisticTransactionOptions::default())
    }
}

/// The open handle of `family` on `db`; the one place the "not open" error is spelled.
fn bound_family(db: &NativeDb, family: CfId) -> Result<Arc<BoundColumnFamily<'_>>, StorageError> {
    let name = column_family_name(family);
    db.cf_handle(name)
        .ok_or_else(|| StorageError::Io(format!("column family {name} is not open")))
}

/// One native transaction used only to bring a freshly created store into its initial state and
/// committed exactly once. Deliberately not a write session: it never touches the `commit_seq`
/// counter, so a value written as `0` stays `0`.
pub(crate) struct RocksInitializationSession<'db> {
    owner: &'db RocksDatabaseOwner,
    txn: NativeTxn<'db>,
}

impl<'db> RocksInitializationSession<'db> {
    pub(crate) fn begin(owner: &'db RocksDatabaseOwner) -> Result<Self, StorageError> {
        Ok(Self {
            owner,
            txn: owner.native_txn(),
        })
    }
}

impl InitializationSession for RocksInitializationSession<'_> {
    /// The families are created with the store; this checks that `family` is open.
    fn initialize_family(&self, family: CfId) -> Result<(), StorageError> {
        self.owner.family_handle(family)?;
        Ok(())
    }

    /// Scoped to `CfId::Meta`, the only family initialization writes.
    fn logical_put(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        value: LogicalValue<'_>,
    ) -> Result<(), StorageError> {
        match family {
            CfId::Meta => {
                let key = family.descriptor().key.encode(key).map_err(codec_error)?;
                let value = family
                    .descriptor()
                    .value
                    .encode(value)
                    .map_err(codec_error)?;
                let handle = self.owner.family_handle(family)?;
                self.txn
                    .put_cf(&handle, key.as_bytes(), value.as_bytes())
                    .map_err(|error| self.owner.latch.engine_status(&error, Site::Write))
            }
            _ => Err(StorageError::Codec(format!(
                "initialization logical put is unsupported for family {}",
                family.descriptor().name
            ))),
        }
    }

    fn commit(self) -> Result<(), StorageError> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.owner.before_commit(&self.txn)?;
        self.txn
            .commit()
            .map_err(|error| self.owner.latch.engine_status(&error, Site::InitCommit))?;
        self.owner.latch.commit_succeeded();
        Ok(())
    }
}

/// The refusal of a create whose reservation met an existing entry. The target is resolved again, so
/// the refusal is the one admission would have given. An entry that does not resolve is classified
/// from a no-follow look taken afterwards: `Other` for a symlink that was seen, otherwise no kind.
/// Inspection that fails here never replaces the typed refusal.
fn target_exists(path: &Path) -> StorageError {
    let intended = RocksDatabaseLifecycle::ENGINE;
    match resolve_portable_target(path) {
        Ok(existing) if !matches!(existing, DatabaseTarget::Missing { .. }) => {
            refuse_existing_target(&existing, intended)
        }
        Ok(_) | Err(_) => {
            let seen_link = std::fs::symlink_metadata(path)
                .is_ok_and(|metadata| metadata.file_type().is_symlink());
            refuse_unresolved_target(intended, seen_link.then_some(DatabaseTargetKind::Other))
        }
    }
}

fn codec_error(error: CodecError) -> StorageError {
    StorageError::Codec(format!("{error:?}"))
}

#[cfg(test)]
mod tests {
    use rocksdb::ErrorKind;
    use std::io::{BufRead, Read, Write};
    use std::path::{Path, PathBuf};

    use super::definitions::{
        create_native, default_family_is_empty, default_resources, first_missing_family,
        listed_families, open_or_create_native, DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
    };
    use super::fixtures::{assert_layout_rejection, expect_err, owner_without, raw_rows, resolve};
    use super::scratch::{fabricate_store, tree_contents, ScratchDir};
    use super::*;
    #[cfg(unix)]
    use crate::kv::identity::rejection_support::assert_target_exists_observed;
    use crate::kv::identity::rejection_support::{self, assert_target_exists};
    use crate::kv::identity::{EngineIdentity, LayoutFinding, RecordedEngine};
    use crate::kv::lifecycle::{DatabaseLifecycle, DatabaseTargetKind};
    use crate::kv::owner::DatabaseOwner;
    use crate::tables;

    const HOLDER_STORE_ENV: &str = "GRAX_ROCKS_LOCK_HOLDER_STORE";

    fn sorted_listing(path: &Path) -> Vec<String> {
        let mut listed = listed_families(path).unwrap();
        listed.sort();
        listed
    }

    #[test]
    fn fresh_store_has_the_25_families_default_empty_and_commit_seq_zero() {
        let dir = ScratchDir::new();
        let owner = RocksDatabaseOwner::create(&resolve(&dir.store()), 0).unwrap();
        let session = RocksInitializationSession::begin(&owner).unwrap();
        for family in CfId::ALL {
            session.initialize_family(family).unwrap();
        }
        session
            .logical_put(
                CfId::Meta,
                LogicalValue::Utf8(tables::M_COMMIT_SEQ),
                LogicalValue::Bytes(&0u64.to_be_bytes()),
            )
            .unwrap();
        session.commit().unwrap();

        assert_eq!(
            raw_rows(&owner.inner, CfId::Meta),
            vec![(tables::M_COMMIT_SEQ.as_bytes().to_vec(), vec![0u8; 8])]
        );
        for family in CfId::ALL.into_iter().filter(|family| *family != CfId::Meta) {
            assert!(raw_rows(&owner.inner, family).is_empty(), "{family:?}");
        }
        assert!(default_family_is_empty(&owner.inner).unwrap());
        drop(owner);

        let listed = sorted_listing(&dir.store());
        assert_eq!(listed.len(), 26);
        assert_eq!(first_missing_family(&listed), None);
        assert!(RocksDatabaseOwner::open(&resolve(&dir.store()), 0).is_ok());
    }

    #[test]
    fn an_initialization_session_dropped_without_commit_leaves_no_row() {
        let dir = ScratchDir::new();
        let owner = RocksDatabaseOwner::create(&resolve(&dir.store()), 0).unwrap();
        let session = RocksInitializationSession::begin(&owner).unwrap();
        for family in CfId::ALL {
            session.initialize_family(family).unwrap();
        }
        session
            .logical_put(
                CfId::Meta,
                LogicalValue::Utf8(tables::M_SCHEMA_VERSION),
                LogicalValue::Bytes(&u64::from(tables::SCHEMA_VERSION).to_be_bytes()),
            )
            .unwrap();
        drop(session);

        let assert_no_row = |owner: &RocksDatabaseOwner| {
            for family in CfId::ALL {
                assert!(raw_rows(&owner.inner, family).is_empty(), "{family:?}");
            }
            assert!(default_family_is_empty(&owner.inner).unwrap());
        };
        assert_no_row(&owner);
        drop(owner);
        assert_no_row(&RocksDatabaseOwner::open(&resolve(&dir.store()), 0).unwrap());
    }

    #[test]
    fn initialization_logical_put_is_meta_only() {
        let dir = ScratchDir::new();
        let owner = RocksDatabaseOwner::create(&resolve(&dir.store()), 0).unwrap();
        let session = RocksInitializationSession::begin(&owner).unwrap();
        let error = session
            .logical_put(
                CfId::Nodes,
                LogicalValue::U64(1),
                LogicalValue::Bytes(b"value"),
            )
            .unwrap_err();
        assert!(matches!(error, StorageError::Codec(text)
            if text == "initialization logical put is unsupported for family nodes"));
    }

    #[test]
    fn initialize_family_fails_for_a_family_the_store_lacks() {
        let dir = ScratchDir::new();
        let owner = owner_without(&dir, CfId::IndexJobs);
        let session = RocksInitializationSession::begin(&owner).unwrap();
        assert!(session.initialize_family(CfId::Nodes).is_ok());
        let error = session.initialize_family(CfId::IndexJobs).unwrap_err();
        assert!(matches!(error, StorageError::Io(text)
            if text == "column family index_jobs is not open"));
    }

    #[test]
    fn create_refuses_an_existing_target() {
        let dir = ScratchDir::new();

        let empty = dir.root().join("empty-directory");
        std::fs::create_dir(&empty).unwrap();
        let file = dir.root().join("file");
        std::fs::write(&file, b"not a store").unwrap();
        let store = dir.root().join("complete-store");
        drop(open_or_create_native(&store).unwrap());

        let before = tree_contents(dir.root());
        let cases = [
            (
                &empty,
                DatabaseTargetKind::Directory,
                RecordedEngine::NotRead,
            ),
            (&file, DatabaseTargetKind::File, RecordedEngine::NotRead),
            (
                &store,
                DatabaseTargetKind::Directory,
                RecordedEngine::FromShape(EngineIdentity::RocksDb),
            ),
        ];
        for (path, kind, engine) in cases {
            let error = expect_err(RocksDatabaseOwner::create(&resolve(path), 0));
            assert_target_exists(&error, EngineIdentity::RocksDb, kind, engine);
        }
        assert_eq!(tree_contents(dir.root()), before);
    }

    #[test]
    fn create_refuses_a_target_that_appears_after_the_check() {
        let dir = ScratchDir::new();
        let names = ["empty", "foreign", "file", "engine-shaped", "other-engine"];
        let [empty, foreign, file, engine_shaped, other_engine] =
            names.map(|name| dir.root().join(name));
        let targets = [&empty, &foreign, &file, &engine_shaped, &other_engine].map(|p| resolve(p));
        std::fs::create_dir(&empty).unwrap();
        std::fs::create_dir(&foreign).unwrap();
        std::fs::write(foreign.join("keep"), b"foreign bytes").unwrap();
        std::fs::write(&file, b"not a store").unwrap();
        std::fs::create_dir(&engine_shaped).unwrap();
        std::fs::write(engine_shaped.join("CURRENT"), b"MANIFEST-000001\n").unwrap();
        std::fs::write(&other_engine, rejection_support::REDB_HEADER).unwrap();
        let before = tree_contents(dir.root());

        let intended = EngineIdentity::RocksDb;
        let expected = [
            (DatabaseTargetKind::Directory, RecordedEngine::NotRead),
            (DatabaseTargetKind::Directory, RecordedEngine::NotRead),
            (DatabaseTargetKind::File, RecordedEngine::NotRead),
            (
                DatabaseTargetKind::Directory,
                RecordedEngine::FromShape(intended),
            ),
        ];
        for (target, (kind, engine)) in targets.iter().zip(expected) {
            let error = expect_err(RocksDatabaseOwner::create(target, 0));
            assert_target_exists(&error, intended, kind, engine);
        }
        let error = expect_err(RocksDatabaseOwner::create(&targets[4], 0));
        rejection_support::assert_shape_migration_required(
            &error,
            intended,
            DatabaseTargetKind::File,
            EngineIdentity::Redb,
        );
        assert_eq!(tree_contents(dir.root()), before);
    }

    #[cfg(unix)]
    #[test]
    fn target_exists_stays_typed_when_the_target_cannot_be_resolved() {
        use std::os::unix::fs::{symlink, PermissionsExt};

        let intended = EngineIdentity::RocksDb;
        let dir = ScratchDir::new();

        let absent = dir.root().join("absent");
        assert_target_exists_observed(
            &target_exists(&absent),
            intended,
            None,
            RecordedEngine::NotRead,
        );

        let (first, second) = (dir.root().join("first"), dir.root().join("second"));
        symlink(&second, &first).unwrap();
        symlink(&first, &second).unwrap();
        assert!(resolve_portable_target(&first).is_err());
        assert_target_exists_observed(
            &target_exists(&first),
            intended,
            Some(DatabaseTargetKind::Other),
            RecordedEngine::NotRead,
        );
        assert_eq!(std::fs::read_link(&first).unwrap(), second);
        assert_eq!(std::fs::read_link(&second).unwrap(), first);

        /// Puts a directory's saved permissions back: checked on the normal path, and retried
        /// without panicking if the test unwinds first.
        struct Restore {
            path: PathBuf,
            original: Option<std::fs::Permissions>,
        }
        impl Restore {
            fn apply(&mut self) -> std::io::Result<()> {
                if let Some(original) = &self.original {
                    std::fs::set_permissions(&self.path, original.clone())?;
                    self.original = None;
                }
                Ok(())
            }
        }
        impl Drop for Restore {
            fn drop(&mut self) {
                if let Err(error) = self.apply() {
                    let _ = writeln!(
                        std::io::stderr(),
                        "permissions not restored on {}: {error}",
                        self.path.display()
                    );
                }
            }
        }
        let locked = dir.root().join("locked");
        std::fs::create_dir(&locked).unwrap();
        let hidden = locked.join("target");
        let mut restore = Restore {
            original: Some(std::fs::metadata(&locked).unwrap().permissions()),
            path: locked.clone(),
        };
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
        let enforced = std::fs::symlink_metadata(&hidden)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::PermissionDenied)
            && resolve_portable_target(&hidden).is_err();
        assert!(
            enforced,
            "directory permissions are not enforced for this user"
        );
        assert_target_exists_observed(
            &target_exists(&hidden),
            intended,
            None,
            RecordedEngine::NotRead,
        );
        restore.apply().unwrap();
    }

    #[test]
    fn create_never_opens_a_store_that_appears_after_the_check() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        let error = create_native(
            &dir.store(),
            DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
            &default_resources(),
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert_eq!(sorted_listing(&dir.store()).len(), 26);
        assert!(RocksDatabaseOwner::open(&resolve(&dir.store()), 0).is_ok());
    }

    #[test]
    fn open_of_a_complete_store_succeeds_and_creates_nothing_new() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        let before = sorted_listing(&dir.store());
        let owner = RocksDatabaseOwner::open(&resolve(&dir.store()), 0).unwrap();
        assert!(default_family_is_empty(&owner.inner).unwrap());
        drop(owner);
        assert_eq!(sorted_listing(&dir.store()), before);
    }

    #[test]
    fn open_with_one_family_missing_fails_and_leaves_the_directory_unchanged() {
        for family in CfId::ALL {
            let name = column_family_name(family);
            let dir = ScratchDir::new();
            fabricate_store(&dir.store(), Some(name), None);
            let before = tree_contents(dir.root());
            let listed_before = sorted_listing(&dir.store());

            let error = expect_err(RocksDatabaseOwner::open(&resolve(&dir.store()), 0));
            assert_layout_rejection(
                &error,
                LayoutFinding::Missing {
                    count: 1,
                    first: name,
                },
            );
            assert_eq!(tree_contents(dir.root()), before, "{name}");
            assert_eq!(sorted_listing(&dir.store()), listed_before, "{name}");
            assert!(!listed_before.iter().any(|listed| listed == name));
        }
    }

    #[test]
    fn open_of_a_missing_target_fails_and_creates_no_directory() {
        let dir = ScratchDir::new();
        let before = tree_contents(dir.root());
        let error = expect_err(RocksDatabaseOwner::open(&resolve(&dir.store()), 0));
        assert!(matches!(&error, StorageError::Io(text) if text.contains("does not exist")));
        assert!(!dir.store().exists());
        assert_eq!(tree_contents(dir.root()), before);
    }

    #[test]
    fn open_of_a_non_store_directory_or_a_file_fails_unchanged() {
        let dir = ScratchDir::new();
        let empty = dir.root().join("empty-directory");
        std::fs::create_dir(&empty).unwrap();
        let file = dir.root().join("file");
        std::fs::write(&file, b"not a store").unwrap();
        let before = tree_contents(dir.root());

        let error = expect_err(RocksDatabaseOwner::open(&resolve(&empty), 0));
        assert!(matches!(&error, StorageError::Io(text) if text.contains("not a Grax")));
        let error = expect_err(RocksDatabaseOwner::open(&resolve(&file), 0));
        assert!(matches!(&error, StorageError::Io(text) if text.contains("not a directory")));
        assert_eq!(tree_contents(dir.root()), before);
    }

    #[test]
    fn a_foreign_file_in_the_store_directory_is_tolerated_and_survives_destroy() {
        let dir = ScratchDir::new();
        drop(RocksDatabaseOwner::create(&resolve(&dir.store()), 0).unwrap());
        let foreign = dir.store().join(".foreign-marker");
        std::fs::write(&foreign, b"kept").unwrap();

        drop(RocksDatabaseOwner::open(&resolve(&dir.store()), 0).unwrap());
        assert_eq!(std::fs::read(&foreign).unwrap(), b"kept");

        let error = expect_err(RocksDatabaseLifecycle::destroy(&resolve(&dir.store())));
        assert!(matches!(&error, StorageError::Io(text) if text.contains("does not own")));
        assert_eq!(std::fs::read(&foreign).unwrap(), b"kept");
        let remaining = tree_contents(&dir.store());
        assert_eq!(remaining.len(), 1, "{remaining:?}");
    }

    #[test]
    fn second_open_in_the_same_process_is_database_busy() {
        let dir = ScratchDir::new();
        let _held = RocksDatabaseOwner::create(&resolve(&dir.store()), 0).unwrap();
        let target = resolve(&dir.store());
        let error = expect_err(RocksDatabaseOwner::open(&target, 0));
        assert!(
            matches!(&error, StorageError::DatabaseBusy { path } if path == target.path()),
            "{error:?}"
        );
    }

    struct Holder(std::process::Child);

    impl Drop for Holder {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    /// Run twice: as the parent test, and, when re-executed by it with the store path in the
    /// environment, as the process that holds the lock. Nothing is ignored or skipped.
    #[test]
    fn second_open_from_another_process_is_database_busy() {
        if let Some(store) = std::env::var_os(HOLDER_STORE_ENV) {
            let _owner = RocksDatabaseOwner::open(&resolve(&PathBuf::from(store)), 0).unwrap();
            println!("READY");
            std::io::stdout().flush().unwrap();
            let mut rest = Vec::new();
            std::io::stdin().read_to_end(&mut rest).unwrap();
            return;
        }

        let dir = ScratchDir::new();
        drop(RocksDatabaseOwner::create(&resolve(&dir.store()), 0).unwrap());
        let test_path = module_path!().split_once("::").unwrap().1;
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("{test_path}::second_open_from_another_process_is_database_busy"),
                "--nocapture",
            ])
            .env(HOLDER_STORE_ENV, dir.store())
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut holder = Holder(child);
        let mut lines = std::io::BufReader::new(holder.0.stdout.take().unwrap());
        let mut line = String::new();
        loop {
            line.clear();
            assert_ne!(lines.read_line(&mut line).unwrap(), 0, "holder ended early");
            if line.trim() == "READY" {
                break;
            }
        }

        let target = resolve(&dir.store());
        let error = expect_err(RocksDatabaseOwner::open(&target, 0));
        assert!(
            matches!(&error, StorageError::DatabaseBusy { path } if path == target.path()),
            "{error:?}"
        );

        drop(holder.0.stdin.take());
        assert!(holder.0.wait().unwrap().success());
    }
}
