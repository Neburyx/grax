//! RocksDB implementation of the backend-neutral storage contracts: column-family layout, the
//! native create and open, directory lifecycle, the initialization session, and the write path
//! (write sessions, mutation batches, local reads, borrowing traversal).

#[cfg(test)]
mod auto_traits;
mod batch;
mod definitions;
#[cfg(test)]
mod discarded_writes;
mod fault;
#[cfg(test)]
mod fixtures;
mod lease;
mod lifecycle;
#[cfg(any(test, feature = "fault-injection"))]
mod observe;
#[cfg(test)]
mod ordering;
mod owner;
#[cfg(test)]
mod pending_view;
mod read;
#[cfg(test)]
mod scratch;
#[cfg(test)]
mod seam_scans;
mod snapshot;
mod status;
mod traversal;
mod write;

use std::{path::Path, sync::Arc};

use rocksdb::{BoundColumnFamily, ErrorKind, OptimisticTransactionOptions, WriteOptions};

use crate::StorageError;

use super::{
    codec::{CodecError, LogicalValue},
    family::CfId,
    owner::InitializationSession,
};
pub(crate) use batch::RocksMutationBatch;
use definitions::{column_family_name, NativeDb, NativeTxn};
use lease::LeaseRegistry;
pub(crate) use lifecycle::RocksDatabaseLifecycle;
pub(crate) use read::RocksLocalRead;
#[cfg(test)]
pub(crate) use read::RocksValueGuard;
pub(crate) use snapshot::{RocksSnapshot, RocksTraversal};
use status::{engine_status, Site};
pub(crate) use traversal::RocksBorrowingTraversal;
pub(crate) use write::RocksWriteSession;

/// The RocksDB database owner. Its neutral owner contract is implemented in `owner`.
pub(crate) struct RocksDatabaseOwner {
    /// Shared so that a snapshot lease and its cursors keep the engine open after the owner is gone.
    inner: Arc<NativeDb>,
    leases: Arc<LeaseRegistry>,
    /// Writes refused because a cursor or read was live on the session, over every session.
    #[cfg(any(test, feature = "fault-injection"))]
    refused_writes: Arc<std::sync::atomic::AtomicU64>,
    #[cfg(any(test, feature = "fault-injection"))]
    faults: Option<crate::kv::fault::FaultPlan>,
}

/// Writes rows straight into the families of a closed store, bypassing the neutral writers that
/// reject malformed keys. The store must not be open elsewhere.
#[cfg(test)]
pub(crate) fn plant_rows_for_test(store: &Path, rows: &[(CfId, Vec<u8>, Vec<u8>)]) {
    let native = definitions::open_native(store).unwrap();
    for (family, key, value) in rows {
        fixtures::raw_put(&native, *family, key, value);
    }
}

/// Writes one row whose key is nine `0xff` bytes into the `Nodes` family of an existing, closed
/// store. Every valid node key is an eight-byte big-endian id, so this key sorts after all of them
/// and fails width decoding. A missing store is refused, never created.
#[cfg(any(test, feature = "fault-injection"))]
pub(crate) fn plant_malformed_node_key_for_test(store: &Path) -> Result<(), StorageError> {
    let owner = RocksDatabaseOwner::from_native(definitions::open_native(store)?);
    let handle = owner.family_handle(CfId::Nodes)?;
    let txn = owner.native_txn();
    txn.put_cf(&handle, [0xff_u8; 9], [0xab_u8; 8])
        .map_err(|error| StorageError::Io(error.to_string()))?;
    txn.commit()
        .map_err(|error| StorageError::Io(error.to_string()))
}

/// Flushes the `Nodes` family of a closed store and flips a byte in each of its table files, so a
/// later read of a damaged block is a real engine failure. The store must not be open elsewhere.
#[cfg(test)]
pub(crate) fn damage_nodes_tables_for_test(store: &Path) {
    let native = definitions::open_native(store).unwrap();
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
        contents[50] ^= 0xFF;
        std::fs::write(&path, contents).unwrap();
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
    fn from_native(inner: NativeDb) -> Self {
        Self {
            inner: Arc::new(inner),
            leases: Arc::default(),
            #[cfg(any(test, feature = "fault-injection"))]
            refused_writes: Arc::default(),
            #[cfg(any(test, feature = "fault-injection"))]
            faults: None,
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
                    .map_err(|error| engine_status(&error, Site::Write))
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
            .map_err(|error| engine_status(&error, Site::InitCommit))
    }
}

/// Map a native open, create or destroy error, surfacing a held engine lock as
/// [`StorageError::DatabaseBusy`], the classification a second open of the same database gets
/// from the in-process path lock.
fn busy_or_io(path: &Path, error: &rocksdb::Error) -> StorageError {
    if is_lock_conflict(&error.kind(), error.as_ref()) {
        StorageError::DatabaseBusy {
            path: path.to_path_buf(),
        }
    } else {
        StorageError::Io(error.to_string())
    }
}

/// The refusal of a create whose target is already there.
fn target_exists(path: &Path) -> StorageError {
    StorageError::Io(format!(
        "database target already exists: {}",
        path.display()
    ))
}

/// Whether an engine error says the store's `LOCK` file is held. The binding exposes only the
/// message, so this matches the two lock-acquisition contexts of the pinned engine at the start of
/// the message (the rest carries the file path): a second open in this process, and a lock the
/// operating system refuses because another process holds it (`EAGAIN`, or `EACCES` where the
/// platform reports that instead, as the final errno text). The same context with any other
/// errno, and the failure to open the lock file at all, are ordinary I/O errors.
fn is_lock_conflict(kind: &ErrorKind, message: &str) -> bool {
    *kind == ErrorKind::IOError
        && (message.starts_with("IO error: lock hold by current process")
            || (message.starts_with("IO error: While lock file: ")
                && (message.ends_with(": Resource temporarily unavailable")
                    || message.ends_with(": Permission denied"))))
}

fn codec_error(error: CodecError) -> StorageError {
    StorageError::Codec(format!("{error:?}"))
}

fn io(error: impl std::fmt::Display) -> StorageError {
    StorageError::Io(error.to_string())
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, Read, Write};
    use std::path::{Path, PathBuf};

    use super::definitions::{
        create_native, default_family_is_empty, first_missing_family, listed_families,
        open_or_create_native,
    };
    use super::fixtures::{assert_layout_rejection, expect_err, owner_without, raw_rows, resolve};
    use super::scratch::{fabricate_store, tree_contents, ScratchDir};
    use super::*;
    use crate::kv::identity::rejection_support::assert_target_exists;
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
    fn fresh_store_has_the_24_families_default_empty_and_commit_seq_zero() {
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
        assert_eq!(listed.len(), 25);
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
    fn create_refuses_a_directory_that_appears_after_the_check() {
        let dir = ScratchDir::new();
        let empty = dir.root().join("empty-directory");
        let foreign = dir.root().join("foreign-directory");
        let targets = [resolve(&empty), resolve(&foreign)];
        std::fs::create_dir(&empty).unwrap();
        std::fs::create_dir(&foreign).unwrap();
        std::fs::write(foreign.join("keep"), b"foreign bytes").unwrap();
        let before = tree_contents(dir.root());

        for target in &targets {
            let error = expect_err(RocksDatabaseOwner::create(target, 0));
            assert!(
                matches!(&error, StorageError::Io(text)
                    if text.starts_with("database target already exists: ")),
                "{error:?}"
            );
        }
        assert_eq!(tree_contents(dir.root()), before);
    }

    #[test]
    fn create_never_opens_a_store_that_appears_after_the_check() {
        let dir = ScratchDir::new();
        drop(open_or_create_native(&dir.store()).unwrap());
        let error = create_native(&dir.store()).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert_eq!(sorted_listing(&dir.store()).len(), 25);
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

    #[test]
    fn lock_conflict_classification_is_exact() {
        let same_process = "IO error: lock hold by current process, acquire time 1 acquiring \
            thread 2: /db/LOCK: No locks available";
        let other_process = "IO error: While lock file: /db/LOCK: Resource temporarily unavailable";
        let refused_by_the_platform = "IO error: While lock file: /db/LOCK: Permission denied";
        assert!(is_lock_conflict(&ErrorKind::IOError, same_process));
        assert!(is_lock_conflict(&ErrorKind::IOError, other_process));
        assert!(is_lock_conflict(
            &ErrorKind::IOError,
            refused_by_the_platform
        ));

        for message in [
            "IO error: While lock file: /db/LOCK: No locks available",
            "IO error: while open a file for lock: /db/LOCK: Permission denied",
            "IO error: No such file or directory: While opening a file for sequentially \
                reading: /db/CURRENT: No such file or directory",
            "IO error: No such file or directory: While opening a file for sequentially \
                reading: /While lock file: /CURRENT: Resource temporarily unavailable",
            "IO error: No such file or directory: While opening a file for sequentially \
                reading: /lock hold by current process/CURRENT: No such file or directory",
        ] {
            assert!(!is_lock_conflict(&ErrorKind::IOError, message), "{message}");
        }
        for kind in [
            ErrorKind::Corruption,
            ErrorKind::InvalidArgument,
            ErrorKind::Busy,
        ] {
            assert!(!is_lock_conflict(&kind, same_process), "{kind:?}");
            assert!(!is_lock_conflict(&kind, other_process), "{kind:?}");
        }
    }
}
