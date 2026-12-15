//! RocksDB implementation of the backend-neutral storage contracts: column-family layout, the
//! native create and open, directory lifecycle and the initialization session.

mod definitions;
mod lifecycle;
#[cfg(test)]
mod scratch;

use std::{path::Path, sync::Arc};

use rocksdb::{
    BoundColumnFamily, ErrorKind, OptimisticTransactionOptions, Transaction, WriteOptions,
};

use crate::StorageError;

use super::{
    codec::{CodecError, LogicalValue},
    family::CfId,
    lifecycle::{DatabaseLifecycle, DatabaseTarget},
    owner::InitializationSession,
};
use definitions::{
    column_family_name, create_native, first_missing_family, listed_families, open_native, NativeDb,
};
use lifecycle::RocksDatabaseLifecycle;

/// The RocksDB database owner. Its `create` and `open` take the shape of the neutral owner
/// contract; the cache size is accepted and not applied.
pub(crate) struct RocksDatabaseOwner {
    inner: NativeDb,
}

impl RocksDatabaseOwner {
    /// Creates a store at a target that does not exist. The engine also refuses an existing store.
    pub(crate) fn create(
        target: &DatabaseTarget,
        _cache_size: usize,
    ) -> Result<Self, StorageError> {
        RocksDatabaseLifecycle::validate_create(target)?;
        let path = target.path();
        let inner = create_native(path).map_err(|error| busy_or_io(path, &error))?;
        Ok(Self { inner })
    }

    /// Opens an existing complete store and nothing else: never creates a directory, a store or
    /// a column family, and never repairs one. Every rejection that is decided before the native
    /// open leaves the directory untouched.
    pub(crate) fn open(target: &DatabaseTarget, _cache_size: usize) -> Result<Self, StorageError> {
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
        Ok(Self { inner })
    }

    fn family_handle(&self, family: CfId) -> Result<Arc<BoundColumnFamily<'_>>, StorageError> {
        let name = column_family_name(family);
        self.inner
            .cf_handle(name)
            .ok_or_else(|| StorageError::Io(format!("column family {name} is not open")))
    }
}

/// One native transaction used only to bring a freshly created store into its initial state and
/// committed exactly once. Deliberately not a write session: it never touches the `commit_seq`
/// counter, so a value written as `0` stays `0`.
pub(crate) struct RocksInitializationSession<'db> {
    owner: &'db RocksDatabaseOwner,
    txn: Transaction<'db, NativeDb>,
}

impl<'db> RocksInitializationSession<'db> {
    pub(crate) fn begin(owner: &'db RocksDatabaseOwner) -> Result<Self, StorageError> {
        let mut write_options = WriteOptions::default();
        write_options.set_sync(true);
        let txn = owner
            .inner
            .transaction_opt(&write_options, &OptimisticTransactionOptions::default());
        Ok(Self { owner, txn })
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
                    .map_err(io)
            }
            _ => Err(StorageError::Codec(format!(
                "initialization logical put is unsupported for family {}",
                family.descriptor().name
            ))),
        }
    }

    fn commit(self) -> Result<(), StorageError> {
        self.txn.commit().map_err(io)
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
        column_family_descriptors, create_native, default_family_is_empty, listed_families,
        open_or_create_native,
    };
    use super::scratch::{fabricate_store, tree_contents, ScratchDir};
    use super::*;
    use crate::tables;

    const HOLDER_STORE_ENV: &str = "GRAX_ROCKS_LOCK_HOLDER_STORE";

    fn resolve(path: &Path) -> DatabaseTarget {
        RocksDatabaseLifecycle::resolve_target(path).unwrap()
    }

    fn expect_err<T>(result: Result<T, StorageError>) -> StorageError {
        match result {
            Ok(_) => panic!("expected an error"),
            Err(error) => error,
        }
    }

    fn rows(db: &NativeDb, family: CfId) -> Vec<(Vec<u8>, Vec<u8>)> {
        let handle = db.cf_handle(column_family_name(family)).unwrap();
        db.iterator_cf(&handle, rocksdb::IteratorMode::Start)
            .map(|row| {
                let (key, value) = row.unwrap();
                (key.to_vec(), value.to_vec())
            })
            .collect()
    }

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
            rows(&owner.inner, CfId::Meta),
            vec![(tables::M_COMMIT_SEQ.as_bytes().to_vec(), vec![0u8; 8])]
        );
        for family in CfId::ALL.into_iter().filter(|family| *family != CfId::Meta) {
            assert!(rows(&owner.inner, family).is_empty(), "{family:?}");
        }
        assert!(default_family_is_empty(&owner.inner).unwrap());
        drop(owner);

        let listed = sorted_listing(&dir.store());
        assert_eq!(listed.len(), 25);
        assert_eq!(first_missing_family(&listed), None);
        assert!(RocksDatabaseOwner::open(&resolve(&dir.store()), 0).is_ok());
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
        fabricate_store(&dir.store(), Some("index_jobs"), None);
        let descriptors = column_family_descriptors()
            .into_iter()
            .filter(|descriptor| descriptor.name() != "index_jobs")
            .collect::<Vec<_>>();
        let inner =
            NativeDb::open_cf_descriptors(&rocksdb::Options::default(), dir.store(), descriptors)
                .unwrap();
        let owner = RocksDatabaseOwner { inner };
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
        for path in [&empty, &file, &store] {
            let error = expect_err(RocksDatabaseOwner::create(&resolve(path), 0));
            assert!(
                matches!(&error, StorageError::Io(text) if text.contains("already exists")),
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
            assert!(
                matches!(&error, StorageError::Io(text)
                    if text.starts_with(&format!("column family {name} is missing"))),
                "{name}: {error:?}"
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
