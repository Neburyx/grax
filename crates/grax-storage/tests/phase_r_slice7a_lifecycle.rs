use grax_storage::{
    tables::SCHEMA_VERSION, CompatibilityMismatch, Database, DatabaseTargetKind, DetectedIdentity,
    EngineIdentity, IntendedIdentity, LayoutFinding, RecordedEngine, StorageError,
};
use grax_testkit::{
    OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryConstructionError,
    TemporaryDatabaseTarget,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_PATH: AtomicU64 = AtomicU64::new(0);

fn temp_path(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "grax-r7a-admission-{}-{tag}-{}",
        std::process::id(),
        NEXT_PATH.fetch_add(1, Ordering::Relaxed)
    ))
}

fn expect_error(result: Result<Database, StorageError>) -> StorageError {
    match result {
        Ok(_) => panic!("expected database operation to fail"),
        Err(error) => error,
    }
}

fn remove_file(path: &Path) {
    if path.exists() {
        std::fs::remove_file(path).unwrap();
    }
}

/// Removes a closed database by its shape, without the lifecycle's refusal of symlinked parents.
fn remove_database(path: &Path) {
    #[cfg(feature = "backend-redb")]
    std::fs::remove_file(path).unwrap();
    #[cfg(feature = "backend-rocksdb")]
    std::fs::remove_dir_all(path).unwrap();
}

/// Every byte at `path`, whichever shape it has: a file's contents, or every entry under a
/// directory (`None` for a subdirectory).
fn snapshot(path: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn walk(root: &Path, path: &Path, out: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        let name = path.strip_prefix(root).unwrap().to_path_buf();
        if path.is_dir() {
            out.insert(name, None);
            for entry in std::fs::read_dir(path).unwrap() {
                walk(root, &entry.unwrap().path(), out);
            }
        } else {
            out.insert(name, Some(std::fs::read(path).unwrap()));
        }
    }
    let mut out = BTreeMap::new();
    walk(path, path, &mut out);
    out
}

#[test]
fn create_over_an_existing_file_is_refused_and_reopen_keeps_the_original_lineage() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("file-matrix").unwrap());
    let path = authority.path().unwrap();

    let first = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let first_id = first.handle().database_id();
    drop(first);

    let reopened = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    assert_eq!(reopened.handle().database_id(), first_id);
    drop(reopened);

    #[cfg(feature = "backend-redb")]
    let (engine, target_kind) = (EngineIdentity::Redb, DatabaseTargetKind::File);
    #[cfg(feature = "backend-rocksdb")]
    let (engine, target_kind) = (EngineIdentity::RocksDb, DatabaseTargetKind::Directory);

    let before = snapshot(&path);
    for _ in 0..2 {
        match OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)) {
            Err(TemporaryConstructionError::ConstructorFailed {
                source: error @ StorageError::TargetExists { .. },
                ..
            }) => {
                assert_eq!(error.code(), grax_core::ErrorCode::InvalidArgument);
                let StorageError::TargetExists { compatibility } = error else {
                    unreachable!()
                };
                assert_eq!(
                    *compatibility,
                    CompatibilityMismatch {
                        intended: IntendedIdentity {
                            engine,
                            schema: u64::from(SCHEMA_VERSION),
                        },
                        detected: DetectedIdentity {
                            target_kind: Some(target_kind),
                            engine: RecordedEngine::FromShape(engine),
                            schema: None,
                            layout: LayoutFinding::NotInspected,
                        },
                    }
                );
            }
            Err(other) => panic!("create over an existing file must be refused, got {other:?}"),
            Ok(_) => panic!("create over an existing file must be refused"),
        }
        assert_eq!(
            snapshot(&path),
            before,
            "the refused create changed the database"
        );
    }

    let final_open =
        OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
    assert_eq!(final_open.handle().database_id(), first_id);
    final_open.close().unwrap();
}

/// An existing database at a caller-supplied path with the legacy suffix opens through the ordinary
/// lifecycle: the suffix is not validated, renamed, migrated, or used to select a backend, and no
/// sibling appears beside it.
#[test]
fn explicit_legacy_suffix_path_opens_without_rename_or_migration() {
    let parent = temp_path("legacy-suffix");
    std::fs::create_dir(&parent).unwrap();
    let path = parent.join("existing-database.redb");

    let created = Database::create(&path).unwrap();
    let created_id = created.database_id();
    drop(created);
    let reopened = Database::open(&path).unwrap();
    assert_eq!(reopened.database_id(), created_id);
    drop(reopened);

    let entries = std::fs::read_dir(&parent)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    assert_eq!(entries, [path.file_name().unwrap()]);

    remove_database(&path);
    std::fs::remove_dir(&parent).unwrap();
}

#[test]
fn missing_open_is_io_creates_nothing_and_releases_admission_lock() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("missing-open").unwrap());
    let path = authority.path().unwrap();

    #[cfg(feature = "backend-redb")]
    let expected = {
        let os_error = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap_err();
        format!("I/O error: {os_error}")
    };
    #[cfg(feature = "backend-rocksdb")]
    let expected = format!("database directory does not exist: {}", path.display());
    assert!(matches!(
        expect_error(Database::open(&path)),
        StorageError::Io(message) if message == expected
    ));
    assert!(!path.exists());

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    owned.close().unwrap();
}

#[test]
fn directory_create_and_open_preserve_platform_result_and_leave_directory_reusable() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("directory").unwrap());
    let path = authority.path().unwrap();
    std::fs::create_dir(&path).unwrap();

    let create_error = expect_error(Database::create(&path));
    let open_error = expect_error(Database::open(&path));
    #[cfg(all(unix, feature = "backend-redb"))]
    {
        assert!(matches!(create_error, StorageError::UnsupportedFile));
        assert!(matches!(open_error, StorageError::UnsupportedFile));
    }
    #[cfg(all(not(unix), feature = "backend-redb"))]
    {
        assert!(matches!(create_error, StorageError::Io(_)));
        assert!(matches!(open_error, StorageError::Io(_)));
    }
    // A directory is the right kind on this engine: it is taken, and an empty one is not a store.
    #[cfg(feature = "backend-rocksdb")]
    {
        assert!(
            matches!(create_error, StorageError::TargetExists { .. }),
            "{create_error:?}"
        );
        assert!(
            matches!(&open_error, StorageError::Io(text) if text.starts_with("not a Grax column-family store")),
            "{open_error:?}"
        );
    }
    assert!(path.is_dir());

    std::fs::remove_dir(&path).unwrap();
    // A regular file is the wrong kind on this engine.
    #[cfg(feature = "backend-rocksdb")]
    {
        std::fs::write(&path, b"ordinary").unwrap();
        let create_error = expect_error(Database::create(&path));
        assert!(
            matches!(create_error, StorageError::TargetExists { .. }),
            "{create_error:?}"
        );
        let open_error = expect_error(Database::open(&path));
        assert!(
            matches!(&open_error, StorageError::Io(text) if text.starts_with("database target is not a directory")),
            "{open_error:?}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"ordinary");
        std::fs::remove_file(&path).unwrap();
    }
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    owned.close().unwrap();
}

#[cfg(all(unix, feature = "backend-redb"))]
#[test]
fn fifo_create_and_open_match_raw_redb_without_replacing_the_fifo() {
    use std::os::unix::fs::FileTypeExt;
    use std::process::Command;

    fn make_fifo(path: &Path) {
        assert!(Command::new("mkfifo").arg(path).status().unwrap().success());
    }
    fn raw_error(path: &Path, create: bool) -> String {
        let mut builder = redb::Builder::new();
        builder.set_cache_size(1024 * 1024);
        let result = if create {
            builder.create(path)
        } else {
            builder.open(path)
        };
        match result {
            Ok(_) => panic!("expected raw redb FIFO operation to fail"),
            Err(error) => error.to_string(),
        }
    }
    fn grax_io_error(result: Result<Database, StorageError>) -> String {
        match expect_error(result) {
            StorageError::Io(message) => message,
            other => panic!(
                "expected Grax FIFO operation to retain the underlying I/O error, got {other:?}"
            ),
        }
    }

    for (operation, create) in [("create", true), ("open", false)] {
        let raw = temp_path(&format!("fifo-raw-{operation}"));
        let grax = temp_path(&format!("fifo-grax-{operation}"));
        make_fifo(&raw);
        make_fifo(&grax);
        let actual = if create {
            grax_io_error(Database::create(&grax))
        } else {
            grax_io_error(Database::open(&grax))
        };
        assert_eq!(actual, raw_error(&raw, create));
        assert!(std::fs::symlink_metadata(&grax)
            .unwrap()
            .file_type()
            .is_fifo());
        remove_file(&raw);
        remove_file(&grax);
    }
}

#[cfg(all(unix, feature = "backend-redb"))]
#[test]
fn hard_link_create_and_open_remain_unsupported_file() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("hard-link-target").unwrap(),
    );
    let path = authority.path().unwrap();
    let alias = temp_path("hard-link-alias");
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    drop(owned);
    std::fs::hard_link(&path, &alias).unwrap();

    for error in [
        expect_error(Database::create(&alias)),
        expect_error(Database::open(&alias)),
    ] {
        assert!(matches!(error, StorageError::UnsupportedFile));
        assert_eq!(error.code(), grax_core::ErrorCode::UnsupportedFile);
    }

    remove_file(&alias);
    authority.checked_cleanup().unwrap();
}

#[test]
fn owner_and_schema_open_failures_release_provisional_admission() {
    let corrupt = temp_path("corrupt-open");
    std::fs::write(&corrupt, b"not a Grax database").unwrap();
    assert!(matches!(
        expect_error(Database::open(&corrupt)),
        StorageError::Io(_)
    ));
    assert!(matches!(
        expect_error(Database::open(&corrupt)),
        StorageError::Io(_)
    ));
    remove_file(&corrupt);

    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("schema-open").unwrap());
    let schema = authority.path().unwrap();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    owned.handle().tamper_schema_version_for_test(1).unwrap();
    drop(owned);
    for _ in 0..2 {
        assert!(matches!(
            expect_error(Database::open(&schema)),
            StorageError::MigrationRequired { .. }
        ));
    }
    authority.checked_cleanup().unwrap();
}

#[test]
fn clone_and_snapshot_retain_transferred_path_lock_until_final_drop() {
    let clone_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("clone-retention").unwrap(),
    );
    let clone_path = clone_authority.path().unwrap();
    let owned =
        OwnedTemporaryDatabase::create(&clone_authority, |path| Database::create(path)).unwrap();
    let retained = owned.retain(|database| database.clone());
    drop(owned);
    assert!(matches!(
        Database::open(&clone_path),
        Err(StorageError::DatabaseBusy { .. })
    ));
    drop(retained);
    let reopened =
        OwnedTemporaryDatabase::create(&clone_authority, |path| Database::open(path)).unwrap();
    reopened.close().unwrap();

    let snapshot_authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("snapshot-retention").unwrap(),
    );
    let snapshot_path = snapshot_authority.path().unwrap();
    let owned =
        OwnedTemporaryDatabase::create(&snapshot_authority, |path| Database::create(path)).unwrap();
    let snapshot = owned.retain(|database| database.snapshot_read().unwrap());
    drop(owned);
    assert!(matches!(
        Database::open(&snapshot_path),
        Err(StorageError::DatabaseBusy { .. })
    ));
    drop(snapshot);
    let reopened =
        OwnedTemporaryDatabase::create(&snapshot_authority, |path| Database::open(path)).unwrap();
    reopened.close().unwrap();
}
