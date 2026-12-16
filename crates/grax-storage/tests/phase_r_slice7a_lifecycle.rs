use grax_storage::{
    tables::SCHEMA_VERSION, CompatibilityMismatch, Database, DatabaseTargetKind, DetectedIdentity,
    EngineIdentity, IntendedIdentity, LayoutFinding, RecordedEngine, StorageError,
};
use grax_testkit::{
    OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryConstructionError,
    TemporaryDatabaseTarget,
};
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

#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "a database is a directory on this engine; this test handles it as a single file (file check, read, unlink or hard link)"
)]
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

    let before = std::fs::read(&path).unwrap();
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
                            engine: EngineIdentity::Redb,
                            schema: u64::from(SCHEMA_VERSION),
                        },
                        detected: DetectedIdentity {
                            target_kind: Some(DatabaseTargetKind::File),
                            engine: RecordedEngine::FromShape(EngineIdentity::Redb),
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
            std::fs::read(&path).unwrap(),
            before,
            "the refused create changed the file"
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
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "a database is a directory on this engine; this test handles it as a single file (file check, read, unlink or hard link)"
)]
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

    remove_file(&path);
    std::fs::remove_dir(&parent).unwrap();
}

#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "opening a missing path reports this engine's own I/O error text; this test expects the operating system's file-open error text"
)]
#[test]
fn missing_open_is_io_creates_nothing_and_releases_admission_lock() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("missing-open").unwrap());
    let path = authority.path().unwrap();

    let expected = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap_err();
    assert!(matches!(
        expect_error(Database::open(&path)),
        StorageError::Io(message) if message == format!("I/O error: {expected}")
    ));
    assert!(!path.exists());

    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    owned.close().unwrap();
}

#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "a database is a directory on this engine, so a directory target is not refused as the wrong kind and a regular file target is; this test expects the reverse"
)]
#[test]
fn directory_create_and_open_preserve_platform_result_and_leave_directory_reusable() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("directory").unwrap());
    let path = authority.path().unwrap();
    std::fs::create_dir(&path).unwrap();

    let create_error = expect_error(Database::create(&path));
    let open_error = expect_error(Database::open(&path));
    #[cfg(unix)]
    {
        assert!(matches!(create_error, StorageError::UnsupportedFile));
        assert!(matches!(open_error, StorageError::UnsupportedFile));
    }
    #[cfg(not(unix))]
    {
        assert!(matches!(create_error, StorageError::Io(_)));
        assert!(matches!(open_error, StorageError::Io(_)));
    }
    assert!(path.is_dir());

    std::fs::remove_dir(&path).unwrap();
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

#[cfg(unix)]
#[cfg_attr(
    feature = "backend-rocksdb",
    ignore = "a database is a directory on this engine; this test handles it as a single file (file check, read, unlink or hard link)"
)]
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
