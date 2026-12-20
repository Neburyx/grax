//! Measuring a store, or probing a path inside it, never releases the engine lock this process
//! holds on it. After each step a second process tries to open the store. Unix only.
#![cfg(unix)]
#![forbid(unsafe_code)]

mod contender;

use std::os::unix::fs::MetadataExt;
use std::path::Path;

use contender::{run_open_contender, Outcome};
use grax_storage::tables::SCHEMA_VERSION;
use grax_storage::{
    database_physical_bytes, CompatibilityMismatch, Database, DatabaseTargetKind, DetectedIdentity,
    EngineIdentity, IntendedIdentity, LayoutFinding, RecordedEngine, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const ENTRY: &str = "contender_child_entrypoint";

/// The child entry point; the parent starts it with the store's path in the environment.
#[test]
fn contender_child_entrypoint() {
    contender::child_body();
}

fn reserve(tag: &str) -> TemporaryCleanupAuthority {
    TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap())
}

fn assert_held(authority: &TemporaryCleanupAuthority, after: &str) {
    assert_eq!(
        run_open_contender(authority, ENTRY),
        Outcome::Busy,
        "the store was not held after {after}"
    );
}

/// What the store's `LOCK` is, from metadata alone: identity, length, link count and whether it is
/// a regular file.
fn lock_shape(store: &Path) -> (u64, u64, u64, u64, bool) {
    let metadata = std::fs::symlink_metadata(store.join("LOCK")).unwrap();
    (
        metadata.dev(),
        metadata.ino(),
        metadata.len(),
        metadata.nlink(),
        metadata.file_type().is_file(),
    )
}

#[test]
fn measuring_a_live_store_keeps_its_engine_lock() {
    let authority = reserve("measure-keeps-lock");
    let store = authority.path().unwrap();
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    assert_held(&authority, "creating it");

    owned.handle().lifecycle_measurements().unwrap();
    assert_held(&authority, "its lifecycle measurements");
    database_physical_bytes(&store).unwrap();
    assert_held(&authority, "measuring its directory");
    assert_eq!(database_physical_bytes(store.join("LOCK")).unwrap(), 0);
    assert_held(&authority, "measuring its LOCK as a file target");

    drop(owned);
    assert_eq!(
        run_open_contender(&authority, ENTRY),
        Outcome::Opened,
        "the store was not released by its owner"
    );
    authority.checked_cleanup().unwrap();
}

#[test]
fn opening_or_creating_at_the_lock_path_keeps_the_stores_lock() {
    let authority = reserve("probe-keeps-lock");
    let store = authority.path().unwrap();
    let lock = store.join("LOCK");
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let before = lock_shape(&store);
    assert_eq!((before.2, before.3, before.4), (0, 1, true));

    match Database::open(&lock) {
        Ok(_) => panic!("opening the lock file as a database must fail"),
        Err(StorageError::Io(text)) => assert!(
            text.starts_with("database target is not a directory: ") && text.ends_with("LOCK"),
            "{text}"
        ),
        Err(other) => panic!("unexpected open error: {other:?}"),
    }
    assert_eq!(lock_shape(&store), before);
    assert_held(&authority, "an open at its LOCK path");

    let expected = CompatibilityMismatch {
        intended: IntendedIdentity {
            engine: EngineIdentity::RocksDb,
            schema: u64::from(SCHEMA_VERSION),
        },
        detected: DetectedIdentity {
            target_kind: Some(DatabaseTargetKind::File),
            engine: RecordedEngine::NotRead,
            schema: None,
            layout: LayoutFinding::NotInspected,
        },
    };
    match Database::create(&lock) {
        Ok(_) => panic!("creating at the lock file must fail"),
        Err(StorageError::TargetExists { compatibility }) => assert_eq!(*compatibility, expected),
        Err(other) => panic!("unexpected create error: {other:?}"),
    }
    assert_eq!(lock_shape(&store), before);
    assert_held(&authority, "a create at its LOCK path");

    drop(owned);
    assert_eq!(
        run_open_contender(&authority, ENTRY),
        Outcome::Opened,
        "the store was not released by its owner"
    );
    authority.checked_cleanup().unwrap();
}
