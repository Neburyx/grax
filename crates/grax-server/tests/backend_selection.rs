//! The server's database path check and the facade open that follows it.
//!
//! The server never creates or opens a store itself: its construction path is bootstrap validation
//! of the configured path, then a facade create or open. A store the engine created passes the path
//! check and reopens. A redb file is refused by the path check, and a facade open past it reports
//! the typed identity error naming redb.
#![forbid(unsafe_code)]

use std::path::Path;

use grax::Error;
use grax_core::ErrorCode;
use grax_server::{validate_database_path, DatabasePathContext, DatabasePathError};
use grax_storage::{
    selected_database_accepts_existing_target_kind, tables::SCHEMA_VERSION, CompatibilityMismatch,
    Database as StorageDatabase, DatabaseTargetKind, DetectedIdentity, EngineIdentity,
    IntendedIdentity, LayoutFinding, RecordedEngine, StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

/// The nine header bytes of a redb file, written out here rather than imported.
const REDB_HEADER: [u8; 9] = [0x72, 0x65, 0x64, 0x62, 0x1A, 0x0A, 0xA9, 0x0D, 0x0A];

/// Plant a redb file at `path`.
fn plant_redb_file(path: &Path) {
    assert!(
        !selected_database_accepts_existing_target_kind(DatabaseTargetKind::File),
        "a database is a directory, never a file"
    );
    std::fs::write(path, REDB_HEADER).unwrap();
}

fn assert_foreign_shape(error: &StorageError) {
    assert_eq!(error.code(), ErrorCode::MigrationRequired);
    match error {
        StorageError::MigrationRequired {
            found,
            expected,
            compatibility,
        } => {
            assert_eq!((*found, *expected), (0, SCHEMA_VERSION as u64));
            assert_eq!(
                **compatibility,
                CompatibilityMismatch {
                    intended: IntendedIdentity {
                        engine: EngineIdentity::RocksDb,
                        schema: SCHEMA_VERSION as u64,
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
        other => panic!("unexpected error {other:?}"),
    }
}

fn assert_facade_foreign_shape(result: Result<grax::Database, Error>) {
    match result {
        Ok(_) => panic!("open must be rejected"),
        Err(error) => {
            assert_eq!(error.code(), ErrorCode::MigrationRequired);
            match &error {
                Error::Storage(storage) => assert_foreign_shape(storage),
                other => panic!("unexpected error {other:?}"),
            }
        }
    }
}

/// The bootstrap check of an absolute configured path. The context is only consulted for relative
/// paths, but the call still needs a valid one.
fn bootstrap_check(path: &Path) -> Result<std::path::PathBuf, DatabasePathError> {
    let context = DatabasePathContext::invocation_directory(path.parent().unwrap());
    validate_database_path(path, &context).map(|validated| validated.as_path().to_path_buf())
}

#[test]
fn the_selected_engines_store_passes_bootstrap_validation_is_created_and_reopens() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("server-selected-store").unwrap(),
    );
    let path = authority.path().unwrap();

    // A target that does not exist yet is a valid create target.
    let checked = bootstrap_check(&path).expect("a missing target passes the path check");
    assert_eq!(checked.file_name(), path.file_name());

    let created =
        OwnedTemporaryDatabase::create(&authority, |path| grax::Database::create(path)).unwrap();
    drop(created);

    // The store the selected engine created is of the kind the path check accepts.
    let checked = bootstrap_check(&path).expect("the selected engine's own store passes");
    assert_eq!(checked.file_name(), path.file_name());

    let reopened =
        OwnedTemporaryDatabase::create(&authority, |path| grax::Database::open(path)).unwrap();
    reopened.close().unwrap();
}

#[test]
fn another_engines_database_is_refused_by_bootstrap_and_by_a_facade_open_past_it() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("server-shaped-store").unwrap(),
    );
    let path = authority.path().unwrap();
    plant_redb_file(&path);

    // Twice: a refusal leaves nothing behind that changes the next answer.
    for _ in 0..2 {
        assert_eq!(
            bootstrap_check(&path),
            Err(DatabasePathError::InvalidExistingTarget),
            "the path check accepts only the selected engine's kind of target"
        );
        // Past the path check, the facade names the mismatch with the typed identity error.
        assert_facade_foreign_shape(grax::Database::open(&path));
    }
    let error = match StorageDatabase::open(&path) {
        Ok(_) => panic!("open must be rejected"),
        Err(error) => error,
    };
    assert_foreign_shape(&error);

    // The file still holds exactly what was planted.
    assert_eq!(std::fs::read(&path).unwrap(), REDB_HEADER);

    // The test, never Grax, removes the planted file; a real store can then take its place and the
    // path check and the facade accept it.
    std::fs::remove_file(&path).unwrap();
    let created =
        OwnedTemporaryDatabase::create(&authority, |path| grax::Database::create(path)).unwrap();
    drop(created);
    bootstrap_check(&path).expect("the selected engine's store passes once the path is free");
    let reopened =
        OwnedTemporaryDatabase::create(&authority, |path| grax::Database::open(path)).unwrap();
    reopened.close().unwrap();
}
