//! The first nine bytes of a redb database file, committed as a reference. redb writes them and
//! opens the file again; every other engine refuses a file that starts with them and leaves it
//! unchanged.

use std::path::Path;

use grax_core::DatabaseId;
use grax_storage::{Database, EngineIdentity, RecordedEngine, StorageError};
use grax_testkit::reference::{self, Fixture, Refusal, REFERENCE_DIR};
use grax_testkit::TemporaryDatabaseTarget;

const TARGET: &str = env!("CARGO_CRATE_NAME");
const PREFIX_LEN: usize = 9;

fn on_redb() -> bool {
    reference::selected_engine() == EngineIdentity::Redb
}

fn reserve() -> TemporaryDatabaseTarget {
    TemporaryDatabaseTarget::reserve("reference-header").expect("reserve target")
}

fn prefix_of(path: &Path) -> Vec<u8> {
    let bytes = std::fs::read(path).expect("read the database file");
    bytes[..PREFIX_LEN].to_vec()
}

/// Check the row against a fresh redb file at `path`, or, where the engine writes no such file,
/// against the committed bytes, which are then put at `path`. Returns the bytes and, for a fresh
/// file, its database id.
fn check_at(row: &str, path: &Path) -> (Vec<u8>, Option<DatabaseId>) {
    if on_redb() {
        let id = Database::create(path).expect("create").database_id();
        let prefix = prefix_of(path);
        reference::check_bytes("header", row, TARGET, &prefix);
        (prefix, Some(id))
    } else {
        let bytes = reference::reference_bytes("header", row);
        assert_eq!(bytes.len(), PREFIX_LEN);
        reference::check_bytes("header", row, TARGET, &bytes);
        std::fs::write(path, &bytes).expect("write the reference bytes");
        (bytes, None)
    }
}

/// `result` is a `MigrationRequired` naming redb from the shape alone, and `path` still holds
/// exactly `bytes`.
fn assert_refused(result: Result<Database, StorageError>, path: &Path, bytes: &[u8]) {
    match result.err().expect("the file must be refused") {
        StorageError::MigrationRequired { compatibility, .. } => assert_eq!(
            compatibility.detected.engine,
            RecordedEngine::FromShape(EngineIdentity::Redb)
        ),
        other => panic!("unexpected error {other:?}"),
    }
    assert_eq!(std::fs::read(path).expect("read the file"), bytes);
    std::fs::remove_file(path).expect("remove the file");
}

#[test]
fn open_matches_reference() {
    let mut target = reserve();
    let (bytes, created) = check_at("open", target.path());
    if let Some(created) = created {
        let reopened = Database::open(target.path()).expect("reopen");
        assert_eq!(reopened.database_id(), created);
    } else {
        assert_refused(Database::open(target.path()), target.path(), &bytes);
    }
    target.cleanup().expect("cleanup");
}

#[test]
fn create_matches_reference() {
    let mut target = reserve();
    let (bytes, _) = check_at("create", target.path());
    if on_redb() {
        match Database::create(target.path()).err().expect("refused") {
            StorageError::TargetExists { compatibility } => assert_eq!(
                compatibility.detected.engine,
                RecordedEngine::FromShape(EngineIdentity::Redb)
            ),
            other => panic!("unexpected error {other:?}"),
        }
    } else {
        assert_refused(Database::create(target.path()), target.path(), &bytes);
    }
    target.cleanup().expect("cleanup");
}

#[test]
fn an_altered_value_fails_the_comparison() {
    let row = reference::row("header", "open");
    let mut target = reserve();
    let bytes = if on_redb() {
        drop(Database::create(target.path()).expect("create"));
        prefix_of(target.path())
    } else {
        reference::reference_bytes("header", "open")
    };
    target.cleanup().expect("cleanup");
    let produced = reference::byte_lines(&bytes);
    let mut fixture = Fixture::read(Path::new(REFERENCE_DIR), row).expect("committed reference");
    fixture
        .verify(row, None, &produced)
        .expect("unaltered reference passes");

    let last = fixture.lines[0].pop().expect("a hex digit");
    fixture.lines[0].push(if last == '0' { '1' } else { '0' });
    fixture.reseal();

    match fixture.verify(row, None, &produced) {
        Err(Refusal::Differs { line: 1, .. }) => {}
        other => panic!("an altered value was not reported: {other:?}"),
    }
}

#[test]
fn listing_matches_registry() {
    reference::assert_listing(
        TARGET,
        &[
            "an_altered_value_fails_the_comparison",
            "listing_matches_registry",
        ],
    );
}
