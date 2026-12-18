//! The first nine bytes of a redb database file, committed as a reference. Grax refuses a file that
//! starts with them, at open and at create, and leaves it unchanged.

use std::path::Path;

use grax_storage::{Database, EngineIdentity, RecordedEngine, StorageError};
use grax_testkit::reference::{self, Fixture, Refusal, REFERENCE_DIR};
use grax_testkit::TemporaryDatabaseTarget;

const TARGET: &str = env!("CARGO_CRATE_NAME");
const PREFIX_LEN: usize = 9;

fn reserve() -> TemporaryDatabaseTarget {
    TemporaryDatabaseTarget::reserve("reference-header").expect("reserve target")
}

/// Check the row against the committed bytes, which are then put at `path`, and return them.
fn check_at(row: &str, path: &Path) -> Vec<u8> {
    let bytes = reference::reference_bytes("header", row);
    assert_eq!(bytes.len(), PREFIX_LEN);
    reference::check_bytes("header", row, TARGET, &bytes);
    std::fs::write(path, &bytes).expect("write the reference bytes");
    bytes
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
    let bytes = check_at("open", target.path());
    assert_refused(Database::open(target.path()), target.path(), &bytes);
    target.cleanup().expect("cleanup");
}

#[test]
fn create_matches_reference() {
    let mut target = reserve();
    let bytes = check_at("create", target.path());
    assert_refused(Database::create(target.path()), target.path(), &bytes);
    target.cleanup().expect("cleanup");
}

#[test]
fn an_altered_value_fails_the_comparison() {
    let row = reference::row("header", "open");
    let bytes = reference::reference_bytes("header", "open");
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
