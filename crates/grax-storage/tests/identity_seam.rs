//! The build's identity and a target's shape are readable without opening or writing anything.
#![cfg(unix)]

mod contender;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use contender::{run_open_contender, Outcome};
use grax_storage::{
    Database, DatabaseTargetKind, DetectedIdentity, EngineIdentity, LayoutFinding, RecordedEngine,
    StorageError,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const ENTRY: &str = "contender_child_entrypoint";

/// The first nine bytes of a redb file, written out here independently of the production constant.
const REDB_HEADER: [u8; 9] = [0x72, 0x65, 0x64, 0x62, 0x1A, 0x0A, 0xA9, 0x0D, 0x0A];

/// A directory of this test's own, removed when it goes.
struct Root(PathBuf);

impl Root {
    fn new(tag: &str) -> Self {
        for attempt in 0..128 {
            let name = format!("grax-probe-{tag}-{}-{attempt}", std::process::id());
            let path = std::env::temp_dir().join(name);
            match std::fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => panic!("creating {}: {error}", path.display()),
            }
        }
        panic!("no free directory name for {tag}");
    }

    fn file(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, bytes).unwrap();
        path
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Every path under `root`: a file with its bytes, a directory with none.
fn tree(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let bytes = if path.is_dir() {
                pending.push(path.clone());
                None
            } else {
                Some(std::fs::read(&path).unwrap())
            };
            entries.insert(path, bytes);
        }
    }
    entries
}

fn observed(kind: Option<DatabaseTargetKind>, engine: RecordedEngine) -> DetectedIdentity {
    DetectedIdentity {
        target_kind: kind,
        engine,
        schema: None,
        layout: LayoutFinding::NotInspected,
    }
}

#[test]
fn a_probe_reports_each_shape_and_changes_nothing() {
    use DatabaseTargetKind::{Directory, File};

    let root = Root::new("shapes");
    let redb = root.file("redb-header", &REDB_HEADER);
    let prefix = root.file("eight-header-bytes", &REDB_HEADER[..8]);
    let unrelated = root.file("unrelated", b"not a database of any kind");
    let empty = root.0.join("empty-directory");
    std::fs::create_dir(&empty).unwrap();
    let store = root.0.join("store");
    drop(Database::create(&store).unwrap());
    let missing = root.0.join("missing");

    let shaped = RecordedEngine::FromShape;
    let cases = [
        (&redb, observed(Some(File), shaped(EngineIdentity::Redb))),
        (
            &store,
            observed(Some(Directory), shaped(EngineIdentity::RocksDb)),
        ),
        (&missing, observed(None, RecordedEngine::NotRead)),
        (&empty, observed(Some(Directory), RecordedEngine::NotRead)),
        (&unrelated, observed(Some(File), RecordedEngine::NotRead)),
        (&prefix, observed(Some(File), RecordedEngine::NotRead)),
    ];

    let before = tree(&root.0);
    assert!(before.contains_key(&store.join("CURRENT")));
    for (path, expected) in cases {
        let detected = EngineIdentity::probe_target(path).unwrap();
        assert_eq!(detected, expected, "{}", path.display());
        assert!(tree(&root.0) == before, "{} changed a file", path.display());
    }

    let unresolved = root.0.join("missing-parent").join("child");
    match EngineIdentity::probe_target(&unresolved) {
        Err(StorageError::Io(_)) => {}
        other => panic!("expected an I/O error, got {other:?}"),
    }
    assert!(tree(&root.0) == before, "a failed probe changed a file");
}

/// The child entry point; the parent starts it with the store's path in the environment.
#[test]
fn contender_child_entrypoint() {
    contender::child_body();
}

/// The store's `LOCK` is empty, and closing a descriptor on it would release the lock the process
/// holds on the store.
#[test]
fn probing_a_live_stores_lock_file_keeps_the_lock() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("identity-probe-lock").unwrap(),
    );
    let lock = authority.path().unwrap().join("LOCK");
    let owned = OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    assert_eq!(run_open_contender(&authority, ENTRY), Outcome::Busy);

    assert_eq!(
        EngineIdentity::probe_target(&lock).unwrap(),
        observed(Some(DatabaseTargetKind::File), RecordedEngine::NotRead)
    );
    assert_eq!(
        run_open_contender(&authority, ENTRY),
        Outcome::Busy,
        "the store was not held after the probe"
    );

    drop(owned);
    authority.checked_cleanup().unwrap();
}

#[test]
fn a_probe_and_a_refused_open_name_the_same_identities() {
    assert_eq!(EngineIdentity::of_this_build(), EngineIdentity::RocksDb);

    let root = Root::new("refusal");
    let redb = root.file("redb-header", &REDB_HEADER);
    let probed = EngineIdentity::probe_target(&redb).unwrap();
    match Database::open(&redb) {
        Err(StorageError::MigrationRequired { compatibility, .. }) => {
            assert_eq!(
                compatibility.intended.engine,
                EngineIdentity::of_this_build()
            );
            assert_eq!(compatibility.detected, probed);
        }
        other => panic!("expected a refusal by shape, got {:?}", other.err()),
    }
}
