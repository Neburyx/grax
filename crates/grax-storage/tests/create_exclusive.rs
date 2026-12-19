//! Creating a database never replaces or adopts an existing target. Whatever the target is, the
//! refusal is typed and carries the target's kind, and the target is exactly as it was.
#![cfg(unix)]
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::{ErrorKind, Write};
use std::os::unix::fs::{symlink, DirBuilderExt, MetadataExt};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use grax_core::ErrorCode;
use grax_storage::tables::SCHEMA_VERSION;
use grax_storage::{
    CompatibilityMismatch, Database, DatabaseTargetKind, DetectedIdentity, EngineIdentity,
    FaultPlan, IntendedIdentity, LayoutFinding, RecordedEngine, StorageError,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

const REDB_HEADER: [u8; 9] = [0x72, 0x65, 0x64, 0x62, 0x1A, 0x0A, 0xA9, 0x0D, 0x0A];
static NEXT_SOCKET_DIR: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, Debug)]
enum Case {
    CompleteStore,
    EmptyDirectory,
    EngineShapedDirectory,
    ForeignDirectory,
    RegularFile,
    OtherEngineFile,
    Fifo,
    Socket,
    LinkToStore,
    LinkToFile,
    LinkToOtherEngineFile,
    DanglingLink,
    LinkLoop,
}

const CASES: [Case; 13] = [
    Case::CompleteStore,
    Case::EmptyDirectory,
    Case::EngineShapedDirectory,
    Case::ForeignDirectory,
    Case::RegularFile,
    Case::OtherEngineFile,
    Case::Fifo,
    Case::Socket,
    Case::LinkToStore,
    Case::LinkToFile,
    Case::LinkToOtherEngineFile,
    Case::DanglingLink,
    Case::LinkLoop,
];

/// The target kind, the engine its shape names, and whether the shape belongs to another engine.
fn expectation(case: Case) -> (DatabaseTargetKind, RecordedEngine, bool) {
    use DatabaseTargetKind::{Directory, File, Other};
    let rocks = RecordedEngine::FromShape(EngineIdentity::RocksDb);
    let redb = RecordedEngine::FromShape(EngineIdentity::Redb);
    match case {
        Case::CompleteStore | Case::EngineShapedDirectory | Case::LinkToStore => {
            (Directory, rocks, false)
        }
        Case::EmptyDirectory | Case::ForeignDirectory => {
            (Directory, RecordedEngine::NotRead, false)
        }
        Case::RegularFile | Case::LinkToFile => (File, RecordedEngine::NotRead, false),
        Case::OtherEngineFile | Case::LinkToOtherEngineFile => (File, redb, true),
        Case::Fifo | Case::Socket | Case::DanglingLink | Case::LinkLoop => {
            (Other, RecordedEngine::NotRead, false)
        }
    }
}

fn assert_refusal(error: &StorageError, case: Case) {
    let (kind, engine, other_engine) = expectation(case);
    let expected = CompatibilityMismatch {
        intended: IntendedIdentity {
            engine: EngineIdentity::RocksDb,
            schema: u64::from(SCHEMA_VERSION),
        },
        detected: DetectedIdentity {
            target_kind: Some(kind),
            engine,
            schema: None,
            layout: LayoutFinding::NotInspected,
        },
    };
    match (error, other_engine) {
        (StorageError::TargetExists { compatibility }, false) => {
            assert_eq!(error.code(), ErrorCode::InvalidArgument, "{case:?}");
            assert_eq!(**compatibility, expected, "{case:?}");
        }
        (
            StorageError::MigrationRequired {
                found,
                expected: schema,
                compatibility,
            },
            true,
        ) => {
            assert_eq!(error.code(), ErrorCode::MigrationRequired, "{case:?}");
            assert_eq!(
                (*found, *schema),
                (0, u64::from(SCHEMA_VERSION)),
                "{case:?}"
            );
            assert_eq!(**compatibility, expected, "{case:?}");
        }
        _ => panic!("{case:?}: unexpected refusal {error:?}"),
    }
}

fn refusal<T>(result: Result<T, StorageError>, case: Case) -> StorageError {
    match result {
        Ok(_) => panic!("{case:?}: create succeeded"),
        Err(error) => error,
    }
}

/// What a path is, without following links: its type, identity, mode, length, any file bytes, any
/// link target, and everything under a directory. Every error fails the test, a missing path
/// included.
#[derive(Debug, PartialEq)]
struct Entry {
    kind: String,
    device: u64,
    inode: u64,
    mode: u32,
    length: u64,
    bytes: Option<Vec<u8>>,
    link: Option<PathBuf>,
}

fn fingerprint(path: &Path, out: &mut BTreeMap<PathBuf, Entry>) {
    let metadata = std::fs::symlink_metadata(path).unwrap();
    let kind = metadata.file_type();
    out.insert(
        path.to_path_buf(),
        Entry {
            kind: format!("{kind:?}"),
            device: metadata.dev(),
            inode: metadata.ino(),
            mode: metadata.mode(),
            length: metadata.len(),
            bytes: kind.is_file().then(|| std::fs::read(path).unwrap()),
            link: kind.is_symlink().then(|| std::fs::read_link(path).unwrap()),
        },
    );
    if kind.is_dir() {
        for child in std::fs::read_dir(path).unwrap() {
            fingerprint(&child.unwrap().path(), out);
        }
    }
}

/// A path that must stay absent.
fn assert_absent(path: &Path) {
    let error = std::fs::symlink_metadata(path).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound, "{}", path.display());
}

fn snapshot(paths: &[&Path]) -> BTreeMap<PathBuf, Entry> {
    let mut out = BTreeMap::new();
    for path in paths {
        fingerprint(path, &mut out);
    }
    out
}

fn remove_without_following(path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Owns a case's sandbox and every object built in it. A path is recorded before it is created, so
/// a fixture that fails half way is still removed. Only paths inside the private sandbox, and
/// directories this fixture itself created exclusively, are ever removed.
struct Fixture {
    authority: TemporaryCleanupAuthority,
    path: PathBuf,
    created: Vec<PathBuf>,
    owned_directories: Vec<PathBuf>,
    target_removed: bool,
    cleaned: bool,
    listener: Option<UnixListener>,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let path = authority.path().unwrap();
        Self {
            authority,
            path,
            created: Vec::new(),
            owned_directories: Vec::new(),
            target_removed: false,
            cleaned: false,
            listener: None,
        }
    }

    fn sibling(&mut self, name: &str) -> PathBuf {
        let path = self.path.with_file_name(name);
        self.created.push(path.clone());
        path
    }

    /// A socket node at the target path. The bind spelling must be short, so it is bound in a
    /// directory created exclusively under `/tmp`, which fails if anything is already there, and
    /// then renamed into the sandbox.
    fn bind_socket_at_target(&mut self) {
        let directory = PathBuf::from(format!(
            "/tmp/grax-create-{}-{}",
            std::process::id(),
            NEXT_SOCKET_DIR.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .unwrap();
        self.owned_directories.push(directory.clone());
        let bound = directory.join("s");
        self.listener = Some(UnixListener::bind(&bound).unwrap());
        std::fs::rename(&bound, &self.path).unwrap();
    }

    /// Retryable, and a no-op once it has succeeded: a record is consumed as soon as its object is
    /// removed, so nothing removed is ever removed again (a name under `/tmp` may be reused).
    fn finish(&mut self) -> Result<(), String> {
        if self.cleaned {
            return Ok(());
        }
        self.listener = None;
        while let Some(path) = self.created.last() {
            remove_without_following(path)
                .map_err(|error| format!("{}: {error}", path.display()))?;
            self.created.pop();
        }
        if !self.target_removed {
            remove_without_following(&self.path).map_err(|error| error.to_string())?;
            self.target_removed = true;
        }
        while let Some(directory) = self.owned_directories.last() {
            remove_without_following(directory).map_err(|error| error.to_string())?;
            self.owned_directories.pop();
        }
        self.authority
            .checked_cleanup()
            .map_err(|error| error.to_string())?;
        self.cleaned = true;
        Ok(())
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Err(error) = self.finish() {
            // A leaked clone keeps the testkit fallback from destroying the sandbox around what is
            // left. It is retained first, and the diagnostic cannot panic.
            std::mem::forget(self.authority.clone());
            let _ = writeln!(
                std::io::stderr(),
                "fixture left behind at {}: {error}",
                self.path.display()
            );
        }
    }
}

fn mkfifo(path: &Path) {
    assert!(Command::new("mkfifo").arg(path).status().unwrap().success());
}

/// Build the case's target at `fixture.path`; return the other objects it depends on and the
/// ones that must stay absent.
fn build(fixture: &mut Fixture, case: Case) -> (Vec<PathBuf>, Vec<PathBuf>) {
    let path = fixture.path.clone();
    let create_store = |at: &Path| drop(Database::create(at).unwrap());
    match case {
        Case::CompleteStore => create_store(&path),
        Case::EmptyDirectory => std::fs::create_dir(&path).unwrap(),
        Case::EngineShapedDirectory => {
            std::fs::create_dir(&path).unwrap();
            std::fs::write(path.join("CURRENT"), b"MANIFEST-000001\n").unwrap();
        }
        Case::ForeignDirectory => {
            std::fs::create_dir(&path).unwrap();
            std::fs::write(path.join("keep"), b"foreign bytes").unwrap();
        }
        Case::RegularFile => std::fs::write(&path, b"not a store").unwrap(),
        Case::OtherEngineFile => std::fs::write(&path, REDB_HEADER).unwrap(),
        Case::Fifo => mkfifo(&path),
        Case::Socket => fixture.bind_socket_at_target(),
        Case::LinkToStore => {
            let store = fixture.sibling("referent");
            create_store(&store);
            symlink(&store, &path).unwrap();
            return (vec![store], vec![]);
        }
        Case::LinkToFile | Case::LinkToOtherEngineFile => {
            let file = fixture.sibling("referent");
            let bytes: &[u8] = if matches!(case, Case::LinkToFile) {
                b"not a store"
            } else {
                &REDB_HEADER
            };
            std::fs::write(&file, bytes).unwrap();
            symlink(&file, &path).unwrap();
            return (vec![file], vec![]);
        }
        Case::DanglingLink => {
            let missing = fixture.sibling("missing");
            symlink(&missing, &path).unwrap();
            return (vec![], vec![missing]);
        }
        Case::LinkLoop => {
            let partner = fixture.sibling("partner");
            symlink(&partner, &path).unwrap();
            symlink(&path, &partner).unwrap();
            return (vec![partner], vec![]);
        }
    }
    (Vec::new(), Vec::new())
}

#[test]
fn create_at_every_existing_target_kind_is_refused_typed_and_leaves_it_unchanged() {
    assert_eq!(CASES.len(), 13);
    for case in CASES {
        let mut fixture = Fixture::new("create-exclusive");
        let (others, absent) = build(&mut fixture, case);
        let mut watched = vec![fixture.path.as_path()];
        watched.extend(others.iter().map(PathBuf::as_path));
        let before = snapshot(&watched);
        let unchanged = || {
            assert_eq!(snapshot(&watched), before, "{case:?}");
            absent.iter().for_each(|path| assert_absent(path));
        };

        // A target that cannot be resolved is also refused by the fault-plan constructor.
        let through_plan = matches!(case, Case::DanglingLink | Case::LinkLoop);
        for _ in 0..2 {
            assert_refusal(&refusal(Database::create(&fixture.path), case), case);
            unchanged();
            if through_plan {
                let result =
                    Database::create_with_fault_plan_for_test(&fixture.path, FaultPlan::new());
                assert_refusal(&refusal(result, case), case);
                unchanged();
            }
        }

        if matches!(case, Case::CompleteStore | Case::LinkToStore) {
            drop(Database::open(&fixture.path).unwrap());
        }
        fixture.finish().unwrap();
    }
}
