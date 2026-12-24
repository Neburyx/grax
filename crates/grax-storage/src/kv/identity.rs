//! Backend-neutral database identity vocabulary: which engine a database belongs to, what a build
//! expects of a database, what was found on disk, and the value an open or create rejection carries.
//!
//! These types hold names and numbers only, and so does the shape probe, which reads at most nine
//! bytes or one directory entry and carries no on-disk string. A rejection can be inspected
//! structurally and never needs the engine's own error text.

use std::{fmt, io::Read, path::Path};

use super::lifecycle::{
    DatabaseLifecycle, DatabaseTarget, DatabaseTargetKind, SelectedDatabaseLifecycle,
};
use crate::{tables, StorageError};

const REDB_NAME: &str = "redb";
const ROCKSDB_NAME: &str = "rocksdb";

/// The first nine bytes of a redb database file. A copy: the engine's own constant is private, so
/// a test compares it with a real file's header.
const FILE_MAGIC: [u8; 9] = [0x72, 0x65, 0x64, 0x62, 0x1A, 0x0A, 0xA9, 0x0D, 0x0A];

/// The file a RocksDB database directory always holds, written last when the engine creates it.
const DIRECTORY_MARKER: &str = "CURRENT";

/// A storage engine a Grax database can belong to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EngineIdentity {
    Redb,
    RocksDb,
}

impl EngineIdentity {
    /// The engine this build creates and opens databases with.
    pub fn of_this_build() -> Self {
        SelectedDatabaseLifecycle::ENGINE
    }

    /// What the shape of `path` says, without opening a database: its kind and, when it looks like
    /// a known engine's, [`RecordedEngine::FromShape`]; otherwise [`RecordedEngine::NotRead`]. No
    /// metadata is read, so there is no schema and no layout is inspected. Nothing is written or
    /// locked, and a missing path has no kind. A path that cannot be resolved is an error.
    pub fn probe_target(path: impl AsRef<Path>) -> Result<DetectedIdentity, StorageError> {
        let target = SelectedDatabaseLifecycle::resolve_target(path.as_ref())?;
        Ok(DetectedIdentity {
            target_kind: target.kind(),
            engine: shaped_engine(&target)
                .map_or(RecordedEngine::NotRead, RecordedEngine::FromShape),
            schema: None,
            layout: LayoutFinding::NotInspected,
        })
    }

    /// The spelling persisted in a database's metadata: the engine's name as plain UTF-8, with no
    /// terminator, length prefix or version.
    pub const fn persisted_name(self) -> &'static str {
        match self {
            Self::Redb => REDB_NAME,
            Self::RocksDb => ROCKSDB_NAME,
        }
    }

    /// Classify a stored value by exact byte equality with a persisted name: no trimming, no case
    /// folding and no prefix match.
    pub fn from_persisted(bytes: &[u8]) -> Option<Self> {
        if bytes == REDB_NAME.as_bytes() {
            Some(Self::Redb)
        } else if bytes == ROCKSDB_NAME.as_bytes() {
            Some(Self::RocksDb)
        } else {
            None
        }
    }
}

/// What a database's metadata says about the engine that created it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecordedEngine {
    /// The stored metadata value is exactly a known engine's persisted name.
    Recorded(EngineIdentity),
    /// The metadata was read and has no engine value.
    NotRecorded,
    /// The rejection was decided before the metadata was read, or without reading it, so the
    /// recorded engine is not known.
    NotRead,
    /// No metadata was read: the shape of the target (a file with one engine's header, or a
    /// directory with the other's marker file) names this engine.
    FromShape(EngineIdentity),
    /// A value is stored but is not a known persisted name (an unknown name, a different case,
    /// extra bytes, or bytes that are not UTF-8).
    Unrecognised,
}

impl RecordedEngine {
    /// Classify a stored engine value: `Recorded` or `Unrecognised`. Absence is `NotRecorded` and
    /// is decided by the caller, which is the only one that can see that no value exists.
    pub fn from_present(bytes: &[u8]) -> Self {
        match EngineIdentity::from_persisted(bytes) {
            Some(engine) => Self::Recorded(engine),
            None => Self::Unrecognised,
        }
    }
}

/// What a build expects of a database it opens.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IntendedIdentity {
    pub engine: EngineIdentity,
    pub schema: u64,
}

/// How much of a rejected target's physical layout was examined.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum LayoutFinding {
    /// The layout was not examined: the rejection came from the metadata or from the target's
    /// shape.
    NotInspected,
    /// Required parts of the layout are absent.
    Missing {
        /// How many required parts are absent.
        count: u32,
        /// The first absent part, in layout order.
        first: &'static str,
    },
    /// The target holds parts the layout does not define.
    Extra {
        /// How many such parts there are. Their names are never carried.
        count: u32,
    },
    /// A required part exists with the wrong shape.
    Mistyped {
        /// The layout's name for that part.
        family: &'static str,
    },
    /// The layout could not be listed or read. The RocksDB adapter no longer produces this; it
    /// classifies the underlying engine failure instead (an I/O error, or corruption or no-space
    /// where reserved-family inspection reports them), and the variant remains for other adapters.
    Unreadable,
    /// A part the layout reserves, and requires to stay empty, holds data.
    ReservedNotEmpty {
        /// The layout's name for that part.
        family: &'static str,
    },
}

/// What was observed about a rejected target.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DetectedIdentity {
    /// The kind of the existing target, or `None` when no target exists or none was observed (a schema-only mismatch).
    pub target_kind: Option<DatabaseTargetKind>,
    /// The engine the rejection learned about the target: from its metadata, or from its shape.
    pub engine: RecordedEngine,
    /// The schema version found, or `None` when the rejection read no schema. A layout rejection
    /// carries no schema.
    pub schema: Option<u64>,
    pub layout: LayoutFinding,
}

/// Both sides of a rejected open or create: what the build intended and what it found.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CompatibilityMismatch {
    pub intended: IntendedIdentity,
    pub detected: DetectedIdentity,
}

impl fmt::Display for CompatibilityMismatch {
    /// The schema clause, then, when the target is known to belong to another engine, which engine
    /// it is, and otherwise, when no schema was found, that damage reads the same way. Every other
    /// detail is in the structured fields.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let expected = self.intended.schema;
        match self.detected.schema {
            Some(found) => write!(f, "on-disk schema {found}, expected {expected}")?,
            None => write!(f, "no on-disk schema found, expected {expected}")?,
        }
        match self.detected.engine {
            RecordedEngine::Recorded(other) | RecordedEngine::FromShape(other)
                if other != self.intended.engine =>
            {
                write!(
                    f,
                    " ({} database; this build opens {})",
                    other.persisted_name(),
                    self.intended.engine.persisted_name()
                )
            }
            _ if self.detected.schema.is_none() => {
                f.write_str("; a damaged or incomplete copy of a store reads the same way")
            }
            _ => Ok(()),
        }
    }
}

/// Name the engine a target looks like, from its shape alone: a regular file starting with the
/// redb header, or a directory holding a regular file named `CURRENT`. Anything else, and any
/// failure to read, is unrecognised: the engine then reports its own outcome. A missing target and
/// one that is neither a file nor a directory are never opened.
pub(crate) fn shaped_engine(target: &DatabaseTarget) -> Option<EngineIdentity> {
    match target {
        DatabaseTarget::ExistingFile { path, .. } => {
            // A file too short to hold the header is never opened. A store's `LOCK` is empty, and
            // closing a descriptor on it would release the lock this process may hold on it.
            if std::fs::metadata(path).ok()?.len() < FILE_MAGIC.len() as u64 {
                return None;
            }
            let mut header = [0u8; FILE_MAGIC.len()];
            std::fs::File::open(path)
                .and_then(|mut file| file.read_exact(&mut header))
                .ok()?;
            (header == FILE_MAGIC).then_some(EngineIdentity::Redb)
        }
        DatabaseTarget::ExistingDirectory { path, .. } => {
            std::fs::metadata(path.join(DIRECTORY_MARKER))
                .is_ok_and(|marker| marker.is_file())
                .then_some(EngineIdentity::RocksDb)
        }
        DatabaseTarget::Missing { .. } | DatabaseTarget::ExistingOther { .. } => None,
    }
}

/// The value a rejection from the target's shape alone carries: `intended` against what the shape
/// named, with no schema, no metadata and no layout examined. Both shape rejections build it here
/// so they cannot drift apart.
fn shape_mismatch(
    target: &DatabaseTarget,
    intended: EngineIdentity,
    engine: RecordedEngine,
) -> CompatibilityMismatch {
    shape_mismatch_of(target.kind(), intended, engine)
}

fn shape_mismatch_of(
    kind: Option<DatabaseTargetKind>,
    intended: EngineIdentity,
    engine: RecordedEngine,
) -> CompatibilityMismatch {
    CompatibilityMismatch {
        intended: IntendedIdentity {
            engine: intended,
            schema: u64::from(tables::SCHEMA_VERSION),
        },
        detected: DetectedIdentity {
            target_kind: kind,
            engine,
            schema: None,
            layout: LayoutFinding::NotInspected,
        },
    }
}

/// The refusal for a create whose target exists but could not be resolved. `kind` is `Some(Other)`
/// only when an existing symlink was observed, and `None` when no target was observed or its kind
/// could not be established. The engine is not read and no layout is inspected.
pub(crate) fn refuse_unresolved_target(
    intended: EngineIdentity,
    kind: Option<DatabaseTargetKind>,
) -> StorageError {
    StorageError::target_exists(shape_mismatch_of(kind, intended, RecordedEngine::NotRead))
}

/// Refuse a target whose shape belongs to an engine other than `intended`, before that engine
/// touches it. The rejection reads no schema and no metadata.
pub(crate) fn reject_foreign_shape(
    target: &DatabaseTarget,
    intended: EngineIdentity,
) -> Result<(), StorageError> {
    match shaped_engine(target) {
        Some(found) if found != intended => Err(StorageError::migration_required(shape_mismatch(
            target,
            intended,
            RecordedEngine::FromShape(found),
        ))),
        _ => Ok(()),
    }
}

/// The refusal for a create that met an existing target; `target` must exist. It is never opened:
/// opening would take the engine's lock and may run its recovery on a store the caller only asked
/// to create. A target shaped like another engine's database is `MigrationRequired`, with the same
/// value an open of it reports; every other existing target is `TargetExists`, carrying the
/// target's kind and, when its shape names `intended`, that engine. No schema is read.
pub(crate) fn refuse_existing_target(
    target: &DatabaseTarget,
    intended: EngineIdentity,
) -> StorageError {
    let shaped = shaped_engine(target);
    match shaped {
        Some(found) if found != intended => StorageError::migration_required(shape_mismatch(
            target,
            intended,
            RecordedEngine::FromShape(found),
        )),
        _ => StorageError::target_exists(shape_mismatch(
            target,
            intended,
            shaped.map_or(RecordedEngine::NotRead, RecordedEngine::FromShape),
        )),
    }
}

/// Shared checks for tests that reject an open: the rejection is typed, leaves the target's
/// logical state alone, and releases the admission lock so the same path can be tried again.
#[cfg(test)]
pub(crate) mod rejection_support {
    use std::{
        collections::BTreeMap,
        fmt::Debug,
        path::{Path, PathBuf},
        sync::atomic::{AtomicU64, Ordering},
    };

    use grax_core::{DatabaseId, ErrorCode};

    use super::{
        CompatibilityMismatch, DatabaseTargetKind, DetectedIdentity, EngineIdentity,
        IntendedIdentity, LayoutFinding, RecordedEngine,
    };
    use crate::{tables, Database, StorageError};

    /// The nine header bytes of a redb file, written out independently of the production constant
    /// so a change to either side is caught.
    pub(crate) const REDB_HEADER: [u8; 9] = [0x72, 0x65, 0x64, 0x62, 0x1A, 0x0A, 0xA9, 0x0D, 0x0A];

    static NEXT_ROOT: AtomicU64 = AtomicU64::new(0);

    /// A unique, canonical scratch directory removed with everything under it on drop, so a
    /// failing test leaves nothing behind. The path is canonical because the system temporary
    /// directory is a symlink on some platforms.
    pub(crate) struct ScratchRoot(PathBuf);

    impl ScratchRoot {
        pub(crate) fn new() -> Self {
            let path = std::env::temp_dir().canonicalize().unwrap().join(format!(
                "grax-shape-{}-{}",
                std::process::id(),
                NEXT_ROOT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }

        /// A child path that does not exist yet.
        pub(crate) fn child(&self, name: &str) -> PathBuf {
            self.0.join(name)
        }
    }

    impl Drop for ScratchRoot {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Create a directory holding only a file named `CURRENT`, which is all the shape probe needs
    /// to name it a RocksDB directory.
    pub(crate) fn marker_directory(path: &Path) {
        std::fs::create_dir(path).unwrap();
        std::fs::write(path.join("CURRENT"), b"MANIFEST-000001\n").unwrap();
    }

    /// Every entry under `path`, or the one file itself: `None` for a directory, the full bytes for
    /// a file. Two equal results mean the target is byte-for-byte the same.
    pub(crate) fn tree_bytes(path: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
        fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let entry = entry.unwrap();
                let relative = entry.path().strip_prefix(root).unwrap().to_path_buf();
                if entry.file_type().unwrap().is_dir() {
                    out.insert(relative, None);
                    walk(root, &entry.path(), out);
                } else {
                    out.insert(relative, Some(std::fs::read(entry.path()).unwrap()));
                }
            }
        }
        let mut out = BTreeMap::new();
        if path.is_dir() {
            walk(path, path, &mut out);
        } else {
            out.insert(PathBuf::new(), Some(std::fs::read(path).unwrap()));
        }
        out
    }

    fn open_rejection(path: &Path) -> StorageError {
        match Database::open(path) {
            Ok(_) => panic!("open must be rejected"),
            Err(error) => error,
        }
    }

    fn create_rejection(path: &Path) -> StorageError {
        match Database::create(path) {
            Ok(_) => panic!("create must be rejected"),
            Err(error) => error,
        }
    }

    /// The body shared by the open and create wrappers: `attempt` is run twice and must return a
    /// rejection that is not a busy path, that `assert_rejection` accepts, and that leaves
    /// `fingerprint` unchanged.
    fn assert_rejected_twice<S: PartialEq + Debug>(
        path: &Path,
        operation: &str,
        attempt: impl Fn(&Path) -> StorageError,
        fingerprint: impl Fn(&Path) -> S,
        assert_rejection: impl Fn(&StorageError),
    ) {
        let before = fingerprint(path);

        let first = attempt(path);
        assert!(
            !matches!(first, StorageError::DatabaseBusy { .. }),
            "a rejected {operation} reported a busy path: {first:?}"
        );
        assert_rejection(&first);
        assert!(
            fingerprint(path) == before,
            "a rejected {operation} changed the target"
        );

        let second = attempt(path);
        assert!(
            !matches!(second, StorageError::DatabaseBusy { .. }),
            "the path was still locked after a rejected {operation}: {second:?}"
        );
        assert_rejection(&second);
        assert_eq!(second.code(), first.code());
        assert!(
            fingerprint(path) == before,
            "a rejected {operation} changed the target"
        );
    }

    /// Assert that opening `path` is rejected, twice, with the same typed error, and that neither
    /// attempt changes the target.
    ///
    /// `fingerprint` captures the closed target's state: its logical content when an engine may
    /// have opened it (an engine may rewrite housekeeping data on every open), and its exact bytes
    /// when the rejection comes before any engine opens. `assert_rejection` checks the error class the
    /// caller expects; a lock-conflict error is refused here whatever it says, because a second
    /// attempt that finds the path busy means the first rejection leaked its admission lock.
    pub(crate) fn assert_rejected_open_is_inert<S: PartialEq + Debug>(
        path: &Path,
        fingerprint: impl Fn(&Path) -> S,
        assert_rejection: impl Fn(&StorageError),
    ) {
        assert_rejected_twice(path, "open", open_rejection, fingerprint, assert_rejection);
    }

    /// The same checks for a create: it is rejected twice with the same typed error, a path that
    /// still exists is never reported busy, and neither attempt changes the target. A create
    /// refusal comes before any engine opens the target, so the fingerprint is normally its exact
    /// bytes.
    pub(crate) fn assert_rejected_create_is_inert<S: PartialEq + Debug>(
        path: &Path,
        fingerprint: impl Fn(&Path) -> S,
        assert_rejection: impl Fn(&StorageError),
    ) {
        assert_rejected_twice(
            path,
            "create",
            create_rejection,
            fingerprint,
            assert_rejection,
        );
    }

    fn shape_only_value(
        intended: EngineIdentity,
        kind: DatabaseTargetKind,
        engine: RecordedEngine,
    ) -> CompatibilityMismatch {
        CompatibilityMismatch {
            intended: IntendedIdentity {
                engine: intended,
                schema: u64::from(tables::SCHEMA_VERSION),
            },
            detected: DetectedIdentity {
                target_kind: Some(kind),
                engine,
                schema: None,
                layout: LayoutFinding::NotInspected,
            },
        }
    }

    /// Assert a create refusal for an existing target that is not another engine's database: the
    /// build's `intended` identity, the target's `kind` and what its shape named, with no schema
    /// and nothing inspected.
    pub(crate) fn assert_target_exists(
        error: &StorageError,
        intended: EngineIdentity,
        kind: DatabaseTargetKind,
        engine: RecordedEngine,
    ) {
        assert_eq!(error.code(), ErrorCode::InvalidArgument, "{error:?}");
        match error {
            StorageError::TargetExists { compatibility } => {
                assert_eq!(**compatibility, shape_only_value(intended, kind, engine));
            }
            other => panic!("unexpected error {other:?}"),
        }
    }

    /// [`assert_target_exists`] for a refusal whose target kind may be unknown.
    #[cfg(unix)]
    pub(crate) fn assert_target_exists_observed(
        error: &StorageError,
        intended: EngineIdentity,
        kind: Option<DatabaseTargetKind>,
        engine: RecordedEngine,
    ) {
        assert_eq!(error.code(), ErrorCode::InvalidArgument, "{error:?}");
        let expected = CompatibilityMismatch {
            intended: IntendedIdentity {
                engine: intended,
                schema: u64::from(tables::SCHEMA_VERSION),
            },
            detected: DetectedIdentity {
                target_kind: kind,
                engine,
                schema: None,
                layout: LayoutFinding::NotInspected,
            },
        };
        match error {
            StorageError::TargetExists { compatibility } => assert_eq!(**compatibility, expected),
            other => panic!("unexpected error {other:?}"),
        }
    }

    /// Assert a rejection of a target shaped like the engine `found`: migration required, no
    /// schema read, `intended` against the shape alone.
    pub(crate) fn assert_shape_migration_required(
        error: &StorageError,
        intended: EngineIdentity,
        kind: DatabaseTargetKind,
        found: EngineIdentity,
    ) {
        assert_eq!(error.code(), ErrorCode::MigrationRequired, "{error:?}");
        match error {
            StorageError::MigrationRequired {
                found: reported,
                expected,
                compatibility,
            } => {
                assert_eq!(
                    (*reported, *expected),
                    (0, u64::from(tables::SCHEMA_VERSION))
                );
                assert_eq!(
                    **compatibility,
                    shape_only_value(intended, kind, RecordedEngine::FromShape(found))
                );
            }
            other => panic!("unexpected error {other:?}"),
        }
    }

    /// Assert that `path` now opens and carries the database id `expected`, then close it.
    pub(crate) fn assert_reopens_with_id(path: &Path, expected: DatabaseId) {
        let database = Database::open(path).expect("the restored store must open");
        assert_eq!(database.database_id(), expected);
    }
}

#[cfg(test)]
mod tests {
    use super::rejection_support::{
        assert_rejected_open_is_inert, marker_directory, ScratchRoot, REDB_HEADER,
    };
    use super::*;
    use crate::kv::lifecycle::{DatabaseLifecycle, SelectedDatabaseLifecycle};
    use crate::StorageError;
    use grax_core::ErrorCode;

    const NEAR_MISSES: [&[u8]; 8] = [
        b"Redb",
        b"RedB",
        b"rocksdb ",
        b"redbx",
        b"RocksDB",
        b"",
        b"redb\0",
        &[0xff],
    ];

    #[test]
    fn engine_persisted_names_are_exact() {
        assert_eq!(EngineIdentity::Redb.persisted_name(), "redb");
        assert_eq!(EngineIdentity::RocksDb.persisted_name(), "rocksdb");
        for engine in [EngineIdentity::Redb, EngineIdentity::RocksDb] {
            assert_eq!(
                EngineIdentity::from_persisted(engine.persisted_name().as_bytes()),
                Some(engine)
            );
        }
        for bytes in NEAR_MISSES {
            assert_eq!(EngineIdentity::from_persisted(bytes), None, "{bytes:?}");
        }
        assert_eq!(EngineIdentity::from_persisted(b"redbrocksdb"), None);
        assert_eq!(EngineIdentity::from_persisted(b"rocks"), None);
    }

    #[test]
    fn recorded_engine_classifies_present_bytes() {
        assert_eq!(
            RecordedEngine::from_present(b"redb"),
            RecordedEngine::Recorded(EngineIdentity::Redb)
        );
        assert_eq!(
            RecordedEngine::from_present(b"rocksdb"),
            RecordedEngine::Recorded(EngineIdentity::RocksDb)
        );
        for bytes in NEAR_MISSES {
            assert_eq!(
                RecordedEngine::from_present(bytes),
                RecordedEngine::Unrecognised,
                "{bytes:?}"
            );
        }
    }

    fn mismatch(schema: Option<u64>) -> CompatibilityMismatch {
        CompatibilityMismatch {
            intended: IntendedIdentity {
                engine: EngineIdentity::Redb,
                schema: 3,
            },
            detected: DetectedIdentity {
                target_kind: Some(DatabaseTargetKind::File),
                engine: RecordedEngine::Recorded(EngineIdentity::RocksDb),
                schema,
                layout: LayoutFinding::NotInspected,
            },
        }
    }

    #[test]
    fn migration_required_found_is_the_detected_schema_or_zero() {
        let error = StorageError::migration_required(mismatch(Some(2)));
        assert_eq!(error.code(), ErrorCode::MigrationRequired);
        match error {
            StorageError::MigrationRequired {
                found,
                expected,
                compatibility,
            } => {
                assert_eq!(found, 2);
                assert_eq!(expected, 3);
                assert_eq!(*compatibility, mismatch(Some(2)));
            }
            other => panic!("unexpected error {other:?}"),
        }

        let error = StorageError::migration_required(mismatch(None));
        assert_eq!(error.code(), ErrorCode::MigrationRequired);
        match error {
            StorageError::MigrationRequired {
                found,
                expected,
                compatibility,
            } => {
                assert_eq!(found, 0);
                assert_eq!(expected, 3);
                assert_eq!(compatibility.detected.schema, None);
                assert_eq!(compatibility.intended.schema, 3);
            }
            other => panic!("unexpected error {other:?}"),
        }
    }

    #[test]
    fn schema_only_constructor_names_the_selected_engine() {
        let error = StorageError::migration_required_for_test(1, 7);
        assert_eq!(error.code(), ErrorCode::MigrationRequired);
        match error {
            StorageError::MigrationRequired {
                found,
                expected,
                compatibility,
            } => {
                assert_eq!((found, expected), (1, 7));
                assert_eq!(
                    *compatibility,
                    CompatibilityMismatch {
                        intended: IntendedIdentity {
                            engine: SelectedDatabaseLifecycle::ENGINE,
                            schema: 7,
                        },
                        detected: DetectedIdentity {
                            target_kind: None,
                            engine: RecordedEngine::NotRecorded,
                            schema: Some(1),
                            layout: LayoutFinding::NotInspected,
                        },
                    }
                );
            }
            other => panic!("unexpected error {other:?}"),
        }
    }

    fn resolve(path: &std::path::Path) -> DatabaseTarget {
        SelectedDatabaseLifecycle::resolve_target(path).unwrap()
    }

    fn write_file(path: &std::path::Path, bytes: &[u8]) {
        std::fs::write(path, bytes).unwrap();
    }

    #[test]
    fn shape_probe_names_a_file_with_the_header_magic_as_redb() {
        let root = ScratchRoot::new();
        let exact = root.child("exact");
        write_file(&exact, &REDB_HEADER);
        assert_eq!(shaped_engine(&resolve(&exact)), Some(EngineIdentity::Redb));

        let long = root.child("long");
        let mut bytes = REDB_HEADER.to_vec();
        bytes.extend_from_slice(&[0xAB; 4096]);
        write_file(&long, &bytes);
        assert_eq!(shaped_engine(&resolve(&long)), Some(EngineIdentity::Redb));
    }

    #[test]
    fn shape_probe_requires_every_header_byte_and_the_full_length() {
        let root = ScratchRoot::new();
        let path = root.child("candidate");
        for index in 0..REDB_HEADER.len() {
            let mut bytes = REDB_HEADER;
            bytes[index] ^= 0xFF;
            write_file(&path, &bytes);
            assert_eq!(shaped_engine(&resolve(&path)), None, "byte {index}");
        }
        write_file(&path, &REDB_HEADER[..8]);
        assert_eq!(shaped_engine(&resolve(&path)), None);
        write_file(&path, &[]);
        assert_eq!(shaped_engine(&resolve(&path)), None);
        write_file(&path, &REDB_HEADER);
        assert_eq!(shaped_engine(&resolve(&path)), Some(EngineIdentity::Redb));
    }

    #[test]
    fn shape_probe_names_a_directory_with_the_marker_file_as_rocksdb() {
        let root = ScratchRoot::new();
        let marked = root.child("marked");
        marker_directory(&marked);
        assert_eq!(
            shaped_engine(&resolve(&marked)),
            Some(EngineIdentity::RocksDb)
        );

        // The marker's contents do not matter.
        let empty_marker = root.child("empty-marker");
        std::fs::create_dir(&empty_marker).unwrap();
        write_file(&empty_marker.join("CURRENT"), &[]);
        write_file(&empty_marker.join("LOCK"), b"x");
        assert_eq!(
            shaped_engine(&resolve(&empty_marker)),
            Some(EngineIdentity::RocksDb)
        );
    }

    #[test]
    fn shape_probe_leaves_other_targets_unclaimed() {
        let root = ScratchRoot::new();

        assert_eq!(shaped_engine(&resolve(&root.child("missing"))), None);

        let empty = root.child("empty-directory");
        std::fs::create_dir(&empty).unwrap();
        assert_eq!(shaped_engine(&resolve(&empty)), None);

        let engine_files = root.child("engine-files-without-the-marker");
        std::fs::create_dir(&engine_files).unwrap();
        write_file(&engine_files.join("LOCK"), b"");
        write_file(&engine_files.join("MANIFEST-000001"), b"manifest");
        write_file(&engine_files.join("OPTIONS-000007"), b"options");
        write_file(&engine_files.join("000004.log"), b"log");
        assert_eq!(shaped_engine(&resolve(&engine_files)), None);

        let nested_marker = root.child("marker-is-a-directory");
        std::fs::create_dir_all(nested_marker.join("CURRENT")).unwrap();
        assert_eq!(shaped_engine(&resolve(&nested_marker)), None);

        let other_header = root.child("other-header");
        write_file(&other_header, b"SQLite format 3\0");
        assert_eq!(shaped_engine(&resolve(&other_header)), None);

        let text = root.child("text-only");
        write_file(&text, b"CURRENT");
        assert_eq!(shaped_engine(&resolve(&text)), None);

        let empty_file = root.child("empty-file");
        write_file(&empty_file, &[]);
        assert_eq!(shaped_engine(&resolve(&empty_file)), None);
    }

    #[test]
    fn foreign_shape_is_rejected_with_the_typed_diagnostic_naming_both_engines() {
        let root = ScratchRoot::new();
        let redb_file = root.child("redb-file");
        write_file(&redb_file, &REDB_HEADER);
        let rocks_directory = root.child("rocks-directory");
        marker_directory(&rocks_directory);

        let cases = [
            (
                redb_file,
                EngineIdentity::RocksDb,
                EngineIdentity::Redb,
                DatabaseTargetKind::File,
            ),
            (
                rocks_directory,
                EngineIdentity::Redb,
                EngineIdentity::RocksDb,
                DatabaseTargetKind::Directory,
            ),
        ];
        for (path, intended, found, kind) in cases {
            let error = reject_foreign_shape(&resolve(&path), intended).unwrap_err();
            assert_eq!(error.code(), ErrorCode::MigrationRequired);
            match error {
                StorageError::MigrationRequired {
                    found: reported,
                    expected,
                    compatibility,
                } => {
                    assert_eq!((reported, expected), (0, 5));
                    assert_eq!(
                        *compatibility,
                        CompatibilityMismatch {
                            intended: IntendedIdentity {
                                engine: intended,
                                schema: 5,
                            },
                            detected: DetectedIdentity {
                                target_kind: Some(kind),
                                engine: RecordedEngine::FromShape(found),
                                schema: None,
                                layout: LayoutFinding::NotInspected,
                            },
                        }
                    );
                }
                other => panic!("unexpected error {other:?}"),
            }
        }
    }

    #[test]
    fn own_and_unrecognised_shapes_are_not_rejected() {
        let root = ScratchRoot::new();
        let redb_file = root.child("redb-file");
        write_file(&redb_file, &REDB_HEADER);
        let rocks_directory = root.child("rocks-directory");
        marker_directory(&rocks_directory);
        assert!(reject_foreign_shape(&resolve(&redb_file), EngineIdentity::Redb).is_ok());
        assert!(reject_foreign_shape(&resolve(&rocks_directory), EngineIdentity::RocksDb).is_ok());

        let garbage = root.child("garbage");
        write_file(&garbage, b"not a database");
        let unclaimed = root.child("unclaimed");
        std::fs::create_dir(&unclaimed).unwrap();
        write_file(&unclaimed.join("LOCK"), b"");
        for intended in [EngineIdentity::Redb, EngineIdentity::RocksDb] {
            for path in [&root.child("missing"), &garbage, &unclaimed] {
                assert!(
                    reject_foreign_shape(&resolve(path), intended).is_ok(),
                    "{path:?} for {intended:?}"
                );
            }
        }
    }

    /// The compatibility value inside a `TargetExists` or `MigrationRequired` refusal.
    fn compatibility_of(error: StorageError) -> CompatibilityMismatch {
        match error {
            StorageError::TargetExists { compatibility }
            | StorageError::MigrationRequired { compatibility, .. } => *compatibility,
            other => panic!("unexpected error {other:?}"),
        }
    }

    fn shaped_value(
        intended: EngineIdentity,
        kind: DatabaseTargetKind,
        engine: RecordedEngine,
    ) -> CompatibilityMismatch {
        CompatibilityMismatch {
            intended: IntendedIdentity {
                engine: intended,
                schema: 5,
            },
            detected: DetectedIdentity {
                target_kind: Some(kind),
                engine,
                schema: None,
                layout: LayoutFinding::NotInspected,
            },
        }
    }

    #[test]
    fn existing_target_that_looks_like_this_engine_or_nothing_is_refused_with_both_identities() {
        let root = ScratchRoot::new();
        let redb_file = root.child("redb-file");
        write_file(&redb_file, &REDB_HEADER);
        let rocks_directory = root.child("rocks-directory");
        marker_directory(&rocks_directory);
        let empty_file = root.child("empty-file");
        write_file(&empty_file, &[]);
        let garbage = root.child("garbage");
        write_file(&garbage, b"not a database");
        let short_header = root.child("short-header");
        write_file(&short_header, &REDB_HEADER[..8]);
        let empty_directory = root.child("empty-directory");
        std::fs::create_dir(&empty_directory).unwrap();
        let unclaimed = root.child("unclaimed");
        std::fs::create_dir(&unclaimed).unwrap();
        write_file(&unclaimed.join("LOCK"), b"");

        let file = DatabaseTargetKind::File;
        let directory = DatabaseTargetKind::Directory;
        let cases = [
            // A target shaped like the build's own engine names that engine.
            (
                &redb_file,
                EngineIdentity::Redb,
                file,
                RecordedEngine::FromShape(EngineIdentity::Redb),
            ),
            (
                &rocks_directory,
                EngineIdentity::RocksDb,
                directory,
                RecordedEngine::FromShape(EngineIdentity::RocksDb),
            ),
            // Anything else that exists reports that no metadata was read, whichever engine asks.
            (
                &empty_file,
                EngineIdentity::Redb,
                file,
                RecordedEngine::NotRead,
            ),
            (
                &empty_file,
                EngineIdentity::RocksDb,
                file,
                RecordedEngine::NotRead,
            ),
            (
                &garbage,
                EngineIdentity::Redb,
                file,
                RecordedEngine::NotRead,
            ),
            (
                &garbage,
                EngineIdentity::RocksDb,
                file,
                RecordedEngine::NotRead,
            ),
            (
                &short_header,
                EngineIdentity::Redb,
                file,
                RecordedEngine::NotRead,
            ),
            (
                &short_header,
                EngineIdentity::RocksDb,
                file,
                RecordedEngine::NotRead,
            ),
            (
                &empty_directory,
                EngineIdentity::Redb,
                directory,
                RecordedEngine::NotRead,
            ),
            (
                &empty_directory,
                EngineIdentity::RocksDb,
                directory,
                RecordedEngine::NotRead,
            ),
            (
                &unclaimed,
                EngineIdentity::Redb,
                directory,
                RecordedEngine::NotRead,
            ),
            (
                &unclaimed,
                EngineIdentity::RocksDb,
                directory,
                RecordedEngine::NotRead,
            ),
        ];
        for (path, intended, kind, engine) in cases {
            let error = refuse_existing_target(&resolve(path), intended);
            assert_eq!(error.code(), ErrorCode::InvalidArgument, "{path:?}");
            assert!(
                matches!(error, StorageError::TargetExists { .. }),
                "{path:?} for {intended:?}: {error:?}"
            );
            assert_eq!(
                compatibility_of(error),
                shaped_value(intended, kind, engine),
                "{path:?} for {intended:?}"
            );
        }
    }

    #[test]
    fn existing_target_shaped_like_another_engine_is_migration_required_in_both_directions() {
        let root = ScratchRoot::new();
        let redb_file = root.child("redb-file");
        write_file(&redb_file, &REDB_HEADER);
        let rocks_directory = root.child("rocks-directory");
        marker_directory(&rocks_directory);

        let cases = [
            (
                redb_file,
                EngineIdentity::RocksDb,
                EngineIdentity::Redb,
                DatabaseTargetKind::File,
            ),
            (
                rocks_directory,
                EngineIdentity::Redb,
                EngineIdentity::RocksDb,
                DatabaseTargetKind::Directory,
            ),
        ];
        for (path, intended, found, kind) in cases {
            let target = resolve(&path);
            let error = refuse_existing_target(&target, intended);
            assert_eq!(error.code(), ErrorCode::MigrationRequired);
            match &error {
                StorageError::MigrationRequired {
                    found: reported,
                    expected,
                    ..
                } => assert_eq!((*reported, *expected), (0, 5)),
                other => panic!("unexpected error {other:?}"),
            }
            let value = compatibility_of(error);
            assert_eq!(
                value,
                shaped_value(intended, kind, RecordedEngine::FromShape(found))
            );

            // The same value an open of the same target reports.
            let rejected_open = reject_foreign_shape(&target, intended).unwrap_err();
            assert_eq!(compatibility_of(rejected_open), value);
        }
    }

    #[test]
    fn target_exists_text_names_no_engine_and_no_path_and_classifies_as_invalid_argument() {
        let root = ScratchRoot::new();
        let redb_file = root.child("redb-rocksdb-named-file");
        write_file(&redb_file, &REDB_HEADER);
        let directory = root.child("rocksdb-redb-named-directory");
        std::fs::create_dir(&directory).unwrap();

        let from_own_shape = refuse_existing_target(&resolve(&redb_file), EngineIdentity::Redb);
        let from_unrecognised =
            refuse_existing_target(&resolve(&directory), EngineIdentity::RocksDb);
        let from_constructor = StorageError::target_exists_for_test();

        let texts: Vec<String> = [&from_own_shape, &from_unrecognised, &from_constructor]
            .iter()
            .map(|error| error.to_string())
            .collect();
        for error in [&from_own_shape, &from_unrecognised, &from_constructor] {
            assert_eq!(error.code(), ErrorCode::InvalidArgument);
        }
        // One fixed sentence, whatever the payload: no engine, no path, no on-disk string.
        assert_eq!(texts[0], texts[1]);
        assert_eq!(texts[1], texts[2]);
        let lowered = texts[0].to_lowercase();
        assert!(!lowered.contains("redb"), "{lowered}");
        assert!(!lowered.contains("rocksdb"), "{lowered}");
        assert!(
            !lowered.contains(&root.child("").display().to_string().to_lowercase()),
            "{lowered}"
        );
        assert!(!lowered.contains("named"), "{lowered}");
    }

    #[test]
    fn target_exists_constructor_names_the_selected_engine() {
        let error = StorageError::target_exists_for_test();
        assert_eq!(error.code(), ErrorCode::InvalidArgument);
        assert_eq!(
            compatibility_of(error),
            shaped_value(
                SelectedDatabaseLifecycle::ENGINE,
                DatabaseTargetKind::File,
                RecordedEngine::NotRead
            )
        );
    }

    #[test]
    fn compatibility_text_names_the_other_engine_only_when_one_was_detected() {
        fn text(
            intended: EngineIdentity,
            engine: RecordedEngine,
            schema: Option<u64>,
            layout: LayoutFinding,
        ) -> String {
            StorageError::migration_required(CompatibilityMismatch {
                intended: IntendedIdentity {
                    engine: intended,
                    schema: 3,
                },
                detected: DetectedIdentity {
                    target_kind: Some(DatabaseTargetKind::File),
                    engine,
                    schema,
                    layout,
                },
            })
            .to_string()
        }

        const PREFIX: &str = "migration required: ";
        let redb = EngineIdentity::Redb;
        let rocks = EngineIdentity::RocksDb;
        let none = LayoutFinding::NotInspected;

        // A schema mismatch reads as it always did.
        assert_eq!(
            text(redb, RecordedEngine::Recorded(redb), Some(2), none),
            "migration required: on-disk schema 2, expected 3"
        );
        assert_eq!(
            text(redb, RecordedEngine::NotRecorded, Some(1), none),
            "migration required: on-disk schema 1, expected 3"
        );
        // No schema was read.
        assert_eq!(
            text(redb, RecordedEngine::NotRead, None, none),
            "migration required: no on-disk schema found, expected 3; a damaged or incomplete copy of a store reads the same way"
        );
        // Another engine is named when it is known, from the metadata or from the shape.
        assert_eq!(
            text(redb, RecordedEngine::FromShape(rocks), None, none),
            "migration required: no on-disk schema found, expected 3 (rocksdb database; this build opens redb)"
        );
        assert_eq!(
            text(redb, RecordedEngine::Recorded(rocks), Some(3), none),
            "migration required: on-disk schema 3, expected 3 (rocksdb database; this build opens redb)"
        );
        assert_eq!(
            text(rocks, RecordedEngine::FromShape(redb), None, none),
            "migration required: no on-disk schema found, expected 3 (redb database; this build opens rocksdb)"
        );

        // No clause when no other engine is known.
        let findings = [
            LayoutFinding::NotInspected,
            LayoutFinding::Missing {
                count: 2,
                first: "meta",
            },
            LayoutFinding::Extra { count: 1 },
            LayoutFinding::Mistyped { family: "nodes" },
            LayoutFinding::Unreadable,
            LayoutFinding::ReservedNotEmpty { family: "reserved" },
        ];
        for engine in [
            RecordedEngine::NotRecorded,
            RecordedEngine::Unrecognised,
            RecordedEngine::NotRead,
            RecordedEngine::Recorded(redb),
            RecordedEngine::FromShape(redb),
        ] {
            for layout in findings {
                for schema in [None, Some(3)] {
                    let rendered = text(redb, engine, schema, layout);
                    assert!(rendered.starts_with(PREFIX), "{rendered}");
                    assert!(!rendered.contains("database;"), "{rendered}");
                    assert!(!rendered.contains("this build opens"), "{rendered}");
                }
            }
        }
    }

    #[test]
    fn reserved_family_finding_is_a_distinct_typed_layout_finding() {
        let reserved = LayoutFinding::ReservedNotEmpty { family: "reserved" };
        let others = [
            LayoutFinding::NotInspected,
            LayoutFinding::Missing {
                count: 1,
                first: "reserved",
            },
            LayoutFinding::Extra { count: 1 },
            LayoutFinding::Mistyped { family: "reserved" },
            LayoutFinding::Unreadable,
        ];
        for other in others {
            assert_ne!(reserved, other);
        }
        assert_ne!(
            reserved,
            LayoutFinding::ReservedNotEmpty { family: "other" }
        );
        assert!(matches!(
            reserved,
            LayoutFinding::ReservedNotEmpty { family: "reserved" }
        ));

        let mismatch = CompatibilityMismatch {
            intended: IntendedIdentity {
                engine: EngineIdentity::Redb,
                schema: 3,
            },
            detected: DetectedIdentity {
                target_kind: Some(DatabaseTargetKind::Directory),
                engine: RecordedEngine::NotRead,
                schema: None,
                layout: reserved,
            },
        };
        let error = StorageError::migration_required(mismatch);
        assert_eq!(error.code(), ErrorCode::MigrationRequired);
        match error {
            StorageError::MigrationRequired {
                found,
                expected,
                compatibility,
            } => {
                assert_eq!((found, expected), (0, 3));
                assert_eq!(*compatibility, mismatch);
            }
            other => panic!("unexpected error {other:?}"),
        }
    }

    /// A file neither engine can open.
    fn rejected_target(root: &ScratchRoot) -> std::path::PathBuf {
        let path = root.child("target");
        std::fs::write(&path, b"not a database").unwrap();
        path
    }

    #[test]
    #[should_panic(expected = "a rejected open changed the target")]
    fn rejection_helper_fails_when_the_fingerprint_changes() {
        let root = ScratchRoot::new();
        let calls = std::cell::Cell::new(0u32);
        assert_rejected_open_is_inert(
            &rejected_target(&root),
            |_| {
                calls.set(calls.get() + 1);
                calls.get()
            },
            |_| {},
        );
    }

    #[test]
    #[should_panic(expected = "a rejected open changed the target")]
    fn rejection_helper_fails_when_the_second_attempt_changes_the_target() {
        let root = ScratchRoot::new();
        let calls = std::cell::Cell::new(0u32);
        // The state is the same before and after the first attempt and differs after the second.
        assert_rejected_open_is_inert(
            &rejected_target(&root),
            |_| {
                calls.set(calls.get() + 1);
                u32::from(calls.get() > 2)
            },
            |_| {},
        );
    }

    #[test]
    #[should_panic(expected = "open must be rejected")]
    fn rejection_helper_fails_when_the_open_succeeds() {
        let root = ScratchRoot::new();
        let path = root.child("store");
        drop(crate::Database::create(&path).unwrap());
        assert_rejected_open_is_inert(&path, |_| (), |_| {});
    }
}
