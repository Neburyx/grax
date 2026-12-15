//! Backend-neutral database identity vocabulary: which engine a database belongs to, what a build
//! expects of a database, what was found on disk, and the value an open rejection carries.
//!
//! These types hold names and numbers only. They never carry on-disk strings, so a rejection can be
//! inspected structurally and never needs the engine's own error text.

use super::lifecycle::DatabaseTargetKind;

const REDB_NAME: &str = "redb";
const ROCKSDB_NAME: &str = "rocksdb";

/// A storage engine a Grax database can belong to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EngineIdentity {
    Redb,
    RocksDb,
}

impl EngineIdentity {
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
    /// The stored value is exactly a known engine's persisted name.
    Recorded(EngineIdentity),
    /// The metadata was read and has no engine value.
    NotRecorded,
    /// The rejection was decided before the metadata was read, or without reading it, so the
    /// recorded engine is not known.
    NotRead,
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
    /// The layout was not examined: the rejection came from the metadata.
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
    /// The layout could not be listed or read.
    Unreadable,
}

/// What was observed about a rejected target.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DetectedIdentity {
    /// The kind of the existing target, or `None` when no target exists or none was observed (a schema-only mismatch).
    pub target_kind: Option<DatabaseTargetKind>,
    /// The engine recorded in the target's metadata.
    pub engine: RecordedEngine,
    /// The schema version found, or `None` when the rejection read no schema. A layout rejection
    /// carries no schema.
    pub schema: Option<u64>,
    pub layout: LayoutFinding,
}

/// Both sides of a rejected open: what the build intended and what it found.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CompatibilityMismatch {
    pub intended: IntendedIdentity,
    pub detected: DetectedIdentity,
}

/// Shared checks for tests that reject an open: the rejection is typed, leaves the target's
/// logical state alone, and releases the admission lock so the same path can be tried again.
#[cfg(test)]
pub(crate) mod rejection_support {
    use std::{fmt::Debug, path::Path};

    use grax_core::DatabaseId;

    use crate::{Database, StorageError};

    fn open_rejection(path: &Path) -> StorageError {
        match Database::open(path) {
            Ok(_) => panic!("open must be rejected"),
            Err(error) => error,
        }
    }

    /// Assert that opening `path` is rejected, twice, with the same typed error, and that neither
    /// attempt changes the target.
    ///
    /// `fingerprint` captures the closed target's logical state (never its bytes: an engine may
    /// rewrite housekeeping data on every open). `assert_rejection` checks the error class the
    /// caller expects; a lock-conflict error is refused here whatever it says, because a second
    /// attempt that finds the path busy means the first rejection leaked its admission lock.
    pub(crate) fn assert_rejected_open_is_inert<S: PartialEq + Debug>(
        path: &Path,
        fingerprint: impl Fn(&Path) -> S,
        assert_rejection: impl Fn(&StorageError),
    ) {
        let before = fingerprint(path);

        let first = open_rejection(path);
        assert!(
            !matches!(first, StorageError::DatabaseBusy { .. }),
            "a rejected open reported a busy path: {first:?}"
        );
        assert_rejection(&first);
        assert!(
            fingerprint(path) == before,
            "a rejected open changed the target"
        );

        let second = open_rejection(path);
        assert!(
            !matches!(second, StorageError::DatabaseBusy { .. }),
            "the path was still locked after a rejected open: {second:?}"
        );
        assert_rejection(&second);
        assert_eq!(second.code(), first.code());
        assert!(
            fingerprint(path) == before,
            "a rejected open changed the target"
        );
    }

    /// Assert that `path` now opens and carries the database id `expected`, then close it.
    pub(crate) fn assert_reopens_with_id(path: &Path, expected: DatabaseId) {
        let database = Database::open(path).expect("the restored store must open");
        assert_eq!(database.database_id(), expected);
    }
}

#[cfg(test)]
mod tests {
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
}
