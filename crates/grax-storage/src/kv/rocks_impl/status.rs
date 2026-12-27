//! The one place an engine status becomes a storage error. The binding exposes only the status
//! kind and its text, and `rocksdb::Error` cannot be constructed outside the crate, so the rules
//! are a pure function over `(kind, message, site)` that tests drive directly.

use std::path::Path;

use rocksdb::ErrorKind;

use crate::{kv::latch::WriteLatch, StorageError};

/// Where in the adapter the failing engine call sits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Site<'a> {
    /// The write session's native commit.
    Commit,
    /// The initialization session's native commit.
    InitCommit,
    /// A write staged in a transaction before its commit.
    Write,
    /// A point read, an iterator step or an iterator's final status.
    Read,
    /// A property or file-list query used for measurements and the maintenance comparison.
    Measure,
    /// The engine's checkpoint of a live store.
    Checkpoint,
    /// The sync of the write-ahead log that a close makes.
    LogSync,
    /// The flush that starts a maintenance pass.
    Flush,
    /// The wait for a maintenance pass's compaction.
    Compact,
    /// The wait a close makes for flush and compaction jobs.
    CloseWait,
    /// The native open that replays the write-ahead log, of the store at the path.
    OpenReplay(&'a Path),
    /// The native create of the store at the path.
    Create(&'a Path),
    /// The native destroy of the store at the path, and the family listing that precedes it.
    Destroy(&'a Path),
    /// The listing of the families in a store's manifest, before the native open. The shape is
    /// whether the directory looks like this engine's store.
    ManifestListing {
        shape_recognised: bool,
        path: &'a Path,
    },
    /// The inspection of the reserved `default` family, after the native open.
    ReservedFamilies,
}

impl<'a> Site<'a> {
    /// The outcome of an unclassified failure at this site: fixed text, never the engine's.
    fn failure(self) -> StorageError {
        let text = match self {
            Site::Commit => "storage commit failed",
            Site::InitCommit => "storage initialization commit failed",
            Site::Write => "storage write failed",
            Site::Read => "storage read failed",
            Site::Measure => "storage measurement failed",
            Site::Checkpoint => "storage checkpoint failed",
            Site::LogSync => "storage log sync failed",
            Site::Flush => "storage flush failed",
            Site::Compact => "storage compaction failed",
            Site::CloseWait => "storage flush or compaction failed",
            Site::OpenReplay(_) => "storage open failed",
            Site::Create(_) => "storage create failed",
            Site::Destroy(_) => "storage destroy failed",
            Site::ReservedFamilies => "storage layout read failed",
            Site::ManifestListing {
                shape_recognised: true,
                ..
            } => "cannot read the store layout",
            Site::ManifestListing {
                shape_recognised: false,
                path,
            } => {
                return StorageError::Io(format!(
                    "not a Grax column-family store: {}",
                    path.display()
                ))
            }
        };
        StorageError::Io(text.to_owned())
    }

    /// The outcome of an engine corruption status. A manifest that cannot be listed is not
    /// reported as corruption: the engine gives the same status for a junk `CURRENT` file as for
    /// a damaged one, so the two cannot be told apart and neither claims a corrupt store.
    fn corruption(self) -> StorageError {
        let text = match self {
            Site::Commit => "engine-reported corruption at commit",
            Site::InitCommit => "engine-reported corruption at initialization commit",
            Site::Write => "engine-reported corruption at write",
            Site::Read => "engine-reported corruption at read",
            Site::Measure => "engine-reported corruption at measurement",
            Site::Checkpoint => "engine-reported corruption at checkpoint",
            Site::LogSync => "engine-reported corruption at log sync",
            Site::Flush => "engine-reported corruption at flush",
            Site::Compact => "engine-reported corruption at compaction",
            Site::CloseWait => "engine-reported corruption at flush or compaction",
            Site::OpenReplay(_) => {
                "engine-reported corruption at open; keep a copy of the directory as it is, \
                 restore from a backup, do not delete files in it and do not run a repair tool"
            }
            Site::Create(_) => "engine-reported corruption at create",
            Site::Destroy(_) => "engine-reported corruption at destroy",
            Site::ReservedFamilies => "engine-reported corruption in the reserved layout",
            Site::ManifestListing { .. } => return self.failure(),
        };
        StorageError::Corrupt(text.to_owned())
    }

    /// The operation named by a background failure, for the sites that run one.
    fn background_operation(self) -> Option<&'static str> {
        match self {
            Site::Flush => Some("flush"),
            Site::Compact => Some("compaction"),
            Site::CloseWait => Some("flush or compaction"),
            Site::Commit
            | Site::InitCommit
            | Site::Write
            | Site::Read
            | Site::Measure
            | Site::Checkpoint
            | Site::LogSync
            | Site::OpenReplay(_)
            | Site::Create(_)
            | Site::Destroy(_)
            | Site::ManifestListing { .. }
            | Site::ReservedFamilies => None,
        }
    }

    /// The store path of the sites that act on a whole store, where a held engine lock is a
    /// busy database rather than an I/O failure.
    fn store_path(self) -> Option<&'a Path> {
        match self {
            Site::OpenReplay(path) | Site::Create(path) | Site::Destroy(path) => Some(path),
            Site::Commit
            | Site::InitCommit
            | Site::Write
            | Site::Read
            | Site::Measure
            | Site::Checkpoint
            | Site::LogSync
            | Site::Flush
            | Site::Compact
            | Site::CloseWait
            | Site::ManifestListing { .. }
            | Site::ReservedFamilies => None,
        }
    }

    /// Only the commit decides a conflict or a stopped write; a staged write cannot meet either.
    fn is_commit(self) -> bool {
        matches!(self, Site::Commit | Site::InitCommit)
    }
}

/// Whether the engine refused a transaction's commit while validating it, before it wrote anything.
/// RocksDB 11.8.1 validates an optimistic transaction and returns ahead of `DBImpl::Write`
/// (`CommitWithParallelValidate`, `utilities/transactions/optimistic_transaction.cc`): a conflict is
/// a `Busy` with no message, and too short a memtable history a `TryAgain` that says so
/// (`utilities/transactions/transaction_util.cc`). Either kind with another message can come from
/// the write itself, as `key+seq exists` does once the batch is logged (`db/memtable.cc`).
pub(super) fn refused_in_validation(kind: &ErrorKind, message: &str) -> bool {
    match kind {
        ErrorKind::Busy => message == "Resource busy: ",
        ErrorKind::TryAgain => message
            .starts_with("Operation failed. Try again.: Transaction could not check for conflicts"),
        _ => false,
    }
}

/// Whether an iterator gave up because it passed over more removed records than it was allowed.
/// No other incomplete read carries this text.
pub(super) fn is_skip_limit(kind: &ErrorKind, message: &str) -> bool {
    *kind == ErrorKind::Incomplete
        && message == "Result incomplete: Too many internal keys skipped."
}

pub(super) fn engine_status(error: &rocksdb::Error, site: Site) -> StorageError {
    classify(&error.kind(), error.as_ref(), site)
}

/// The classification of a status raised while a store is held, which the store's latch records.
impl WriteLatch {
    pub(super) fn engine_status(&self, error: &rocksdb::Error, site: Site) -> StorageError {
        self.classify(&error.kind(), error.as_ref(), site)
    }

    /// Asked by every read before it goes to the engine: fails while a test forces reads to.
    pub(super) fn forced_read(&self) -> Result<(), StorageError> {
        #[cfg(any(test, feature = "fault-injection"))]
        if self.read_failure_forced() {
            return Err(self.classify(&ErrorKind::IOError, "IO error: forced", Site::Read));
        }
        Ok(())
    }

    pub(super) fn classify(&self, kind: &ErrorKind, message: &str, site: Site) -> StorageError {
        let failure = classify(kind, message, site);
        if site.is_commit() && *kind == ErrorKind::IOError {
            self.note_commit_io_failure();
        }
        // A checkpoint flushes the source and then copies, so a full device there may be the
        // destination's and says nothing about the source.
        if !(site == Site::Checkpoint && matches!(failure, StorageError::NoSpace)) {
            self.record(&failure);
        }
        failure
    }
}

/// The engine's text for a full device sits at the subcode position, right after the status type
/// and before any file name, so matching the position keeps a path that merely contains the phrase
/// from reading as a full device.
fn is_no_space(after_type: &str) -> bool {
    after_type
        .strip_prefix("IO error: No space left on device")
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(": "))
}

/// The engine wraps its recorded background error in an `Incomplete` status when it refuses a write
/// because writes are stopped. For the configuration Grax opens with (default options and the
/// built-in file system) the only background error that leaves the engine in that state without
/// also returning the original status is a compaction that ran out of space, so that is the only
/// nested status recognised; any other `Incomplete`, including the engine's non-blocking stall
/// refusals, is not evidence of a store-level failure.
fn is_stopped_by_no_space(message: &str) -> bool {
    message
        .strip_prefix("Result incomplete: ")
        .is_some_and(is_no_space)
}

/// Whether an engine error says the store's `LOCK` file is held. The binding exposes only the
/// message, so this matches the two lock-acquisition contexts of the pinned engine at the start of
/// the message (the rest carries the file path): a second open in this process, and a lock the
/// operating system refuses because another process holds it (`EAGAIN`, or `EACCES` where the
/// platform reports that instead, as the final errno text). The same context with any other
/// errno, and the failure to open the lock file at all, are ordinary I/O errors.
fn is_lock_conflict(kind: &ErrorKind, message: &str) -> bool {
    *kind == ErrorKind::IOError
        && (message.starts_with("IO error: lock hold by current process")
            || (message.starts_with("IO error: While lock file: ")
                && (message.ends_with(": Resource temporarily unavailable")
                    || message.ends_with(": Permission denied"))))
}

pub(super) fn classify(kind: &ErrorKind, message: &str, site: Site) -> StorageError {
    if let Some(path) = site.store_path() {
        if is_lock_conflict(kind, message) {
            return StorageError::DatabaseBusy {
                path: path.to_path_buf(),
            };
        }
    }
    match kind {
        ErrorKind::Busy if site.is_commit() => StorageError::Busy {
            reason: "write conflict at commit".to_owned(),
        },
        ErrorKind::TryAgain if site.is_commit() => StorageError::Busy {
            reason: "write conflict at commit: not enough history to validate".to_owned(),
        },
        ErrorKind::Corruption => site.corruption(),
        ErrorKind::IOError if is_no_space(message) => StorageError::NoSpace,
        ErrorKind::Incomplete if site.is_commit() && is_stopped_by_no_space(message) => {
            StorageError::WriteStopped
        }
        ErrorKind::IOError => match site.background_operation() {
            Some(operation) => StorageError::BackgroundFailure(operation),
            None => site.failure(),
        },
        ErrorKind::Busy
        | ErrorKind::TryAgain
        | ErrorKind::Incomplete
        | ErrorKind::NotFound
        | ErrorKind::NotSupported
        | ErrorKind::InvalidArgument
        | ErrorKind::MergeInProgress
        | ErrorKind::ShutdownInProgress
        | ErrorKind::TimedOut
        | ErrorKind::Aborted
        | ErrorKind::Expired
        | ErrorKind::CompactionTooLarge
        | ErrorKind::ColumnFamilyDropped
        | ErrorKind::Unknown => site.failure(),
    }
}

#[cfg(test)]
mod tests {
    use grax_core::ErrorCode;

    use super::*;

    #[test]
    fn only_the_skip_limit_is_taken_for_it() {
        let text = "Result incomplete: Too many internal keys skipped.";
        assert!(is_skip_limit(&ErrorKind::Incomplete, text));
        for other in [
            "Result incomplete: ",
            "Result incomplete: No space left on device",
            "Result incomplete: Insufficient capacity",
            "Result incomplete: Write stall",
        ] {
            assert!(!is_skip_limit(&ErrorKind::Incomplete, other), "{other}");
        }
        assert!(!is_skip_limit(&ErrorKind::IOError, text));
    }

    const SENTINEL: &str = "SECRET-engine-detail-4c1f";
    const SITES: [Site; 2] = [Site::Commit, Site::InitCommit];
    const STORE: &str = "/db";

    fn every_site() -> [Site<'static>; 16] {
        [
            Site::Commit,
            Site::InitCommit,
            Site::Write,
            Site::Read,
            Site::Measure,
            Site::Checkpoint,
            Site::LogSync,
            Site::Flush,
            Site::Compact,
            Site::CloseWait,
            Site::OpenReplay(Path::new(STORE)),
            Site::Create(Path::new(STORE)),
            Site::Destroy(Path::new(STORE)),
            Site::ManifestListing {
                shape_recognised: true,
                path: Path::new(STORE),
            },
            Site::ManifestListing {
                shape_recognised: false,
                path: Path::new(STORE),
            },
            Site::ReservedFamilies,
        ]
    }

    fn store_sites() -> [Site<'static>; 3] {
        [
            Site::OpenReplay(Path::new(STORE)),
            Site::Create(Path::new(STORE)),
            Site::Destroy(Path::new(STORE)),
        ]
    }
    fn layout_sites() -> [Site<'static>; 3] {
        [
            Site::ManifestListing {
                shape_recognised: true,
                path: Path::new(STORE),
            },
            Site::ManifestListing {
                shape_recognised: false,
                path: Path::new(STORE),
            },
            Site::ReservedFamilies,
        ]
    }

    fn outcome(kind: ErrorKind, message: &str, site: Site) -> (&'static str, ErrorCode) {
        let error = classify(&kind, message, site);
        let name = match &error {
            StorageError::Busy { .. } => "Busy",
            StorageError::Corrupt(_) => "Corrupt",
            StorageError::NoSpace => "NoSpace",
            StorageError::DatabaseBusy { .. } => "DatabaseBusy",
            StorageError::WriteStopped => "WriteStopped",
            StorageError::BackgroundFailure(_) => "BackgroundFailure",
            StorageError::Io(_) => "Io",
            other => panic!("unexpected classification {other:?}"),
        };
        (name, error.code())
    }

    /// Nothing the engine reports is taken for one job's error, even where its text repeats the
    /// text of one of Grax's own row checks.
    #[test]
    fn no_engine_status_is_one_jobs_error() {
        let texts = [
            "",
            "block checksum mismatch",
            "label_index key not 12 bytes",
            "property-index key shorter than its fixed parts",
            "index_catalog missing a row for ",
        ];
        for (kind, prefix, ..) in rows("Io", ("Corrupt", ErrorCode::Corruption)) {
            for text in texts {
                for site in every_site() {
                    let error = classify(&kind, &format!("{prefix}{text}"), site);
                    assert!(!crate::db::is_job_error(&error), "{error:?}");
                }
            }
        }
    }

    #[test]
    fn every_kind_at_both_contexts() {
        use ErrorCode::{Busy, Corruption, IoError};
        let rows: [(ErrorKind, &str, &str, ErrorCode); 16] = [
            (ErrorKind::NotFound, "NotFound: ", "Io", IoError),
            (ErrorKind::Corruption, "Corruption: ", "Corrupt", Corruption),
            (ErrorKind::NotSupported, "Not implemented: ", "Io", IoError),
            (
                ErrorKind::InvalidArgument,
                "Invalid argument: ",
                "Io",
                IoError,
            ),
            (ErrorKind::IOError, "IO error: ", "Io", IoError),
            (
                ErrorKind::MergeInProgress,
                "Merge in progress: ",
                "Io",
                IoError,
            ),
            (ErrorKind::Incomplete, "Result incomplete: ", "Io", IoError),
            (
                ErrorKind::ShutdownInProgress,
                "Shutdown in progress: ",
                "Io",
                IoError,
            ),
            (ErrorKind::TimedOut, "Operation timed out: ", "Io", IoError),
            (ErrorKind::Aborted, "Operation aborted: ", "Io", IoError),
            (ErrorKind::Busy, "Resource busy: ", "Busy", Busy),
            (ErrorKind::Expired, "Operation expired: ", "Io", IoError),
            (
                ErrorKind::TryAgain,
                "Operation failed. Try again.: ",
                "Busy",
                Busy,
            ),
            (
                ErrorKind::CompactionTooLarge,
                "Compaction too large: ",
                "Io",
                IoError,
            ),
            (
                ErrorKind::ColumnFamilyDropped,
                "Column family dropped: ",
                "Io",
                IoError,
            ),
            (ErrorKind::Unknown, "unrecognised: ", "Io", IoError),
        ];
        let distinct: std::collections::HashSet<String> =
            rows.iter().map(|(kind, ..)| format!("{kind:?}")).collect();
        assert_eq!(distinct.len(), 16);
        for site in SITES {
            for (kind, prefix, variant, code) in &rows {
                let message = format!("{prefix}{SENTINEL}");
                assert_eq!(
                    outcome(kind.clone(), &message, site),
                    (*variant, *code),
                    "{kind:?} at {site:?}"
                );
                let rendered = classify(kind, &message, site);
                assert!(
                    !format!("{rendered} {rendered:?}").contains(SENTINEL),
                    "{kind:?}"
                );
            }
        }
    }

    #[test]
    fn a_commit_conflict_is_busy_with_fixed_text() {
        let conflict = classify(
            &ErrorKind::Busy,
            "Resource busy: Write Conflict",
            Site::Commit,
        );
        assert!(
            matches!(&conflict, StorageError::Busy { reason } if reason == "write conflict at commit"),
            "{conflict:?}"
        );
        let history = classify(
            &ErrorKind::TryAgain,
            "Operation failed. Try again.: x",
            Site::Commit,
        );
        assert!(
            matches!(&history, StorageError::Busy { reason }
                if reason == "write conflict at commit: not enough history to validate"),
            "{history:?}"
        );
    }

    #[test]
    fn a_log_sync_failure_has_fixed_text_and_never_the_engines() {
        let io = classify(&ErrorKind::IOError, SENTINEL, Site::LogSync);
        assert!(matches!(&io, StorageError::Io(text) if text == "storage log sync failed"));
        let corrupt = classify(&ErrorKind::Corruption, SENTINEL, Site::LogSync);
        assert!(matches!(&corrupt, StorageError::Corrupt(text)
            if text == "engine-reported corruption at log sync"));
    }

    #[test]
    fn no_space_is_matched_at_the_subcode_position() {
        for site in every_site() {
            for message in [
                "IO error: No space left on device",
                "IO error: No space left on device: /db/000012.sst",
            ] {
                assert_eq!(
                    outcome(ErrorKind::IOError, message, site),
                    ("NoSpace", ErrorCode::IoError),
                    "{message}"
                );
            }
            for message in [
                "IO error: While open a file for appending: /tmp/No space left on device/000.log: Permission denied",
                "IO error: While appending to file: /db/000012.log: No space left on device",
                "IO error: No space left on devices",
                "IO error: No space left on device-ish",
                "No space left on device",
                "IO error:  No space left on device",
            ] {
                let generic = match site {
                    Site::Flush | Site::Compact | Site::CloseWait => "BackgroundFailure",
                    Site::Commit
                    | Site::InitCommit
                    | Site::Write
                    | Site::Read
                    | Site::Measure
                    | Site::Checkpoint
                    | Site::LogSync
                    | Site::OpenReplay(_)
                    | Site::Create(_)
                    | Site::Destroy(_)
                    | Site::ManifestListing { .. }
                    | Site::ReservedFamilies => "Io",
                };
                assert_eq!(
                    outcome(ErrorKind::IOError, message, site),
                    (generic, ErrorCode::IoError),
                    "{message}"
                );
            }
        }
        for site in SITES {
            assert_eq!(
                outcome(ErrorKind::Busy, "IO error: No space left on device", site),
                ("Busy", ErrorCode::Busy)
            );
        }
    }

    #[test]
    fn corruption_is_never_downgraded() {
        // A manifest listing is the one site where corruption is deliberately reported as `Io`.
        for site in every_site()
            .into_iter()
            .filter(|site| !matches!(site, Site::ManifestListing { .. }))
        {
            for message in [
                "Corruption: block checksum mismatch",
                "Corruption: IO error: No space left on device",
                "IO error: No space left on device",
            ] {
                assert_eq!(
                    outcome(ErrorKind::Corruption, message, site),
                    ("Corrupt", ErrorCode::Corruption),
                    "{message}"
                );
            }
        }
    }

    #[test]
    fn a_nested_no_space_is_never_a_stopped_write_outside_the_commit() {
        for site in [
            Site::Write,
            Site::Read,
            Site::Measure,
            Site::LogSync,
            Site::Flush,
            Site::Compact,
            Site::CloseWait,
        ]
        .into_iter()
        .chain(store_sites())
        .chain(layout_sites())
        {
            assert_eq!(
                outcome(
                    ErrorKind::Incomplete,
                    "Result incomplete: IO error: No space left on device",
                    site
                ),
                ("Io", ErrorCode::IoError),
                "{site:?}"
            );
        }
    }

    #[test]
    fn a_stopped_write_is_recognised_only_from_nested_no_space() {
        for site in SITES {
            for message in [
                "Result incomplete: IO error: No space left on device",
                "Result incomplete: IO error: No space left on device: /x/000012.sst",
            ] {
                assert_eq!(
                    outcome(ErrorKind::Incomplete, message, site),
                    ("WriteStopped", ErrorCode::IoError),
                    "{message}"
                );
            }
            for message in [
                "Result incomplete: Write stall",
                "Result incomplete: Low priority write stall",
                "Result incomplete: ",
                "Result incomplete: Corruption: block checksum mismatch",
                "Result incomplete: Operation aborted: shutdown",
                "Result incomplete: IO error: disk on fire",
                "Result incomplete: IO error: No space left on devices",
                "Result incomplete: IO error: While open: /No space left on device/x: denied",
            ] {
                assert_eq!(
                    outcome(ErrorKind::Incomplete, message, site),
                    ("Io", ErrorCode::IoError),
                    "{message}"
                );
            }
            assert_eq!(
                outcome(
                    ErrorKind::IOError,
                    "Result incomplete: IO error: No space left on device",
                    site
                ),
                ("Io", ErrorCode::IoError)
            );
        }
    }

    type Row = (ErrorKind, &'static str, &'static str, ErrorCode);

    /// Every kind outside the commit sites; only the I/O row depends on whether the site runs a
    /// background operation.
    fn rows(io_variant: &'static str, corruption: (&'static str, ErrorCode)) -> [Row; 16] {
        use ErrorCode::IoError;
        [
            (ErrorKind::NotFound, "NotFound: ", "Io", IoError),
            (
                ErrorKind::Corruption,
                "Corruption: ",
                corruption.0,
                corruption.1,
            ),
            (ErrorKind::NotSupported, "Not implemented: ", "Io", IoError),
            (
                ErrorKind::InvalidArgument,
                "Invalid argument: ",
                "Io",
                IoError,
            ),
            (ErrorKind::IOError, "IO error: ", io_variant, IoError),
            (
                ErrorKind::MergeInProgress,
                "Merge in progress: ",
                "Io",
                IoError,
            ),
            (ErrorKind::Incomplete, "Result incomplete: ", "Io", IoError),
            (
                ErrorKind::ShutdownInProgress,
                "Shutdown in progress: ",
                "Io",
                IoError,
            ),
            (ErrorKind::TimedOut, "Operation timed out: ", "Io", IoError),
            (ErrorKind::Aborted, "Operation aborted: ", "Io", IoError),
            (ErrorKind::Busy, "Resource busy: ", "Io", IoError),
            (ErrorKind::Expired, "Operation expired: ", "Io", IoError),
            (
                ErrorKind::TryAgain,
                "Operation failed. Try again.: ",
                "Io",
                IoError,
            ),
            (
                ErrorKind::CompactionTooLarge,
                "Compaction too large: ",
                "Io",
                IoError,
            ),
            (
                ErrorKind::ColumnFamilyDropped,
                "Column family dropped: ",
                "Io",
                IoError,
            ),
            (ErrorKind::Unknown, "unrecognised: ", "Io", IoError),
        ]
    }

    fn assert_every_kind(rows: &[Row; 16], sites: &[Site<'_>]) {
        let distinct: std::collections::HashSet<String> =
            rows.iter().map(|(kind, ..)| format!("{kind:?}")).collect();
        assert_eq!(distinct.len(), 16);
        for &site in sites {
            for (kind, prefix, variant, code) in rows {
                let message = format!("{prefix}{SENTINEL}");
                assert_eq!(
                    outcome(kind.clone(), &message, site),
                    (*variant, *code),
                    "{kind:?} at {site:?}"
                );
                let rendered = classify(kind, &message, site);
                assert!(
                    !format!("{rendered} {rendered:?}").contains(SENTINEL),
                    "{kind:?} at {site:?}"
                );
            }
        }
    }

    #[test]
    fn every_kind_at_write_read_and_measure() {
        assert_every_kind(
            &rows("Io", ("Corrupt", ErrorCode::Corruption)),
            &[Site::Write, Site::Read, Site::Measure],
        );
    }

    #[test]
    fn every_kind_at_flush_and_compact() {
        assert_every_kind(
            &rows("BackgroundFailure", ("Corrupt", ErrorCode::Corruption)),
            &[Site::Flush, Site::Compact, Site::CloseWait],
        );
    }

    #[test]
    fn a_background_failure_names_its_operation_and_nothing_else() {
        for (site, operation) in [
            (Site::Flush, "flush"),
            (Site::Compact, "compaction"),
            (Site::CloseWait, "flush or compaction"),
        ] {
            let error = classify(
                &ErrorKind::IOError,
                &format!("IO error: While open a file: {SENTINEL}"),
                site,
            );
            assert!(
                matches!(&error, StorageError::BackgroundFailure(name) if *name == operation),
                "{error:?}"
            );
            assert!(!format!("{error} {error:?}").contains(SENTINEL));
        }
    }

    #[test]
    fn a_staged_write_has_no_conflict_or_stopped_write_outcome() {
        for (kind, message) in [
            (ErrorKind::Busy, "Resource busy: Write Conflict"),
            (ErrorKind::TryAgain, "Operation failed. Try again.: x"),
            (
                ErrorKind::Incomplete,
                "Result incomplete: IO error: No space left on device",
            ),
        ] {
            let error = classify(&kind, message, Site::Write);
            assert!(
                matches!(&error, StorageError::Io(text) if text == "storage write failed"),
                "{kind:?}: {error:?}"
            );
        }
        let corrupt = classify(&ErrorKind::Corruption, "Corruption: x", Site::Write);
        assert!(
            matches!(&corrupt, StorageError::Corrupt(text) if text == "engine-reported corruption at write"),
            "{corrupt:?}"
        );
    }

    #[test]
    fn every_kind_at_open_create_and_destroy() {
        assert_every_kind(
            &rows("Io", ("Corrupt", ErrorCode::Corruption)),
            &store_sites(),
        );
    }

    #[test]
    fn a_held_lock_is_busy_with_the_context_path_before_every_other_rule() {
        let held = "IO error: While lock file: /elsewhere/LOCK: Resource temporarily unavailable";
        for site in store_sites() {
            let error = classify(&ErrorKind::IOError, held, site);
            assert!(
                matches!(&error, StorageError::DatabaseBusy { path } if path == Path::new(STORE)),
                "{site:?}: {error:?}"
            );
            assert_eq!(error.code(), ErrorCode::DatabaseBusy);
        }
        for site in [Site::Commit, Site::Write, Site::Read] {
            assert_eq!(
                outcome(ErrorKind::IOError, held, site),
                ("Io", ErrorCode::IoError),
                "{site:?}"
            );
        }
        assert_eq!(
            outcome(ErrorKind::IOError, held, Site::Flush),
            ("BackgroundFailure", ErrorCode::IoError)
        );
    }

    #[test]
    fn lock_conflict_classification_is_exact() {
        let same_process = "IO error: lock hold by current process, acquire time 1 acquiring \
            thread 2: /db/LOCK: No locks available";
        let other_process = "IO error: While lock file: /db/LOCK: Resource temporarily unavailable";
        let refused_by_the_platform = "IO error: While lock file: /db/LOCK: Permission denied";
        assert!(is_lock_conflict(&ErrorKind::IOError, same_process));
        assert!(is_lock_conflict(&ErrorKind::IOError, other_process));
        assert!(is_lock_conflict(
            &ErrorKind::IOError,
            refused_by_the_platform
        ));

        for message in [
            "IO error: While lock file: /db/LOCK: No locks available",
            "IO error: while open a file for lock: /db/LOCK: Permission denied",
            "IO error: No such file or directory: While opening a file for sequentially \
                reading: /db/CURRENT: No such file or directory",
            "IO error: No such file or directory: While opening a file for sequentially \
                reading: /While lock file: /CURRENT: Resource temporarily unavailable",
            "IO error: No such file or directory: While opening a file for sequentially \
                reading: /lock hold by current process/CURRENT: No such file or directory",
        ] {
            assert!(!is_lock_conflict(&ErrorKind::IOError, message), "{message}");
        }
        for kind in [
            ErrorKind::Corruption,
            ErrorKind::InvalidArgument,
            ErrorKind::Busy,
        ] {
            assert!(!is_lock_conflict(&kind, same_process), "{kind:?}");
            assert!(!is_lock_conflict(&kind, other_process), "{kind:?}");
        }
    }

    #[test]
    fn every_kind_at_the_layout_contexts() {
        let [recognised, unrecognised, reserved] = layout_sites();
        assert_every_kind(
            &rows("Io", ("Io", ErrorCode::IoError)),
            &[recognised, unrecognised],
        );
        assert_every_kind(&rows("Io", ("Corrupt", ErrorCode::Corruption)), &[reserved]);
    }

    #[test]
    fn a_listing_failure_has_fixed_text_for_either_shape_and_never_reads_as_corruption() {
        let [recognised, unrecognised, _] = layout_sites();
        for message in [
            "Corruption: CURRENT file does not end with newline",
            "Corruption: IO error: No space left on device",
            "IO error: While opening: /db/CURRENT: denied",
        ] {
            let kind = if message.starts_with("Corruption") {
                ErrorKind::Corruption
            } else {
                ErrorKind::IOError
            };
            let fixed = classify(&kind, message, recognised);
            assert!(
                matches!(&fixed, StorageError::Io(text) if text == "cannot read the store layout"),
                "{message}: {fixed:?}"
            );
            let neutral = classify(&kind, message, unrecognised);
            assert!(
                matches!(&neutral, StorageError::Io(text)
                    if text == "not a Grax column-family store: /db"),
                "{message}: {neutral:?}"
            );
        }
    }

    #[test]
    fn no_space_at_a_listing_is_reported_for_either_shape() {
        for site in layout_sites() {
            assert_eq!(
                outcome(
                    ErrorKind::IOError,
                    "IO error: No space left on device: /db/MANIFEST",
                    site
                ),
                ("NoSpace", ErrorCode::IoError),
                "{site:?}"
            );
        }
    }

    #[test]
    fn corruption_in_the_reserved_family_is_corrupt_with_fixed_text() {
        let error = classify(
            &ErrorKind::Corruption,
            "Corruption: x",
            Site::ReservedFamilies,
        );
        assert!(
            matches!(&error, StorageError::Corrupt(text)
                if text == "engine-reported corruption in the reserved layout"),
            "{error:?}"
        );
    }

    #[test]
    fn a_full_device_at_the_checkpoint_is_not_recorded_against_the_store() {
        const FULL: &str = "IO error: No space left on device";
        let latch = WriteLatch::default();
        let error = latch.classify(&ErrorKind::IOError, FULL, Site::Checkpoint);
        assert!(matches!(error, StorageError::NoSpace), "{error:?}");
        assert!(latch.admit_write().is_ok());

        latch.classify(&ErrorKind::IOError, FULL, Site::Flush);
        assert!(latch.admit_write().is_err());

        let latch = WriteLatch::default();
        latch.classify(&ErrorKind::Corruption, "Corruption: x", Site::Checkpoint);
        assert!(latch.admit_write().is_err());
    }

    #[test]
    fn only_a_status_from_validation_says_that_nothing_was_written() {
        const HISTORY: &str = "Operation failed. Try again.: Transaction could not check for \
                               conflicts for operation at SequenceNumber 7";
        assert!(refused_in_validation(&ErrorKind::Busy, "Resource busy: "));
        assert!(refused_in_validation(&ErrorKind::TryAgain, HISTORY));
        for (kind, message) in [
            (
                ErrorKind::Busy,
                "Resource busy: Recovery already in progress",
            ),
            (ErrorKind::TryAgain, "Operation failed. Try again.: "),
            (
                ErrorKind::TryAgain,
                "Operation failed. Try again.: key+seq exists",
            ),
            (ErrorKind::IOError, "IO error: x"),
            (ErrorKind::Corruption, "Corruption: x"),
            (ErrorKind::Incomplete, "Result incomplete: Write stall"),
            (ErrorKind::TimedOut, "Operation timed out: "),
            (ErrorKind::Aborted, "Operation aborted: "),
            (ErrorKind::ShutdownInProgress, "Shutdown in progress: "),
        ] {
            assert!(!refused_in_validation(&kind, message), "{message}");
        }
    }
}
