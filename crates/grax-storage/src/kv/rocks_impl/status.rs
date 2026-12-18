//! The one place an engine status becomes a storage error. The binding exposes only the status
//! kind and its text, and `rocksdb::Error` cannot be constructed outside the crate, so the rules
//! are a pure function over `(kind, message, site)` that tests drive directly.

use rocksdb::ErrorKind;

use crate::StorageError;

/// Where in the adapter the failing engine call sits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Site {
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
    /// The flush that starts a maintenance pass.
    Flush,
    /// The wait for a maintenance pass's compaction.
    Compact,
}

impl Site {
    fn failure_text(self) -> &'static str {
        match self {
            Site::Commit => "storage commit failed",
            Site::InitCommit => "storage initialization commit failed",
            Site::Write => "storage write failed",
            Site::Read => "storage read failed",
            Site::Measure => "storage measurement failed",
            Site::Flush => "storage flush failed",
            Site::Compact => "storage compaction failed",
        }
    }

    fn corruption_text(self) -> &'static str {
        match self {
            Site::Commit => "engine-reported corruption at commit",
            Site::InitCommit => "engine-reported corruption at initialization commit",
            Site::Write => "engine-reported corruption at write",
            Site::Read => "engine-reported corruption at read",
            Site::Measure => "engine-reported corruption at measurement",
            Site::Flush => "engine-reported corruption at flush",
            Site::Compact => "engine-reported corruption at compaction",
        }
    }

    /// The operation named by a background failure, for the two sites that run one.
    fn background_operation(self) -> Option<&'static str> {
        match self {
            Site::Flush => Some("flush"),
            Site::Compact => Some("compaction"),
            Site::Commit | Site::InitCommit | Site::Write | Site::Read | Site::Measure => None,
        }
    }

    /// Only the commit decides a conflict or a stopped write; a staged write cannot meet either.
    fn is_commit(self) -> bool {
        matches!(self, Site::Commit | Site::InitCommit)
    }
}

pub(super) fn engine_status(error: &rocksdb::Error, site: Site) -> StorageError {
    classify(&error.kind(), error.as_ref(), site)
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

pub(super) fn classify(kind: &ErrorKind, message: &str, site: Site) -> StorageError {
    match kind {
        ErrorKind::Busy if site.is_commit() => StorageError::Busy {
            reason: "write conflict at commit".to_owned(),
        },
        ErrorKind::TryAgain if site.is_commit() => StorageError::Busy {
            reason: "write conflict at commit: not enough history to validate".to_owned(),
        },
        ErrorKind::Corruption => StorageError::Corrupt(site.corruption_text().to_owned()),
        ErrorKind::IOError if is_no_space(message) => StorageError::NoSpace,
        ErrorKind::Incomplete if site.is_commit() && is_stopped_by_no_space(message) => {
            StorageError::WriteStopped
        }
        ErrorKind::IOError => match site.background_operation() {
            Some(operation) => StorageError::BackgroundFailure(operation),
            None => StorageError::Io(site.failure_text().to_owned()),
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
        | ErrorKind::Unknown => StorageError::Io(site.failure_text().to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use grax_core::ErrorCode;

    use super::*;

    const SENTINEL: &str = "SECRET-engine-detail-4c1f";
    const SITES: [Site; 2] = [Site::Commit, Site::InitCommit];
    const EVERY_SITE: [Site; 7] = [
        Site::Commit,
        Site::InitCommit,
        Site::Write,
        Site::Read,
        Site::Measure,
        Site::Flush,
        Site::Compact,
    ];

    fn outcome(kind: ErrorKind, message: &str, site: Site) -> (&'static str, ErrorCode) {
        let error = classify(&kind, message, site);
        let name = match &error {
            StorageError::Busy { .. } => "Busy",
            StorageError::Corrupt(_) => "Corrupt",
            StorageError::NoSpace => "NoSpace",
            StorageError::WriteStopped => "WriteStopped",
            StorageError::BackgroundFailure(_) => "BackgroundFailure",
            StorageError::Io(_) => "Io",
            other => panic!("unexpected classification {other:?}"),
        };
        (name, error.code())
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
    fn no_space_is_matched_at_the_subcode_position() {
        for site in EVERY_SITE {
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
                    Site::Flush | Site::Compact => "BackgroundFailure",
                    Site::Commit | Site::InitCommit | Site::Write | Site::Read | Site::Measure => {
                        "Io"
                    }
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
        for site in EVERY_SITE {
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
            Site::Flush,
            Site::Compact,
        ] {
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
    fn rows_with_io(io_variant: &'static str) -> [Row; 16] {
        use ErrorCode::{Corruption, IoError};
        [
            (ErrorKind::NotFound, "NotFound: ", "Io", IoError),
            (ErrorKind::Corruption, "Corruption: ", "Corrupt", Corruption),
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

    fn assert_every_kind(rows: &[Row; 16], sites: &[Site]) {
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
            &rows_with_io("Io"),
            &[Site::Write, Site::Read, Site::Measure],
        );
    }

    #[test]
    fn every_kind_at_flush_and_compact() {
        assert_every_kind(
            &rows_with_io("BackgroundFailure"),
            &[Site::Flush, Site::Compact],
        );
    }

    #[test]
    fn a_background_failure_names_its_operation_and_nothing_else() {
        for (site, operation) in [(Site::Flush, "flush"), (Site::Compact, "compaction")] {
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
}
