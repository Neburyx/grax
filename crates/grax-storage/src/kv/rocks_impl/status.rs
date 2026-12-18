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
}

impl Site {
    fn failure_text(self) -> &'static str {
        match self {
            Site::Commit => "storage commit failed",
            Site::InitCommit => "storage initialization commit failed",
        }
    }

    fn corruption_text(self) -> &'static str {
        match self {
            Site::Commit => "engine-reported corruption at commit",
            Site::InitCommit => "engine-reported corruption at initialization commit",
        }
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
        ErrorKind::Busy => StorageError::Busy {
            reason: "write conflict at commit".to_owned(),
        },
        ErrorKind::TryAgain => StorageError::Busy {
            reason: "write conflict at commit: not enough history to validate".to_owned(),
        },
        ErrorKind::Corruption => StorageError::Corrupt(site.corruption_text().to_owned()),
        ErrorKind::IOError if is_no_space(message) => StorageError::NoSpace,
        ErrorKind::Incomplete if is_stopped_by_no_space(message) => StorageError::WriteStopped,
        ErrorKind::IOError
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

    fn outcome(kind: ErrorKind, message: &str, site: Site) -> (&'static str, ErrorCode) {
        let error = classify(&kind, message, site);
        let name = match &error {
            StorageError::Busy { .. } => "Busy",
            StorageError::Corrupt(_) => "Corrupt",
            StorageError::NoSpace => "NoSpace",
            StorageError::WriteStopped => "WriteStopped",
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
        for site in SITES {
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
                assert_eq!(
                    outcome(ErrorKind::IOError, message, site),
                    ("Io", ErrorCode::IoError),
                    "{message}"
                );
            }
            assert_eq!(
                outcome(ErrorKind::Busy, "IO error: No space left on device", site),
                ("Busy", ErrorCode::Busy)
            );
        }
    }

    #[test]
    fn corruption_is_never_downgraded() {
        for site in SITES {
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
}
