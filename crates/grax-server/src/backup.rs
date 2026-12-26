//! A backup under the configured root, named by a label: which labels are taken, what the caller
//! is told, and the run itself, made on the operator's thread.

use std::fmt;
use std::path::Path;

use grax::{BackupLimits, BackupReport, CancellationToken, Database};
use grax_core::ErrorCode;
use grax_storage::StorageError;

use crate::operator::{OperationOutcome, Unstarted};

const MAX_LABEL: usize = 64;

/// What the caller of a backup is sent: nothing in it if the backup panicked.
pub(crate) type Backed = Option<Result<BackupReport, BackupError>>;

/// Why [`ExecutionService::backup`](crate::ExecutionService::backup) gave no report.
///
/// No message of this type holds a path. [`BackupError::Failed`] keeps the error underneath,
/// whose own message and `Debug` form do.
#[derive(Debug)]
#[non_exhaustive]
pub enum BackupError {
    /// The service was started with [`ExecutionService::start`](crate::ExecutionService::start),
    /// which runs no operations.
    NotHosted,
    /// The service was given no directory for backups.
    NoBackupRoot,
    /// The label is not 1 to 64 of the ASCII letters and digits, `.`, `_` and `-`, or starts with
    /// a dot, or contains `..`.
    InvalidLabel,
    /// Something is already there under that label, a link included. It was left as it was.
    DestinationExists,
    /// The service no longer admits work.
    ShuttingDown,
    /// Another operation is running.
    AlreadyRunning,
    /// No thread or work id was left to run it on.
    NotStarted,
    /// The backup panicked. A panic inside storage can leave a `.grax-copy-dir-*` directory beside
    /// the destination or, after the rename, a complete destination, and neither the caller nor
    /// the log is told of it.
    Panicked,
    /// Shutdown cancelled it, or had sealed the database. No backup was made.
    Cancelled,
    /// It did not finish within storage's time limits. No backup was made.
    LimitReached,
    /// Storage refused or failed it for another reason. The error may name a directory that was
    /// kept and has to be removed by hand.
    Failed(grax::Error),
}

impl fmt::Display for BackupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NotHosted => "this service runs no operations",
            Self::NoBackupRoot => "no directory is configured for backups",
            Self::InvalidLabel => "the backup label is not valid",
            Self::DestinationExists => "something already exists under that label",
            Self::ShuttingDown => "the service is shutting down",
            Self::AlreadyRunning => "another operation is running",
            Self::NotStarted => "the operation could not be started",
            Self::Panicked => "the operation panicked",
            Self::Cancelled => "the backup was cancelled",
            Self::LimitReached => "the backup reached its time limit",
            Self::Failed(_) => "the backup failed",
        })
    }
}

impl std::error::Error for BackupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Failed(error) => Some(error),
            _ => None,
        }
    }
}

impl From<Unstarted> for BackupError {
    fn from(unstarted: Unstarted) -> Self {
        match unstarted {
            Unstarted::ShuttingDown => Self::ShuttingDown,
            Unstarted::AlreadyRunning => Self::AlreadyRunning,
            Unstarted::NotStarted => Self::NotStarted,
        }
    }
}

/// The code of the error a backup ended with, if it ended with one of storage's.
pub(crate) fn code(backed: &Result<BackupReport, BackupError>) -> Option<ErrorCode> {
    match backed {
        Err(BackupError::LimitReached) => Some(StorageError::DeadlineExceeded.code()),
        Err(BackupError::Failed(error)) => Some(error.code()),
        _ => None,
    }
}

/// Whether `label` names one new entry of the backup root, and nothing else. A leading dot is
/// refused, so that no label is `.`, `..` or the name of one of storage's staging directories.
pub(crate) fn valid_label(label: &str) -> bool {
    (1..=MAX_LABEL).contains(&label.len())
        && !label.starts_with('.')
        && !label.contains("..")
        && label
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
}

/// Back `database` up into `destination`, unless something is there.
pub(crate) fn run(
    database: &Database,
    destination: &Path,
    limits: BackupLimits,
    stop: &CancellationToken,
) -> (Result<BackupReport, BackupError>, OperationOutcome) {
    // Storage refuses such a destination too, but without a type to tell it by. A link is
    // something there, wherever it leads; any other failure to look is left for storage to judge.
    if std::fs::symlink_metadata(destination).is_ok() {
        return (
            Err(BackupError::DestinationExists),
            OperationOutcome::Refused,
        );
    }
    match database.backup_with_cancel(destination, limits, stop) {
        Ok(report) => (Ok(report), OperationOutcome::Completed),
        Err(grax::Error::Storage(StorageError::Cancelled)) => {
            (Err(BackupError::Cancelled), OperationOutcome::Stopped)
        }
        Err(grax::Error::Storage(StorageError::DeadlineExceeded)) => {
            (Err(BackupError::LimitReached), OperationOutcome::Refused)
        }
        Err(error) => (Err(BackupError::Failed(error)), OperationOutcome::Refused),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_label_is_a_short_plain_name() {
        let longest = "a".repeat(MAX_LABEL);
        for label in ["a", "A1", "a.b", "-x", "_", "a.", longest.as_str()] {
            assert!(valid_label(label), "{label:?}");
        }
        let too_long = "a".repeat(MAX_LABEL + 1);
        for label in [
            "",
            too_long.as_str(),
            ".",
            "..",
            ".x",
            "a..b",
            "a/b",
            "a\\b",
            "/a",
            "a b",
            "a\0",
            "a\n",
            "é",
        ] {
            assert!(!valid_label(label), "{label:?}");
        }
    }
}
