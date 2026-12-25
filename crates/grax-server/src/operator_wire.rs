//! What the two operator operations answer with, as the documents of `grax-wire`.
//!
//! Nothing here takes a message, a path or a label from what it converts.

use std::time::Duration;

use grax::{
    BackupReport, FilesChangedUnknown, MaintenanceBusy, MaintenanceCause, MaintenanceEnd,
    MaintenanceError, MaintenanceOutcome, MaintenanceReport,
};
use grax_core::ErrorCode;
use grax_storage::{MaintenanceFigure, MeasurementAvailability, Observed, StorageError};
use grax_wire::{
    WireBackupReport, WireBusyAges, WireCompactionEnd, WireCompactionReport, WireCompactionWork,
    WireFigure, WireFilesChanged, WireObservedAge, WireOperationRefusal,
};

use crate::{BackupError, CompactionError};

/// Whole milliseconds, cut, and at most the largest the wire holds.
fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// The cause of a failed reading is not sent.
fn figure(figure: &MaintenanceFigure) -> WireFigure {
    match figure {
        Ok(MeasurementAvailability::Available(bytes)) => WireFigure::Available { bytes: *bytes },
        Ok(MeasurementAvailability::Unavailable) => WireFigure::Unavailable,
        Err(_) => WireFigure::Failed,
    }
}

fn files_changed_word(files_changed: Result<bool, FilesChangedUnknown>) -> WireFilesChanged {
    match files_changed {
        Ok(true) => WireFilesChanged::Yes,
        Ok(false) => WireFilesChanged::No,
        Err(_) => WireFilesChanged::Unknown,
    }
}

/// `report` as its document. Where a stopped run was stopped is not sent: only whether it had
/// changed any file.
pub fn compaction_document(report: &MaintenanceReport) -> WireCompactionReport {
    let run_end = match report.end {
        MaintenanceEnd::Completed(outcome) => WireCompactionEnd::Completed {
            work: match outcome {
                MaintenanceOutcome::WorkPerformed => WireCompactionWork::Performed,
                MaintenanceOutcome::AlreadyAtFixedPoint => WireCompactionWork::AlreadyCompact,
            },
        },
        MaintenanceEnd::Stopped { files_changed, .. } => WireCompactionEnd::Stopped {
            files_changed: files_changed_word(files_changed),
        },
        // An end this build does not know is sent as a stopped run, its changes unknown.
        _ => WireCompactionEnd::Stopped {
            files_changed: WireFilesChanged::Unknown,
        },
    };
    WireCompactionReport {
        run_end,
        waited_ms: millis(report.waited),
        duration_ms: millis(report.duration),
        reclaimable_figure: figure(&report.reclaimable_estimate),
        pending_figure: figure(&report.pending_compaction),
        headroom_figure: figure(&report.disk_headroom),
    }
}

/// `report` as its document. Its engine is not sent.
pub fn backup_document(report: &BackupReport) -> WireBackupReport {
    WireBackupReport {
        database_id: report.database_id,
        commit_seq: report.commit_seq,
        store_schema: report.schema,
        size_bytes: report.size_bytes,
        files_linked: report.cost.files_linked,
        files_copied: report.cost.files_copied,
        new_table_file_observed: report.cost.new_level0_file_observed,
        elapsed_ms: millis(report.cost.elapsed),
        lane_held_ms: millis(report.cost.lane_held),
    }
}

fn failed(code: ErrorCode) -> WireOperationRefusal {
    WireOperationRefusal::Failed { code: code.into() }
}

fn age(observed: Observed) -> WireObservedAge {
    match observed {
        Observed::Absent => WireObservedAge::Absent,
        Observed::Present(age) => WireObservedAge::Present {
            age_ms: millis(age),
        },
        Observed::NotExamined => WireObservedAge::NotExamined,
    }
}

fn busy(busy: &MaintenanceBusy) -> WireOperationRefusal {
    let ages = WireBusyAges {
        writer_age: age(busy.writer_age),
        oldest_read_age: age(busy.oldest_read_age),
    };
    match busy.cause {
        MaintenanceCause::AlreadyRunning => WireOperationRefusal::AlreadyRunning,
        MaintenanceCause::SchedulerOutlivedBound => WireOperationRefusal::BusyScheduler(ages),
        MaintenanceCause::WriterOutlivedBound => WireOperationRefusal::BusyWriter(ages),
        MaintenanceCause::WriteQueueFull => WireOperationRefusal::WriteQueueFull(ages),
        MaintenanceCause::ReadsOpen => WireOperationRefusal::BusyReads(ages),
    }
}

impl From<&CompactionError> for WireOperationRefusal {
    fn from(error: &CompactionError) -> Self {
        match error {
            CompactionError::ShuttingDown => Self::ShuttingDown,
            CompactionError::AlreadyRunning => Self::AlreadyRunning,
            CompactionError::NotHosted
            | CompactionError::NotStarted
            | CompactionError::Panicked => failed(ErrorCode::InternalError),
            CompactionError::Refused(MaintenanceError::Busy(refused)) => busy(refused),
            CompactionError::Refused(MaintenanceError::Storage(error)) => match error {
                StorageError::Cancelled => Self::Cancelled,
                StorageError::DeadlineExceeded => Self::LimitReached,
                error => failed(error.code()),
            },
        }
    }
}

impl From<&BackupError> for WireOperationRefusal {
    fn from(error: &BackupError) -> Self {
        match error {
            BackupError::NoBackupRoot => Self::NotConfigured,
            BackupError::InvalidLabel => Self::InvalidLabel,
            BackupError::DestinationExists => Self::DestinationExists,
            BackupError::ShuttingDown => Self::ShuttingDown,
            BackupError::AlreadyRunning => Self::AlreadyRunning,
            BackupError::Cancelled => Self::Cancelled,
            BackupError::LimitReached => Self::LimitReached,
            BackupError::NotHosted | BackupError::NotStarted | BackupError::Panicked => {
                failed(ErrorCode::InternalError)
            }
            BackupError::Failed(error) => failed(error.code()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Values a run on a healthy disk does not give.
    #[test]
    fn a_reading_that_failed_or_was_not_made_is_sent_as_such() {
        for (changed, word) in [
            (Ok(true), WireFilesChanged::Yes),
            (Ok(false), WireFilesChanged::No),
            (Err(FilesChangedUnknown), WireFilesChanged::Unknown),
        ] {
            assert_eq!(files_changed_word(changed), word);
        }
        for (read, sent) in [
            (
                Ok(MeasurementAvailability::Available(7)),
                WireFigure::Available { bytes: 7 },
            ),
            (
                Ok(MeasurementAvailability::Unavailable),
                WireFigure::Unavailable,
            ),
            (Err(StorageError::Cancelled), WireFigure::Failed),
        ] {
            assert_eq!(figure(&read), sent);
        }
        assert_eq!(millis(Duration::from_micros(1999)), 1);
        assert_eq!(millis(Duration::MAX), u64::MAX);
    }
}
