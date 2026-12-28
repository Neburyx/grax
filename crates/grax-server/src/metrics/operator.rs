//! The counts of the operations a hosted service runs on its database, since the process started,
//! and their text.
//!
//! The counts have a lock of their own, under which nothing else is locked or waited for, so a
//! scrape never waits on an operation.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use grax::{BackupReport, MaintenanceCause, MaintenanceEnd, MaintenanceError, MaintenanceReport};
use grax_storage::StorageError;

use super::registry::{header, sample};
use crate::backup::BackupError;
use crate::operator::OperationKind;

const STARTED: &str = "store_operator_started_total";
const REQUESTS: &str = "store_operator_requests_total";
const LAST_DURATION: &str = "store_operator_last_duration_seconds";
const IN_PROGRESS: &str = "store_operator_in_progress";
pub(super) const NAMES: [&str; 4] = [STARTED, REQUESTS, LAST_DURATION, IN_PROGRESS];

const KINDS: [OperationKind; 2] = [OperationKind::Compaction, OperationKind::Backup];

/// How a request for an operation was answered, or its run ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestOutcome {
    Succeeded,
    Busy,
    Cancelled,
    Failed,
    Refused,
}

impl RequestOutcome {
    const ALL: [Self; 5] = [
        Self::Succeeded,
        Self::Busy,
        Self::Cancelled,
        Self::Failed,
        Self::Refused,
    ];

    /// As the metrics and the log name it.
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Busy => "busy",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
            Self::Refused => "refused",
        }
    }

    pub(crate) fn of_compaction(ran: &Result<MaintenanceReport, MaintenanceError>) -> Self {
        match ran {
            Ok(report) => match report.end {
                MaintenanceEnd::Completed(_) => Self::Succeeded,
                _ => Self::Cancelled,
            },
            // Answered `already_running`, as a request the server turns away itself is.
            Err(MaintenanceError::Busy(busy)) if busy.cause == MaintenanceCause::AlreadyRunning => {
                Self::Refused
            }
            Err(
                MaintenanceError::Busy(_) | MaintenanceError::Storage(StorageError::Busy { .. }),
            ) => Self::Busy,
            Err(MaintenanceError::Storage(StorageError::Cancelled)) => Self::Cancelled,
            Err(_) => Self::Failed,
        }
    }

    /// What the run of a backup gave. The refusals made before a run are not its to give, apart
    /// from a destination that exists, which is found on the operation's thread.
    pub(crate) fn of_backup(backed: &Result<BackupReport, BackupError>) -> Self {
        match backed {
            Ok(_) => Self::Succeeded,
            Err(BackupError::Cancelled) => Self::Cancelled,
            Err(BackupError::DestinationExists) => Self::Refused,
            Err(BackupError::Failed(grax::Error::Storage(StorageError::Busy { .. }))) => Self::Busy,
            Err(_) => Self::Failed,
        }
    }
}

/// The counts of one kind of operation.
#[derive(Clone, Copy, Default)]
struct Counts {
    started: u64,
    /// In the order of [`RequestOutcome::ALL`].
    requests: [u64; RequestOutcome::ALL.len()],
    last_duration: Option<Duration>,
    in_progress: bool,
}

/// The counts of each kind, in the order of [`KINDS`].
#[derive(Default)]
pub(crate) struct OperatorMetrics {
    counts: Mutex<[Counts; KINDS.len()]>,
}

impl OperatorMetrics {
    fn counts(&self) -> MutexGuard<'_, [Counts; KINDS.len()]> {
        self.counts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn of<T>(&self, kind: OperationKind, change: impl FnOnce(&mut Counts) -> T) -> T {
        let place = match kind {
            OperationKind::Compaction => 0,
            OperationKind::Backup => 1,
        };
        change(&mut self.counts()[place])
    }

    /// Holds the counts still, so that whatever records waits.
    #[cfg(test)]
    pub(crate) fn hold(&self) -> impl Drop + '_ {
        self.counts()
    }

    /// An operation took the slot and has its thread.
    pub(crate) fn started(&self, kind: OperationKind) {
        self.of(kind, |counts| {
            counts.started += 1;
            counts.in_progress = true;
        });
    }

    /// A run ended, `duration` after it took the slot.
    pub(crate) fn ended(&self, kind: OperationKind, outcome: RequestOutcome, duration: Duration) {
        self.of(kind, |counts| {
            counts.requests[outcome as usize] += 1;
            counts.last_duration = Some(duration);
            counts.in_progress = false;
        });
    }

    /// A request was answered without a run.
    pub(crate) fn refused(&self, kind: OperationKind) {
        self.of(kind, |counts| {
            counts.requests[RequestOutcome::Refused as usize] += 1;
        });
    }

    /// Appends the operation families.
    pub(crate) fn write(&self, out: &mut String) {
        // Copied out, so the lock is not held while formatting.
        let counts = *self.counts();
        let each = || KINDS.into_iter().map(OperationKind::name).zip(&counts);

        header(
            out,
            STARTED,
            "counter",
            "Operations that took the slot and got a thread, since the process started.",
        );
        for (operation, counts) in each() {
            sample(out, STARTED, &[("operation", operation)], counts.started);
        }
        header(
            out,
            REQUESTS,
            "counter",
            "Requests for an operation by outcome, each counted once, when it is answered or its \
             run ends, since the process started. A request turned away before it reaches the \
             service is not counted.",
        );
        for (operation, counts) in each() {
            for (outcome, count) in RequestOutcome::ALL.into_iter().zip(counts.requests) {
                let labels = [("operation", operation), ("outcome", outcome.label())];
                sample(out, REQUESTS, &labels, count);
            }
        }
        header(
            out,
            LAST_DURATION,
            "gauge",
            "Seconds the last run held the slot, its waits included. None before a run ends.",
        );
        for (operation, counts) in each() {
            if let Some(duration) = counts.last_duration {
                let seconds = format!("{:.3}", duration.as_secs_f64());
                sample(out, LAST_DURATION, &[("operation", operation)], seconds);
            }
        }
        header(out, IN_PROGRESS, "gauge", "1 while the operation runs.");
        for (operation, counts) in each() {
            let running = u64::from(counts.in_progress);
            sample(out, IN_PROGRESS, &[("operation", operation)], running);
        }
    }
}
