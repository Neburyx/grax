//! Manual maintenance: the bound a run is given and the typed reasons it is refused.

use std::fmt;
use std::time::Duration;

use crate::{
    kv::lifecycle::{MaintenanceOutcome, MeasurementAvailability},
    StorageError,
};

/// What a maintenance run may take.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MaintenanceLimits {
    /// How long the run may wait, counted from its entry, for the write lane and then for the
    /// reads already open to end; both waits end at the one deadline. Zero means do not wait: the
    /// lane must be free, with nobody queued, and no read open, at that moment. A bound too large
    /// to add to the entry instant is no bound: the waits are then unlimited.
    pub drain_timeout: Duration,
}

impl Default for MaintenanceLimits {
    fn default() -> Self {
        Self {
            drain_timeout: Duration::from_secs(30),
        }
    }
}

/// One figure of a [`MaintenanceReport`]: its value in bytes, `Unavailable` when the backend
/// has no such figure (never a partial one), or the error that kept it from being read. A figure
/// that failed does not discard the run: the report still carries how the run ended.
pub type MaintenanceFigure = Result<MeasurementAvailability<u64>, StorageError>;

/// How a run ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MaintenanceEnd {
    /// Every family was flushed and compacted until a pass left the table files as it found them,
    /// or the pass limit was reached.
    Completed(MaintenanceOutcome),
}

/// Where a run can be stopped before it finishes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CancellationBoundary {
    /// Nowhere: once the run has begun it is not stopped part-way; it ends as a whole or fails.
    WholeRun,
}

/// What a run that was admitted and ran to its end reports. A run that was refused, or whose
/// flush or compaction failed, returns an error and no report.
///
/// The three byte figures are read after the run, while it still holds the write lane and reads
/// are still refused, so they describe the store the run left. Each is an engine estimate or a
/// file-system reading, not a measurement of the logical data, and none is comparable with the
/// stored-byte figure of the lifecycle measurements, which covers fewer families.
#[derive(Debug)]
#[non_exhaustive]
pub struct MaintenanceReport {
    pub end: MaintenanceEnd,
    /// From the instant the call began (the instant its deadline is counted from) until the run
    /// began: the wait for the write lane and for open reads to end, never the run itself.
    pub waited: Duration,
    /// From the same instant until the figures were read, so the wait, the run and the figures. It
    /// does not include handing the lane back.
    pub duration: Duration,
    /// The bytes a compaction could still give back: the engine's table-file bytes summed over
    /// every family, minus its estimate of live data summed over every family, clamped at zero once
    /// at the end.
    pub reclaimable_estimate: MaintenanceFigure,
    /// The engine's estimate of the bytes still waiting to be compacted, summed over every
    /// family. The run does not wait for them.
    pub pending_compaction: MaintenanceFigure,
    /// The bytes free to an unprivileged writer on the file system holding the store. `Unavailable`
    /// where the platform has no such reading. Informational: it never refuses a run.
    pub disk_headroom: MaintenanceFigure,
    pub cancellation: CancellationBoundary,
}

/// Why a run was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MaintenanceCause {
    #[error("another maintenance run is in progress")]
    AlreadyRunning,
    #[error("the write lane was not acquired within the bound")]
    WriterOutlivedBound,
    #[error("the write queue is full")]
    WriteQueueFull,
    /// A read was still open when the bound ended, or at once under a zero bound. A read that
    /// ended after the bound but before the run looked is refused too, with no read age.
    #[error("reads are open")]
    ReadsOpen,
}

/// An age a refusal observed, or the fact that it did not look.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Observed {
    Absent,
    Present(Duration),
    NotExamined,
}

impl From<Option<Duration>> for Observed {
    fn from(age: Option<Duration>) -> Self {
        age.map_or(Self::Absent, Self::Present)
    }
}

impl fmt::Display for Observed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Absent => f.write_str("none"),
            Self::Present(age) => write!(f, "{age:?}"),
            Self::NotExamined => f.write_str("not examined"),
        }
    }
}

/// A refusal, with the ages the decision saw. Each age is read when its own resource was
/// examined, so the two are not one joint snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "maintenance refused: {cause} (writer age: {writer_age}, oldest read age: {oldest_read_age})"
)]
pub struct MaintenanceBusy {
    pub cause: MaintenanceCause,
    /// How long the lane's holder had held it when the run gave up.
    pub writer_age: Observed,
    pub oldest_read_age: Observed,
}

/// Why `maintain_with` failed.
#[derive(Debug, thiserror::Error)]
pub enum MaintenanceError {
    #[error(transparent)]
    Busy(MaintenanceBusy),
    #[error(transparent)]
    Storage(StorageError),
}

impl From<MaintenanceError> for StorageError {
    fn from(error: MaintenanceError) -> Self {
        match error {
            MaintenanceError::Busy(busy) => StorageError::Busy {
                reason: busy.to_string(),
            },
            MaintenanceError::Storage(error) => error,
        }
    }
}
