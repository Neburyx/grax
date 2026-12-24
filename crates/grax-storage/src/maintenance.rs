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
    /// How long the run may wait before it begins, counted from its entry: for the index
    /// scheduler's running tick to end, then for the write lane, then for the reads already open to
    /// end; all three waits end at the one deadline. Zero means do not wait: at that moment no tick
    /// may be running, the lane must be free, with nobody queued, and no read may be open. A bound
    /// too large to add to the entry instant is no bound: the waits are then unlimited.
    pub drain_timeout: Duration,
    /// How long the run itself may take, counted from the moment admission completed (so not
    /// from the call). `None` is no limit. The limit is checked before the run's first step and
    /// before every later one: a step that has begun is never stopped, so a run can overrun by one
    /// whole step, one family's flush or one family's compaction and its wait. A compaction step first
    /// flushes, atomically across every family holding unflushed rows, so it can write table files
    /// for families whose own steps come later. After a stop the
    /// run still compares the table files and, in a report, reads its figures; that cost is not
    /// bounded by the limit. A limit too large to add to the clock is no limit.
    pub run_limit: Option<Duration>,
}

impl Default for MaintenanceLimits {
    fn default() -> Self {
        Self {
            drain_timeout: Duration::from_secs(30),
            run_limit: None,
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
    /// The run limit ran out, or the call's token was cancelled, before the run was over. It never
    /// claims a fixed point.
    Stopped {
        /// The step that was not started.
        at: StoppedAt,
        /// Whether the table files changed between the start of the run and the stop; `false`
        /// with `at` at the first step means no step ran.
        files_changed: Result<bool, FilesChangedUnknown>,
    },
}

/// The kind of step a run stopped before.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MaintenanceStage {
    /// Writing one family's pending data to a table file.
    Flush,
    /// Compacting one family's whole range and waiting for the compaction.
    Compaction,
}

/// The step a stopped run did not start. Passes are numbered from 1. A stop names the pass in
/// which the failed check happened, so a stop between passes (the check before the next pass)
/// names that next pass, with the first family and [`MaintenanceStage::Flush`]. A limit that has
/// run out, or a token cancelled, by the time the run begins stops at pass 1, the first family and
/// `Flush`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoppedAt {
    pub pass: u32,
    /// The family's name in the store.
    pub family: &'static str,
    pub stage: MaintenanceStage,
}

/// A table-file listing the comparison needs failed, either the one taken before the run's first
/// step or the one taken after the stop, so whether the run changed the files is not known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FilesChangedUnknown;

/// Where a run can be stopped before it finishes. A run is only ever stopped between steps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CancellationBoundary {
    /// Before the run's first step and before every later one, never inside a step.
    BeforeEachStep,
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
    /// began: the waits for the index scheduler's running tick, for the write lane and for open
    /// reads to end, never the run itself.
    pub waited: Duration,
    /// From the same instant until the figures were read, so the wait, the run and the figures. It
    /// does not include handing the lane back. When the run was stopped, by its limit or its
    /// token, this still includes the table-file comparison that follows the stop and the reading
    /// of the figures. The run limit does not bound their cost, so it can exceed `waited` plus the
    /// limit by more than one step.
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
    #[error("the index scheduler did not pause within the bound")]
    SchedulerOutlivedBound,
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
