//! Manual maintenance: the bound a run is given and the typed reasons it is refused.

use std::fmt;
use std::time::Duration;

use crate::StorageError;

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
