//! What an observed reopen reports: how long the native open attempt took, how many bytes of log
//! it had in front of it, and how both compare with a stated budget. The budget is reported and
//! never enforced: replay cannot be stopped once it has begun, and an open that is over budget has
//! still succeeded.

use std::fmt;
use std::time::Duration;

use crate::kv::lifecycle::MeasurementAvailability;
use crate::kv::owner::OpenObservation;
use crate::maintenance::MaintenanceFigure;
use crate::{RecoveryConfig, StorageError};

/// What a reopen is expected to stay within. Both values are reported against and never enforced.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveryBudget {
    /// How long the native open attempt may take. Default sixty seconds. A zero budget is always
    /// exceeded.
    pub max_elapsed: Duration,
    /// How many bytes of write-ahead log the open may have to replay. Default the log trigger of
    /// [`RecoveryConfig`] (512 MiB), the size at which the engine starts flushing on its own.
    pub max_log_bytes: u64,
}

impl RecoveryBudget {
    /// The default time budget, sixty seconds.
    pub const DEFAULT_MAX_ELAPSED: Duration = Duration::from_secs(60);
}

impl Default for RecoveryBudget {
    fn default() -> Self {
        Self {
            max_elapsed: Self::DEFAULT_MAX_ELAPSED,
            max_log_bytes: RecoveryConfig::DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
        }
    }
}

/// How a figure compares with its budget.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BudgetCheck {
    /// The figure is inside the budget.
    Within,
    /// The figure is past the budget. A time equal to its budget exceeds it; a byte count equal to
    /// its budget is still within it.
    Exceeded,
    /// The figure could not be read, so there is nothing to compare.
    Unavailable,
}

impl BudgetCheck {
    /// The time is within the budget only when it is strictly under it.
    pub(crate) fn of_elapsed(elapsed: Duration, budget: &RecoveryBudget) -> Self {
        if elapsed < budget.max_elapsed {
            Self::Within
        } else {
            Self::Exceeded
        }
    }

    /// The bytes are within the budget when they do not pass it.
    pub(crate) fn of_log_bytes(
        bytes: MeasurementAvailability<u64>,
        budget: &RecoveryBudget,
    ) -> Self {
        match bytes {
            MeasurementAvailability::Available(bytes) if bytes <= budget.max_log_bytes => {
                Self::Within
            }
            MeasurementAvailability::Available(_) => Self::Exceeded,
            MeasurementAvailability::Unavailable => Self::Unavailable,
        }
    }
}

/// What an observed open reports.
#[derive(Debug)]
#[non_exhaustive]
pub struct OpenReport {
    /// How long the native open attempt took, replay of the log included. It starts immediately
    /// before the native open attempt, which includes its directory recheck and the construction of
    /// its options, and ends when that attempt returns: the checks
    /// before it and the metadata validation after it are not in it.
    pub elapsed: Duration,
    /// `elapsed` against the budget.
    pub elapsed_check: BudgetCheck,
    /// The bytes of write-ahead-log files in the store directory just before the native open: an
    /// observation of the directory, and a proxy for what replay may have to read, not a measure of
    /// it. `Unavailable` when the directory could not be walked, which never changes the open.
    pub log_bytes_before_open: MeasurementAvailability<u64>,
    /// `log_bytes_before_open` against the budget.
    pub log_bytes_check: BudgetCheck,
    /// What replay actually read. The engine does not report it, so it is always `Unavailable`.
    pub replay_volume: MeasurementAvailability<u64>,
    /// The bytes free to an unprivileged writer on the file system holding the store, read after
    /// the open succeeded. Informational: it has no threshold and never refuses an open.
    pub disk_headroom: MaintenanceFigure,
    /// The budget the report was made against.
    pub budget: RecoveryBudget,
}

impl OpenReport {
    pub(crate) fn new(
        seen: &OpenObservation,
        disk_headroom: MaintenanceFigure,
        budget: RecoveryBudget,
    ) -> Self {
        let elapsed = seen.native_open.unwrap_or_default();
        OpenReport {
            elapsed,
            elapsed_check: BudgetCheck::of_elapsed(elapsed, &budget),
            log_bytes_before_open: seen.log_bytes,
            log_bytes_check: BudgetCheck::of_log_bytes(seen.log_bytes, &budget),
            replay_volume: MeasurementAvailability::Unavailable,
            disk_headroom,
            budget,
        }
    }
}

/// How far an open got when it failed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OpenPhase {
    /// Before the native open attempt began: configuration, admission (a store held elsewhere is
    /// `DatabaseBusy`), and the checks of the directory and its families.
    BeforeEngine,
    /// The native open attempt was made and failed. That includes a failure of the attempt's own
    /// directory recheck or option construction, before the engine is called, as well as the
    /// engine's open and its replay.
    EngineOpen,
    /// The native open attempt succeeded, and recovery had run, when a check of what it holds
    /// failed.
    AfterEngine,
}

/// An open that failed, with how far it got.
#[derive(Debug)]
pub struct OpenReportError {
    /// What went wrong, exactly as an ordinary open reports it.
    pub error: StorageError,
    /// How far the open got.
    pub phase: OpenPhase,
    /// How long the native open attempt took: `Some` only when it was made.
    pub elapsed: Option<Duration>,
    /// The budget the open was given.
    pub budget: RecoveryBudget,
}

impl OpenReportError {
    pub(crate) fn new(error: StorageError, seen: &OpenObservation, budget: RecoveryBudget) -> Self {
        let phase = match (seen.native_open, seen.engine_opened) {
            (None, _) => OpenPhase::BeforeEngine,
            (Some(_), false) => OpenPhase::EngineOpen,
            (Some(_), true) => OpenPhase::AfterEngine,
        };
        OpenReportError {
            error,
            phase,
            elapsed: seen.native_open,
            budget,
        }
    }

    /// The error an ordinary open would have returned.
    pub fn into_error(self) -> StorageError {
        self.error
    }
}

impl fmt::Display for OpenReportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "open failed ({:?}): {}", self.phase, self.error)
    }
}

impl std::error::Error for OpenReportError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_figure_is_compared_with_its_budget_and_an_unread_one_is_not_compared() {
        let budget = RecoveryBudget {
            max_elapsed: Duration::from_secs(2),
            max_log_bytes: 10,
        };
        let secs = Duration::from_secs;
        assert_eq!(
            BudgetCheck::of_elapsed(secs(1), &budget),
            BudgetCheck::Within
        );
        assert_eq!(
            BudgetCheck::of_elapsed(secs(2), &budget),
            BudgetCheck::Exceeded
        );
        let zero = RecoveryBudget {
            max_elapsed: Duration::ZERO,
            ..budget
        };
        assert_eq!(
            BudgetCheck::of_elapsed(Duration::ZERO, &zero),
            BudgetCheck::Exceeded
        );
        let bytes = MeasurementAvailability::Available;
        assert_eq!(
            BudgetCheck::of_log_bytes(bytes(10), &budget),
            BudgetCheck::Within
        );
        assert_eq!(
            BudgetCheck::of_log_bytes(bytes(11), &budget),
            BudgetCheck::Exceeded
        );
        assert_eq!(
            BudgetCheck::of_log_bytes(MeasurementAvailability::Unavailable, &budget),
            BudgetCheck::Unavailable
        );
        let defaults = RecoveryBudget::default();
        assert_eq!(defaults.max_elapsed, Duration::from_secs(60));
        assert_eq!(
            defaults.max_log_bytes,
            RecoveryConfig::DEFAULT_WAL_FLUSH_TRIGGER_BYTES
        );
    }

    #[test]
    fn the_phase_follows_what_the_open_observed() {
        let budget = RecoveryBudget::default();
        let mut seen = OpenObservation::new();
        let phase = |seen: &OpenObservation| {
            let error = OpenReportError::new(StorageError::Corrupt("x".to_owned()), seen, budget);
            (error.phase, error.elapsed.is_some())
        };
        assert_eq!(phase(&seen), (OpenPhase::BeforeEngine, false));
        seen.native_open = Some(Duration::from_millis(1));
        assert_eq!(phase(&seen), (OpenPhase::EngineOpen, true));
        seen.engine_opened = true;
        assert_eq!(phase(&seen), (OpenPhase::AfterEngine, true));
    }
}
