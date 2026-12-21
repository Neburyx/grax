//! Observations of memory for a caller-driven conformance check.
//!
//! A [`ConformanceSample`] is one observation of the database (or, inside a close or reopen
//! window where no handle exists, of the governor alone) with an optional resident-size reading.
//!
//! Nothing here runs by itself: no thread, timer or process is started. Each sample reads its
//! figures one after another, not at one instant, so a report makes no snapshot claim and says
//! nothing about what happened between samples. Resident size is the measuring process's own; the
//! library reads it only on Linux, and a reading a caller supplies on another platform cannot be
//! verified. Resident size never enters [`crate::Database::memory_pressure`].

use crate::{
    Availability, Figure, MemoryAccounting, MemoryPressure, PressureThresholds, StorageError,
};
use grax_core::MemoryGovernor;

/// Why no resident size is read on this platform.
#[cfg(not(target_os = "linux"))]
const NO_SOURCE: &str = "no safe resident-size source on this platform";

/// A resident-size reading in bytes: read, or a typed gap or failure. It is the measuring
/// process's own; a reading a caller supplies cannot be verified by this library.
pub type ResidentSize = Figure<u64>;

/// The resident size of this process. On Linux it is the `VmRSS` line of `/proc/self/status`; on
/// every other platform it is a gap, never an estimate.
pub fn resident_size() -> ResidentSize {
    #[cfg(target_os = "linux")]
    {
        match std::fs::read_to_string("/proc/self/status") {
            Ok(text) => parse_resident_status(&text),
            Err(error) => Err(StorageError::Io(format!(
                "reading /proc/self/status: {error}"
            ))),
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok(Availability::NotExposed(NO_SOURCE))
    }
}

/// The `VmRSS` line of a `/proc/<pid>/status` text, in bytes (the file counts kibibytes).
#[cfg(any(target_os = "linux", test))]
pub(crate) fn parse_resident_status(text: &str) -> ResidentSize {
    let bad = |what: &str| Err(StorageError::Io(format!("resident size: {what}")));
    let Some(line) = text.lines().find_map(|line| line.strip_prefix("VmRSS:")) else {
        return bad("no VmRSS line");
    };
    let mut parts = line.split_whitespace();
    let (Some(number), Some("kB"), None) = (parts.next(), parts.next(), parts.next()) else {
        return bad("the VmRSS line is not a count of kB");
    };
    let Ok(kibibytes) = number.parse::<u64>() else {
        return bad("the VmRSS count is not a number");
    };
    match kibibytes.checked_mul(1024) {
        Some(bytes) => Ok(Availability::Available(bytes)),
        None => bad("the VmRSS count overflows"),
    }
}

/// A close or reopen, during which no database handle exists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LifecycleOperation {
    Close,
    Reopen,
}

/// Why a sample has no engine figures, and when each reason is valid.
#[derive(Debug)]
pub enum EngineAbsence {
    /// The engine read of a database that was live failed. It is never inapplicable: a series
    /// holding one is incomplete.
    Failed(StorageError),
    /// Taken inside the window of a close (`Close`) or of a reopen (`Reopen`), while no database
    /// handle exists, so only the governor and the resident size can be read. Not for a sample
    /// taken before the window opens or after it ends.
    Exclusive(LifecycleOperation),
    /// Taken after a close has completed and before any reopen has begun.
    Closed,
}

/// The engine part of a sample.
// Boxing the live figures would make every reader unwrap them; samples are few and short-lived.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
#[non_exhaustive]
pub enum EngineObservation {
    /// One accounting, and the pressure classified from that same accounting and the database's
    /// thresholds.
    Live {
        accounting: MemoryAccounting,
        pressure: MemoryPressure,
    },
    Failed(StorageError),
    Exclusive(LifecycleOperation),
    Closed,
}

/// The governor's figures. For a live sample they come from its accounting; otherwise from the
/// caller's governor. The ceiling is the governor's, which is `total_ceiling` for every ordinary
/// create and open.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GovernorFigures {
    pub ceiling: usize,
    pub in_use: usize,
}

/// One observation. It can only be built coherently: by [`crate::Database::conformance_sample`]
/// or [`ConformanceSample::without_engine`].
#[derive(Debug)]
pub struct ConformanceSample {
    label: String,
    engine: EngineObservation,
    governor: GovernorFigures,
    resident: ResidentSize,
    thresholds: Option<PressureThresholds>,
}

impl ConformanceSample {
    /// A sample with no engine figures, from the caller's own governor clone and resident
    /// reading. `resident` is a byte count for the measuring process's own PID; the library
    /// cannot verify where a caller-supplied reading came from. See [`EngineAbsence`] for when
    /// each absence is valid.
    pub fn without_engine(
        label: impl Into<String>,
        absence: EngineAbsence,
        governor: &MemoryGovernor,
        resident: ResidentSize,
    ) -> Self {
        let engine = match absence {
            EngineAbsence::Failed(error) => EngineObservation::Failed(error),
            EngineAbsence::Exclusive(operation) => EngineObservation::Exclusive(operation),
            EngineAbsence::Closed => EngineObservation::Closed,
        };
        ConformanceSample {
            label: label.into(),
            engine,
            governor: GovernorFigures {
                ceiling: governor.cap(),
                in_use: governor.in_use(),
            },
            resident,
            thresholds: None,
        }
    }

    pub(crate) fn live(
        label: String,
        accounting: MemoryAccounting,
        pressure: MemoryPressure,
        thresholds: PressureThresholds,
        resident: ResidentSize,
    ) -> Self {
        let governor = GovernorFigures {
            ceiling: accounting.governor_ceiling,
            in_use: accounting.governor_in_use,
        };
        ConformanceSample {
            label,
            engine: EngineObservation::Live {
                accounting,
                pressure,
            },
            governor,
            resident,
            thresholds: Some(thresholds),
        }
    }

    pub(crate) fn failed(
        label: String,
        error: StorageError,
        governor: GovernorFigures,
        thresholds: PressureThresholds,
        resident: ResidentSize,
    ) -> Self {
        ConformanceSample {
            label,
            engine: EngineObservation::Failed(error),
            governor,
            resident,
            thresholds: Some(thresholds),
        }
    }

    pub fn label(&self) -> &str {
        &self.label
    }
    pub fn engine(&self) -> &EngineObservation {
        &self.engine
    }
    pub fn governor(&self) -> GovernorFigures {
        self.governor
    }
    pub fn resident(&self) -> &ResidentSize {
        &self.resident
    }
    /// The thresholds the database was configured with; `None` for a sample with no database.
    pub fn thresholds(&self) -> Option<&PressureThresholds> {
        self.thresholds.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parsing_reads_kibibytes_into_bytes() {
        let text = "Name:\tgrax\nVmPeak:\t   9999 kB\nVmRSS:\t    1234 kB\nThreads:\t4\n";
        assert_eq!(
            parse_resident_status(text).unwrap(),
            Availability::Available(1234 * 1024)
        );
    }

    #[test]
    fn malformed_status_text_is_a_typed_failure() {
        for text in [
            "",
            "Name: grax\n",
            "VmRSS:\n",
            "VmRSS: 12\n",
            "VmRSS: 12 MB\n",
            "VmRSS: abc kB\n",
            "VmRSS: -5 kB\n",
            "VmRSS: 12 kB extra\n",
            "VmRSS: 18446744073709551615 kB\n",
        ] {
            assert!(
                matches!(parse_resident_status(text), Err(StorageError::Io(_))),
                "{text:?}"
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_resident_source_reads_this_process_on_linux() {
        assert!(matches!(resident_size(), Ok(Availability::Available(bytes)) if bytes > 0));
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn the_resident_source_is_a_typed_gap_off_linux() {
        assert!(matches!(
            resident_size(),
            Ok(Availability::NotExposed(NO_SOURCE))
        ));
    }

    /// A governor with a ceiling of 100 and 30 in use, held by the returned reservation.
    fn governor_with_figures() -> (MemoryGovernor, grax_core::Reservation) {
        let governor = MemoryGovernor::new(100);
        let held = governor
            .try_reserve(grax_core::MemoryOwner::Query, 30)
            .unwrap();
        (governor, held)
    }

    #[test]
    fn exclusive_close_is_built_from_a_governor_with_its_figures() {
        let (governor, _held) = governor_with_figures();
        let sample = ConformanceSample::without_engine(
            "synthetic",
            EngineAbsence::Exclusive(LifecycleOperation::Close),
            &governor,
            Ok(Availability::Available(1)),
        );
        assert!(matches!(
            sample.engine(),
            EngineObservation::Exclusive(LifecycleOperation::Close)
        ));
        assert_eq!(
            sample.governor(),
            GovernorFigures {
                ceiling: 100,
                in_use: 30
            }
        );
    }

    #[test]
    fn exclusive_reopen_is_built_from_a_governor_with_its_figures() {
        let (governor, _held) = governor_with_figures();
        let sample = ConformanceSample::without_engine(
            "synthetic",
            EngineAbsence::Exclusive(LifecycleOperation::Reopen),
            &governor,
            Ok(Availability::Available(1)),
        );
        assert!(matches!(
            sample.engine(),
            EngineObservation::Exclusive(LifecycleOperation::Reopen)
        ));
        assert_eq!(
            sample.governor(),
            GovernorFigures {
                ceiling: 100,
                in_use: 30
            }
        );
    }

    #[test]
    fn a_failed_observation_carries_its_error() {
        let (governor, _held) = governor_with_figures();
        let sample = ConformanceSample::without_engine(
            "synthetic",
            EngineAbsence::Failed(StorageError::Io("the read failed".into())),
            &governor,
            Ok(Availability::Available(1)),
        );
        match sample.engine() {
            EngineObservation::Failed(StorageError::Io(text)) => {
                assert_eq!(text, "the read failed")
            }
            other => panic!("expected the carried error, got {other:?}"),
        }
        assert_eq!(
            sample.governor(),
            GovernorFigures {
                ceiling: 100,
                in_use: 30
            }
        );
    }

    #[test]
    fn the_resident_size_alias_is_the_figure_the_sample_returns() {
        let reading: ResidentSize = Ok(Availability::Available(5));
        let sample = ConformanceSample::without_engine(
            "s",
            EngineAbsence::Closed,
            &MemoryGovernor::new(1),
            reading,
        );
        let back: &ResidentSize = sample.resident();
        assert!(matches!(back, Ok(Availability::Available(5))));
    }

    #[test]
    fn a_sample_without_an_engine_takes_its_figures_from_the_governor_alone() {
        let governor = MemoryGovernor::new(100);
        let held = governor
            .try_reserve(grax_core::MemoryOwner::Query, 30)
            .unwrap();
        let sample = ConformanceSample::without_engine(
            "closing",
            EngineAbsence::Exclusive(LifecycleOperation::Close),
            &governor,
            Ok(Availability::Available(7)),
        );
        assert_eq!(sample.label(), "closing");
        assert_eq!(
            sample.governor(),
            GovernorFigures {
                ceiling: 100,
                in_use: 30
            }
        );
        assert!(sample.thresholds().is_none());
        assert!(matches!(
            sample.engine(),
            EngineObservation::Exclusive(LifecycleOperation::Close)
        ));
        assert!(matches!(sample.resident(), Ok(Availability::Available(7))));
        drop(held);
        for (absence, ok) in [
            (EngineAbsence::Closed, true),
            (EngineAbsence::Failed(StorageError::Io("x".into())), false),
            (EngineAbsence::Exclusive(LifecycleOperation::Reopen), true),
        ] {
            let sample = ConformanceSample::without_engine(
                "s",
                absence,
                &governor,
                Ok(Availability::NotExposed("none")),
            );
            assert_eq!(sample.governor().in_use, 0);
            assert_eq!(!matches!(sample.engine(), EngineObservation::Failed(_)), ok);
        }
    }
}
