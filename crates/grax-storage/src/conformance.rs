//! A caller-driven check of whether a series of memory observations stayed inside the bounds.
//!
//! A [`ConformanceSample`] is one observation of the database (or, inside a close or reopen
//! window where no handle exists, of the governor alone) with an optional resident-size reading.
//! [`assess`] compares a series of them against the bounds and reports `Conforms`, `Drift`,
//! `Incomplete` or `Defect`, always with every finding listed.
//!
//! Nothing here runs by itself: no thread, timer or process is started. Each sample reads its
//! figures one after another, not at one instant, so a report makes no snapshot claim and says
//! nothing about what happened between samples. Resident size is the measuring process's own; the
//! library reads it only on Linux, and a reading a caller supplies on another platform cannot be
//! verified. Resident size never enters [`crate::Database::memory_pressure`].

use crate::{
    Availability, Figure, MemoryAccounting, MemoryClass, MemoryPressure, PressureKind,
    PressureSignal, PressureState, PressureThresholds, StorageError,
};
use grax_core::MemoryGovernor;

/// Why no resident size is read on this platform.
#[cfg(not(target_os = "linux"))]
const NO_SOURCE: &str = "no safe resident-size source on this platform";

/// What a report does not cover.
const NOT_COVERED: &[&str] = &[
    "native allocations beyond what the engine exposes (no floor is derived)",
    "compaction and iterator memory",
    "engine figures inside an exclusive close or reopen window, where only the governor and the resident size can be read",
    "anything between samples",
    "a consistent snapshot: each sample reads its figures one after another",
];

/// A resident-size reading in bytes: read, or a typed gap or failure. It is the measuring
/// process's own; a reading a caller supplies cannot be verified by this library.
pub type ResidentSize = Figure<u64>;

/// The resident size of this process. On Linux it is the `VmRSS` line of `/proc/self/status`; on
/// every other platform it is a gap, never an estimate.
pub fn resident_size() -> ResidentSize {
    #[cfg(target_os = "linux")]
    {
        parse_resident_status(&read_status()?)
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok(Availability::NotExposed(NO_SOURCE))
    }
}

#[cfg(target_os = "linux")]
fn read_status() -> Result<String, StorageError> {
    std::fs::read_to_string("/proc/self/status")
        .map_err(|error| StorageError::Io(format!("reading /proc/self/status: {error}")))
}

/// The `VmRSS` line of a `/proc/<pid>/status` text, in bytes.
#[cfg(any(target_os = "linux", test))]
pub(crate) fn parse_resident_status(text: &str) -> ResidentSize {
    parse_status_size(text, "VmRSS", "resident size")
}

/// The `field` line of a `/proc/<pid>/status` text, in bytes (the file counts kibibytes).
#[cfg(any(target_os = "linux", test))]
fn parse_status_size(text: &str, field: &str, figure: &str) -> ResidentSize {
    let bad = |what: String| Err(StorageError::Io(format!("{figure}: {what}")));
    let Some(line) = text
        .lines()
        .find_map(|line| line.strip_prefix(field)?.strip_prefix(':'))
    else {
        return bad(format!("no {field} line"));
    };
    let mut parts = line.split_whitespace();
    let (Some(number), Some("kB"), None) = (parts.next(), parts.next(), parts.next()) else {
        return bad(format!("the {field} line is not a count of kB"));
    };
    let Ok(kibibytes) = number.parse::<u64>() else {
        return bad(format!("the {field} count is not a number"));
    };
    match kibibytes.checked_mul(1024) {
        Some(bytes) => Ok(Availability::Available(bytes)),
        None => bad(format!("the {field} count overflows")),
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
    /// The largest resident size this process has had. On Linux it is the `VmHWM` line of
    /// `/proc/self/status`; on every other platform it is a gap, never an estimate. It is read
    /// when called and is not part of a sample.
    pub fn peak_resident_size() -> ResidentSize {
        #[cfg(target_os = "linux")]
        {
            parse_status_size(&read_status()?, "VmHWM", "peak resident size")
        }
        #[cfg(not(target_os = "linux"))]
        {
            Ok(Availability::NotExposed(NO_SOURCE))
        }
    }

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

/// Series-wide settings.
#[derive(Debug)]
pub struct AssessOptions {
    /// The resident size read by the caller before the first open, in the same process.
    pub baseline_resident: ResidentSize,
    /// Whether a missing resident reading (or an unavailable baseline) makes the verdict
    /// `Incomplete`. An available reading contributes its drift either way.
    pub require_resident: bool,
}

/// The outcome of a check, lowest to highest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Verdict {
    /// Every required row was read and within its bound, and nothing else was found.
    Conforms,
    /// A soft bound was exceeded. A measured-soft ceiling is a drift statement, not a failure.
    Drift,
    /// Something required could not be read or applied.
    Incomplete,
    /// A hard bound was exceeded, or a signal was missing or wrong.
    Defect,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Row {
    CacheUsage,
    PinnedUsage,
    WriteBufferUsage,
    GovernedUsage,
    ResidentSize,
    ResidentGrowth,
    /// Informational: the write-buffer manager's reported overshoot.
    WriteBufferOvershoot,
    /// Informational: the cache capacity the engine reports.
    CacheCapacity,
    TableReaders,
    MemtableActive,
    MemtableUnflushed,
    MemtableRetained,
    BlockOnlyUsage,
    CompactionMemory,
    IteratorMemory,
    /// All engine rows of a sample taken where no handle exists.
    Engine,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowOutcome {
    /// Within the bound, with what was compared.
    WithinBound { observed: u64, bound: u64 },
    /// Over a soft bound by `excess`.
    Drift {
        observed: u64,
        bound: u64,
        excess: u64,
    },
    /// Over a hard bound by `excess`.
    Defect {
        observed: u64,
        bound: u64,
        excess: u64,
    },
    /// The resident size is below its baseline: growth is zero and is not drift.
    BelowBaseline { resident: u64, baseline: u64 },
    /// An informational figure.
    Reading(u64),
    /// A figure the engine does not expose: expected, never a failure.
    Gap(&'static str),
    /// A figure that could not be read; never counted as within its bound.
    Unread(String),
    /// A lifecycle window with no engine to read.
    Inapplicable,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowResult {
    /// The index in the series.
    pub sample: usize,
    pub row: Row,
    pub outcome: RowOutcome,
}

/// How a carried classification differs from the one recomputed from its accounting.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Mismatch {
    /// A signal that should not be there, or is there twice.
    ExtraSignal(PressureKind),
    WrongPayload {
        expected: PressureSignal,
        carried: PressureSignal,
    },
    WrongState {
        expected: PressureState,
        carried: PressureState,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FindingKind {
    /// A signal the accounting calls for is missing. A defect.
    Unsignalled(PressureKind),
    /// A defect.
    ClassificationMismatch(Mismatch),
    /// A figure of a live sample could not be read. Incomplete.
    UnverifiedFigure {
        figure: &'static str,
        reason: String,
    },
    /// The engine read of a sample failed. Incomplete.
    EngineReadFailed(String),
    /// A required resident figure is missing. Incomplete.
    ResidentMissing(&'static str),
    /// No sample of the series had live engine figures. Incomplete.
    NoLiveSample,
    /// Incomplete.
    EmptySeries,
}

impl FindingKind {
    fn verdict(&self) -> Verdict {
        match self {
            FindingKind::Unsignalled(_) | FindingKind::ClassificationMismatch(_) => Verdict::Defect,
            _ => Verdict::Incomplete,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Finding {
    /// The index in the series, or `None` for a finding about the series.
    pub sample: Option<usize>,
    pub kind: FindingKind,
}

/// The seven memory classes of one live sample, with their bounds, use, context figures and
/// the notes on what overlaps and what is missing. Context only: no verdict reads them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SampleClasses {
    /// The index in the series.
    pub sample: usize,
    pub classes: Vec<MemoryClass>,
}

/// The result of [`assess`]: the highest verdict and every row and finding behind it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConformanceReport {
    pub verdict: Verdict,
    pub labels: Vec<String>,
    /// The resident size read before the first open, or why it is unavailable.
    pub baseline_resident: Result<u64, String>,
    pub rows: Vec<RowResult>,
    /// The class rows of every live sample, as read.
    pub classes: Vec<SampleClasses>,
    pub findings: Vec<Finding>,
    /// What this check does not show.
    pub not_covered: &'static [&'static str],
}

/// The signals an accounting calls for, by this module's own comparison: exact in `u128`, the
/// governed one at equality and the others only above.
fn expected_signals(t: &PressureThresholds, a: &MemoryAccounting) -> Vec<PressureSignal> {
    let e = &a.engine;
    let cache = e.shared_cache.configured_capacity;
    [
        (
            PressureKind::GovernedUsage,
            a.governor_in_use,
            a.governor_ceiling,
            t.governed_percent,
        ),
        (
            PressureKind::WriteBufferUsage,
            e.write_buffers.usage,
            e.write_buffers.configured_limit,
            t.write_buffer_percent_of_limit,
        ),
        (
            PressureKind::CacheUsage,
            e.shared_cache.usage,
            cache,
            t.cache_percent_of_capacity,
        ),
        (
            PressureKind::PinnedUsage,
            e.shared_cache.pinned_usage,
            cache,
            t.pinned_percent_of_capacity,
        ),
    ]
    .into_iter()
    .filter(|&(kind, observed, bound, percent)| {
        let (left, right) = (observed as u128 * 100, bound as u128 * u128::from(percent));
        if kind == PressureKind::GovernedUsage {
            left >= right
        } else {
            left > right
        }
    })
    .map(
        |(kind, observed, bound, threshold_percent)| PressureSignal {
            kind,
            observed,
            bound,
            threshold_percent,
        },
    )
    .collect()
}

/// Checks the carried classification against the one the accounting calls for.
fn check_signals(
    expected: &[PressureSignal],
    carried: &MemoryPressure,
    mut report: impl FnMut(FindingKind),
) {
    for want in expected {
        let found: Vec<_> = carried
            .signals
            .iter()
            .filter(|s| s.kind == want.kind)
            .collect();
        let Some((first, rest)) = found.split_first() else {
            report(FindingKind::Unsignalled(want.kind));
            continue;
        };
        if *first != want {
            report(FindingKind::ClassificationMismatch(
                Mismatch::WrongPayload {
                    expected: *want,
                    carried: **first,
                },
            ));
        }
        for _ in rest {
            report(FindingKind::ClassificationMismatch(Mismatch::ExtraSignal(
                want.kind,
            )));
        }
    }
    for got in &carried.signals {
        if !expected.iter().any(|want| want.kind == got.kind) {
            report(FindingKind::ClassificationMismatch(Mismatch::ExtraSignal(
                got.kind,
            )));
        }
    }
    let state = if expected.is_empty() {
        PressureState::Normal
    } else {
        PressureState::Pressure
    };
    if carried.state != state {
        report(FindingKind::ClassificationMismatch(Mismatch::WrongState {
            expected: state,
            carried: carried.state,
        }));
    }
}

/// One comparison against a bound; `hard` makes an excess a defect instead of drift.
fn compare(observed: u64, bound: u64, hard: bool) -> RowOutcome {
    let excess = observed.saturating_sub(bound);
    match (observed <= bound, hard) {
        (true, _) => RowOutcome::WithinBound { observed, bound },
        (false, true) => RowOutcome::Defect {
            observed,
            bound,
            excess,
        },
        (false, false) => RowOutcome::Drift {
            observed,
            bound,
            excess,
        },
    }
}

/// A context figure as a row: its value, its gap reason or why it was not read.
fn reading<T: Copy>(
    figure: &Result<Availability<T>, StorageError>,
    to: fn(T) -> u64,
) -> RowOutcome {
    match figure {
        Ok(Availability::Available(value)) => RowOutcome::Reading(to(*value)),
        Ok(Availability::NotExposed(reason)) => RowOutcome::Gap(reason),
        Err(error) => RowOutcome::Unread(error.to_string()),
    }
}

/// Assesses a series of samples. Pure: it reads nothing. The verdict covers the listed samples
/// and the rows they allow, nothing between them and nothing about any other configuration.
pub fn assess(options: &AssessOptions, samples: &[ConformanceSample]) -> ConformanceReport {
    let mut rows = Vec::new();
    let mut findings = Vec::new();
    let mut classes = Vec::new();
    if samples.is_empty() {
        findings.push(Finding {
            sample: None,
            kind: FindingKind::EmptySeries,
        });
    } else if !samples
        .iter()
        .any(|s| matches!(s.engine, EngineObservation::Live { .. }))
    {
        findings.push(Finding {
            sample: None,
            kind: FindingKind::NoLiveSample,
        });
    }
    let baseline = match &options.baseline_resident {
        Ok(Availability::Available(bytes)) => Ok(*bytes),
        Ok(Availability::NotExposed(reason)) => Err((*reason).to_owned()),
        Err(error) => Err(error.to_string()),
    };
    for (sample, s) in samples.iter().enumerate() {
        let mut row = |row: Row, outcome: RowOutcome| {
            rows.push(RowResult {
                sample,
                row,
                outcome,
            })
        };
        let mut find = |kind: FindingKind| {
            findings.push(Finding {
                sample: Some(sample),
                kind,
            })
        };
        let ceiling = s.governor.ceiling as u64;
        row(
            Row::GovernedUsage,
            compare(s.governor.in_use as u64, ceiling, true),
        );
        match &s.engine {
            EngineObservation::Live {
                accounting,
                pressure,
            } => {
                classes.push(SampleClasses {
                    sample,
                    classes: accounting.classes.clone(),
                });
                let e = &accounting.engine;
                let cache = e.shared_cache.configured_capacity as u64;
                let limit = e.write_buffers.configured_limit as u64;
                row(
                    Row::CacheUsage,
                    compare(e.shared_cache.usage as u64, cache, false),
                );
                row(
                    Row::PinnedUsage,
                    compare(e.shared_cache.pinned_usage as u64, cache, false),
                );
                row(
                    Row::WriteBufferUsage,
                    compare(e.write_buffers.usage as u64, limit, false),
                );
                row(
                    Row::WriteBufferOvershoot,
                    RowOutcome::Reading(e.write_buffers.overshoot as u64),
                );
                let context = [
                    (
                        Row::CacheCapacity,
                        "cache_capacity",
                        reading(&e.cache_capacity, |v| v as u64),
                    ),
                    (
                        Row::TableReaders,
                        "table_readers",
                        reading(&e.table_readers, |v| v),
                    ),
                    (
                        Row::MemtableActive,
                        "memtable_active",
                        reading(&e.memtable_active, |v| v),
                    ),
                    (
                        Row::MemtableUnflushed,
                        "memtable_unflushed",
                        reading(&e.memtable_unflushed, |v| v),
                    ),
                    (
                        Row::MemtableRetained,
                        "memtable_retained",
                        reading(&e.memtable_retained, |v| v),
                    ),
                    (
                        Row::BlockOnlyUsage,
                        "block_only_usage",
                        reading(&e.block_only_usage, |v| v),
                    ),
                    (
                        Row::CompactionMemory,
                        "compaction_memory",
                        reading(&e.compaction_memory, |v| v),
                    ),
                    (
                        Row::IteratorMemory,
                        "iterator_memory",
                        reading(&e.iterator_memory, |v| v),
                    ),
                ];
                // One finding per figure that could not be read, from the accounting and from
                // the carried classification, each figure once.
                let mut unverified: Vec<(&'static str, String)> = Vec::new();
                for (name, text, outcome) in context {
                    if let RowOutcome::Unread(why) = &outcome {
                        unverified.push((text, why.clone()));
                    }
                    row(name, outcome);
                }
                for carried in &pressure.unverified {
                    if !unverified.iter().any(|(f, _)| *f == carried.figure) {
                        unverified.push((carried.figure, carried.reason.clone()));
                    }
                }
                for (figure, reason) in unverified {
                    find(FindingKind::UnverifiedFigure { figure, reason });
                }
                if let Some(thresholds) = &s.thresholds {
                    check_signals(
                        &expected_signals(thresholds, accounting),
                        pressure,
                        &mut find,
                    );
                }
            }
            EngineObservation::Failed(error) => {
                row(Row::Engine, RowOutcome::Unread(error.to_string()));
                find(FindingKind::EngineReadFailed(error.to_string()));
            }
            EngineObservation::Exclusive(_) | EngineObservation::Closed => {
                row(Row::Engine, RowOutcome::Inapplicable)
            }
        }
        let resident = match &s.resident {
            Ok(Availability::Available(bytes)) => Ok(*bytes),
            Ok(Availability::NotExposed(reason)) => Err((*reason).to_owned()),
            Err(error) => Err(error.to_string()),
        };
        let (size, growth) = match (&resident, &baseline) {
            (Ok(r), Ok(b)) => (
                compare(*r, ceiling, false),
                match r.checked_sub(*b) {
                    Some(growth) => compare(growth, ceiling, false),
                    None => RowOutcome::BelowBaseline {
                        resident: *r,
                        baseline: *b,
                    },
                },
            ),
            (Ok(r), Err(why)) => (
                compare(*r, ceiling, false),
                RowOutcome::Unread(format!("the baseline is unavailable: {why}")),
            ),
            (Err(why), _) => (
                RowOutcome::Unread(why.clone()),
                RowOutcome::Unread(format!("no resident reading: {why}")),
            ),
        };
        for (name, text, outcome) in [
            (Row::ResidentSize, "resident_size", size),
            (Row::ResidentGrowth, "resident_growth", growth),
        ] {
            if options.require_resident && matches!(outcome, RowOutcome::Unread(_)) {
                find(FindingKind::ResidentMissing(text));
            }
            row(name, outcome);
        }
    }
    let verdict = rows
        .iter()
        .map(|r| match r.outcome {
            RowOutcome::Drift { .. } => Verdict::Drift,
            RowOutcome::Defect { .. } => Verdict::Defect,
            _ => Verdict::Conforms,
        })
        .chain(findings.iter().map(|f| f.kind.verdict()))
        .max()
        .unwrap_or(Verdict::Conforms);
    ConformanceReport {
        verdict,
        labels: samples.iter().map(|s| s.label.clone()).collect(),
        baseline_resident: baseline,
        rows,
        classes,
        findings,
        not_covered: NOT_COVERED,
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

    #[test]
    fn the_peak_line_is_read_by_name_and_checked_like_the_current_one() {
        let parse = |text| parse_status_size(text, "VmHWM", "peak resident size");
        assert_eq!(
            parse("VmRSS:\t 10 kB\nVmHWM:\t    4321 kB\n").unwrap(),
            Availability::Available(4321 * 1024)
        );
        for text in ["VmRSS: 10 kB\n", "VmHWM: abc kB\n", "VmHWM: 12 MB\n"] {
            assert!(matches!(parse(text), Err(StorageError::Io(_))), "{text:?}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_peak_resident_size_outlives_a_freed_buffer_on_linux() {
        // Above glibc's largest mmap threshold, so dropping the buffer returns it to the kernel.
        const BUFFER: usize = 64 << 20;
        const MIB: u64 = 1 << 20;
        let read = |size: ResidentSize| match size {
            Ok(Availability::Available(bytes)) => bytes,
            other => panic!("no size: {other:?}"),
        };
        let before = read(resident_size());
        drop(std::hint::black_box(vec![1u8; BUFFER]));
        let after = read(resident_size());
        let peak = read(ConformanceSample::peak_resident_size());
        // The margins are below the buffer because the kernel's resident counters are approximate.
        assert!(peak >= before + 48 * MIB, "peak {peak}, before {before}");
        assert!(peak >= after + 32 * MIB, "peak {peak}, after {after}");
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
        assert!(matches!(
            ConformanceSample::peak_resident_size(),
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

    use crate::pressure::classify;
    use crate::pressure::tests::{quiet, CAPACITY, CEILING, LIMIT, T};
    use crate::Unverified;

    fn avail(value: u64) -> Figure<u64> {
        Ok(Availability::Available(value))
    }

    fn options(baseline: Figure<u64>, require_resident: bool) -> AssessOptions {
        AssessOptions {
            baseline_resident: baseline,
            require_resident,
        }
    }

    /// A live sample whose pressure is classified from its accounting, as a database makes it.
    fn live(accounting: MemoryAccounting, resident: Figure<u64>) -> ConformanceSample {
        let pressure = classify(&T, &accounting);
        ConformanceSample::live("s".into(), accounting, pressure, T, resident)
    }

    /// A live sample carrying whatever pressure the test says.
    fn carrying(accounting: MemoryAccounting, pressure: MemoryPressure) -> ConformanceSample {
        ConformanceSample::live("s".into(), accounting, pressure, T, avail(0))
    }

    fn no_resident() -> Figure<u64> {
        Ok(Availability::NotExposed("none"))
    }

    fn kinds(report: &ConformanceReport) -> Vec<FindingKind> {
        report.findings.iter().map(|f| f.kind.clone()).collect()
    }

    fn row(report: &ConformanceReport, wanted: Row) -> Vec<RowOutcome> {
        report
            .rows
            .iter()
            .filter(|r| r.row == wanted)
            .map(|r| r.outcome.clone())
            .collect()
    }

    fn lenient() -> AssessOptions {
        options(avail(0), false)
    }

    fn within(observed: usize, bound: usize) -> RowOutcome {
        RowOutcome::WithinBound {
            observed: observed as u64,
            bound: bound as u64,
        }
    }

    fn drift(observed: usize, bound: usize) -> RowOutcome {
        RowOutcome::Drift {
            observed: observed as u64,
            bound: bound as u64,
            excess: (observed - bound) as u64,
        }
    }

    fn unsignalled() -> MemoryPressure {
        MemoryPressure {
            state: PressureState::Pressure,
            signals: Vec::new(),
            unverified: Vec::new(),
        }
    }

    #[test]
    fn each_soft_row_carries_its_exact_values_within_and_over() {
        let mut a = quiet();
        a.engine.shared_cache.usage = CAPACITY;
        a.engine.shared_cache.pinned_usage = CAPACITY;
        a.engine.write_buffers.usage = LIMIT;
        let report = assess(&lenient(), &[live(a, no_resident())]);
        assert_eq!(row(&report, Row::CacheUsage), [within(CAPACITY, CAPACITY)]);
        assert_eq!(row(&report, Row::PinnedUsage), [within(CAPACITY, CAPACITY)]);
        assert_eq!(row(&report, Row::WriteBufferUsage), [within(LIMIT, LIMIT)]);
        assert_eq!(row(&report, Row::GovernedUsage), [within(0, CEILING)]);

        let mut a = quiet();
        a.engine.shared_cache.usage = CAPACITY + 3;
        a.engine.shared_cache.pinned_usage = CAPACITY + 5;
        a.engine.write_buffers.usage = LIMIT + 1;
        let report = assess(&lenient(), &[live(a, no_resident())]);
        assert_eq!(
            row(&report, Row::CacheUsage),
            [drift(CAPACITY + 3, CAPACITY)]
        );
        assert_eq!(
            row(&report, Row::PinnedUsage),
            [drift(CAPACITY + 5, CAPACITY)]
        );
        assert_eq!(
            row(&report, Row::WriteBufferUsage),
            [drift(LIMIT + 1, LIMIT)]
        );
        assert_eq!(report.verdict, Verdict::Drift);
        assert!(report.findings.is_empty(), "{:?}", report.findings);
    }

    #[test]
    fn a_quiet_series_conforms_and_the_report_shows_its_baseline_context_and_limits() {
        let report = assess(&options(avail(10), true), &[live(quiet(), avail(20))]);
        assert_eq!(report.verdict, Verdict::Conforms, "{report:?}");
        assert_eq!(report.baseline_resident, Ok(10));
        assert_eq!(row(&report, Row::ResidentSize), [within(20, CEILING)]);
        assert_eq!(row(&report, Row::ResidentGrowth), [within(10, CEILING)]);
        for (r, value) in [
            (Row::TableReaders, 0),
            (Row::MemtableActive, 0),
            (Row::MemtableUnflushed, 0),
            (Row::MemtableRetained, 0),
            (Row::WriteBufferOvershoot, 0),
            (Row::CacheCapacity, CAPACITY as u64),
        ] {
            assert_eq!(row(&report, r), [RowOutcome::Reading(value)], "{r:?}");
        }
        assert!(report
            .not_covered
            .iter()
            .any(|t| t.contains("exclusive close or reopen window")));
        assert!(report.not_covered.iter().any(|t| t.contains("snapshot")));
    }

    #[test]
    fn governed_excess_is_a_defect_for_a_live_and_a_non_live_sample() {
        let mut a = quiet();
        a.governor_in_use = CEILING + 3;
        let pressure = classify(&T, &a);
        let report = assess(&lenient(), &[carrying(a, pressure)]);
        assert_eq!(
            row(&report, Row::GovernedUsage),
            [RowOutcome::Defect {
                observed: CEILING as u64 + 3,
                bound: CEILING as u64,
                excess: 3
            }]
        );
        assert_eq!(report.verdict, Verdict::Defect);
        let mut closed = ConformanceSample::without_engine(
            "c",
            EngineAbsence::Closed,
            &MemoryGovernor::new(100),
            avail(0),
        );
        closed.governor.in_use = 101;
        assert_eq!(assess(&lenient(), &[closed]).verdict, Verdict::Defect);
    }

    #[test]
    fn the_two_resident_rows_follow_the_reading_the_baseline_and_the_requirement() {
        let c = CEILING as u64;
        let io = || Err(StorageError::Io("x".into()));
        let unread = |row: &[RowOutcome]| matches!(row, [RowOutcome::Unread(_)]);
        // (resident, baseline, require, size row, growth row, findings, verdict)
        struct Case(Figure<u64>, Figure<u64>, bool, Verdict, usize);
        let cases = [
            Case(avail(c + 7), avail(0), false, Verdict::Drift, 0),
            Case(avail(c + 50), avail(40), false, Verdict::Drift, 0),
            Case(avail(100), avail(500), true, Verdict::Conforms, 0),
            Case(avail(10), io(), false, Verdict::Conforms, 0),
            Case(avail(10), no_resident(), true, Verdict::Incomplete, 1),
            Case(no_resident(), avail(0), false, Verdict::Conforms, 0),
            Case(io(), avail(0), true, Verdict::Incomplete, 2),
            Case(avail(c + 1), io(), false, Verdict::Drift, 0),
        ];
        for (n, Case(resident, baseline, require, verdict, findings)) in
            cases.into_iter().enumerate()
        {
            let report = assess(&options(baseline, require), &[live(quiet(), resident)]);
            assert_eq!(report.verdict, verdict, "case {n}: {report:?}");
            assert_eq!(report.findings.len(), findings, "case {n}");
            // Both rows are always present.
            assert_eq!(row(&report, Row::ResidentSize).len(), 1, "case {n}");
            assert_eq!(row(&report, Row::ResidentGrowth).len(), 1, "case {n}");
        }
        let rows = |resident, baseline| {
            let report = assess(&options(baseline, true), &[live(quiet(), resident)]);
            (
                row(&report, Row::ResidentSize),
                row(&report, Row::ResidentGrowth),
                kinds(&report),
            )
        };
        // Absolute and growth are separate comparisons.
        let (size, growth, _) = rows(avail(c + 50), avail(40));
        assert_eq!(size, [drift(CEILING + 50, CEILING)]);
        assert_eq!(growth, [drift(CEILING + 10, CEILING)]);
        // Absolute resident over the ceiling while growth stays within it.
        let (size, growth, found) = rows(avail(c + 10), avail(c));
        assert_eq!(size, [drift(CEILING + 10, CEILING)]);
        assert_eq!(growth, [within(10, CEILING)]);
        assert!(found.is_empty());
        // Below the baseline: zero growth, no drift, and the values are kept.
        let (_, growth, _) = rows(avail(100), avail(500));
        assert_eq!(
            growth,
            [RowOutcome::BelowBaseline {
                resident: 100,
                baseline: 500
            }]
        );
        // An unavailable baseline leaves growth unread, and size is still compared.
        let (size, growth, found) = rows(avail(10), no_resident());
        assert_eq!(size, [within(10, CEILING)]);
        assert!(unread(&growth));
        assert_eq!(found, [FindingKind::ResidentMissing("resident_growth")]);
        // A missing reading leaves both unread, each its own finding when required.
        let (size, growth, found) = rows(no_resident(), avail(0));
        assert!(unread(&size) && unread(&growth));
        assert_eq!(
            found,
            [
                FindingKind::ResidentMissing("resident_size"),
                FindingKind::ResidentMissing("resident_growth")
            ]
        );
    }

    #[test]
    fn the_baseline_value_or_its_reason_is_kept_in_the_report() {
        let held = |baseline| {
            assess(&options(baseline, false), &[live(quiet(), avail(1))]).baseline_resident
        };
        assert_eq!(held(avail(9)), Ok(9));
        assert_eq!(held(no_resident()), Err("none".to_owned()));
        assert!(
            matches!(held(Err(StorageError::Io("boom".into()))), Err(text) if text.contains("boom"))
        );
    }

    /// Accounting that calls for exactly one kind of signal, at its threshold or one over.
    fn calls_for(kind: PressureKind) -> MemoryAccounting {
        let mut a = quiet();
        match kind {
            PressureKind::GovernedUsage => a.governor_in_use = CEILING,
            PressureKind::WriteBufferUsage => a.engine.write_buffers.usage = LIMIT + 1,
            PressureKind::CacheUsage => a.engine.shared_cache.usage = CAPACITY + 1,
            PressureKind::PinnedUsage => a.engine.shared_cache.pinned_usage = CAPACITY + 1,
        }
        a
    }

    const ALL: [PressureKind; 4] = [
        PressureKind::GovernedUsage,
        PressureKind::WriteBufferUsage,
        PressureKind::CacheUsage,
        PressureKind::PinnedUsage,
    ];

    #[test]
    fn a_missing_signal_is_unsignalled_for_each_kind_alone_and_beside_another() {
        for kind in ALL {
            let a = calls_for(kind);
            assert_eq!(classify(&T, &a).signals.len(), 1, "{kind:?}");
            let report = assess(&lenient(), &[carrying(a, unsignalled())]);
            assert_eq!(kinds(&report), [FindingKind::Unsignalled(kind)], "{kind:?}");
            assert_eq!(report.verdict, Verdict::Defect);
        }
        // Another signal being present does not hide the missing one.
        let mut a = calls_for(PressureKind::GovernedUsage);
        a.engine.shared_cache.pinned_usage = CAPACITY + 1;
        let mut pressure = classify(&T, &a);
        pressure
            .signals
            .retain(|s| s.kind == PressureKind::GovernedUsage);
        let report = assess(&lenient(), &[carrying(a, pressure)]);
        assert_eq!(
            kinds(&report),
            [FindingKind::Unsignalled(PressureKind::PinnedUsage)]
        );
    }

    #[test]
    fn simultaneous_signals_all_match() {
        let mut a = quiet();
        a.governor_in_use = CEILING;
        a.engine.write_buffers.usage = LIMIT + 1;
        a.engine.shared_cache.usage = CAPACITY + 1;
        a.engine.shared_cache.pinned_usage = CAPACITY + 1;
        assert_eq!(classify(&T, &a).signals.len(), 4);
        let report = assess(&lenient(), &[live(a, avail(0))]);
        assert!(report.findings.is_empty(), "{:?}", report.findings);
    }

    #[test]
    fn extra_signals_wrong_payloads_and_wrong_states_are_mismatches_and_every_extra_is_reported() {
        let extra = PressureSignal {
            kind: PressureKind::CacheUsage,
            observed: 1,
            bound: 2,
            threshold_percent: 40,
        };
        let mismatch = |m| FindingKind::ClassificationMismatch(m);
        let extra_cache = mismatch(Mismatch::ExtraSignal(PressureKind::CacheUsage));
        let pressure = |state, signals| MemoryPressure {
            state,
            signals,
            unverified: Vec::new(),
        };
        // One extra on a quiet accounting, and the state it implies is wrong too.
        let report = assess(
            &lenient(),
            &[carrying(
                quiet(),
                pressure(PressureState::Pressure, vec![extra]),
            )],
        );
        assert_eq!(
            kinds(&report),
            [
                extra_cache.clone(),
                mismatch(Mismatch::WrongState {
                    expected: PressureState::Normal,
                    carried: PressureState::Pressure
                }),
            ]
        );
        // Three copies of an unexpected kind: every one is reported.
        let report = assess(
            &lenient(),
            &[carrying(
                quiet(),
                pressure(PressureState::Normal, vec![extra; 3]),
            )],
        );
        assert_eq!(
            kinds(&report),
            [
                extra_cache.clone(),
                extra_cache.clone(),
                extra_cache.clone()
            ]
        );
        // Three copies of an expected kind: the first is checked, the other two are extras.
        let a = calls_for(PressureKind::PinnedUsage);
        let one = classify(&T, &a).signals[0];
        let report = assess(
            &lenient(),
            &[carrying(a, pressure(PressureState::Pressure, vec![one; 3]))],
        );
        let extra_pinned = mismatch(Mismatch::ExtraSignal(PressureKind::PinnedUsage));
        assert_eq!(kinds(&report), [extra_pinned.clone(), extra_pinned]);
        // A right signal with a wrong payload.
        let a = calls_for(PressureKind::PinnedUsage);
        let mut p = classify(&T, &a);
        let expected = p.signals[0];
        p.signals[0].threshold_percent = 99;
        let carried = p.signals[0];
        let report = assess(&lenient(), &[carrying(a, p)]);
        assert_eq!(
            kinds(&report),
            [mismatch(Mismatch::WrongPayload { expected, carried })]
        );
        // The right signals with the wrong state.
        let a = calls_for(PressureKind::GovernedUsage);
        let mut p = classify(&T, &a);
        p.state = PressureState::Normal;
        let report = assess(&lenient(), &[carrying(a, p)]);
        assert_eq!(
            kinds(&report),
            [mismatch(Mismatch::WrongState {
                expected: PressureState::Pressure,
                carried: PressureState::Normal
            })]
        );
    }

    #[test]
    fn the_assessors_own_comparison_follows_each_retained_threshold_exactly() {
        // (kind, setter, threshold value, bound, inclusive). The retained thresholds are distinct
        // per kind, so a swapped threshold changes the outcome.
        type Set = fn(&mut MemoryAccounting, usize);
        let cases: [(PressureKind, Set, usize, bool); 4] = [
            (
                PressureKind::GovernedUsage,
                |a, v| a.governor_in_use = v,
                800,
                true,
            ),
            (
                PressureKind::WriteBufferUsage,
                |a, v| a.engine.write_buffers.usage = v,
                300,
                false,
            ),
            (
                PressureKind::CacheUsage,
                |a, v| a.engine.shared_cache.usage = v,
                800,
                false,
            ),
            (
                PressureKind::PinnedUsage,
                |a, v| a.engine.shared_cache.pinned_usage = v,
                400,
                false,
            ),
        ];
        for (kind, set, at, inclusive) in cases {
            // A classification that raises nothing is right below the threshold, and at it only
            // for the strict kinds; one above, or at it for the inclusive kind, it is missing one.
            for (value, calls_for_signal) in [(at - 1, false), (at, inclusive), (at + 1, true)] {
                let mut a = quiet();
                set(&mut a, value);
                let nothing = MemoryPressure {
                    state: PressureState::Normal,
                    signals: Vec::new(),
                    unverified: Vec::new(),
                };
                let report = assess(&lenient(), &[carrying(a, nothing)]);
                let expected: Vec<FindingKind> = if calls_for_signal {
                    vec![
                        FindingKind::Unsignalled(kind),
                        FindingKind::ClassificationMismatch(Mismatch::WrongState {
                            expected: PressureState::Pressure,
                            carried: PressureState::Normal,
                        }),
                    ]
                } else {
                    Vec::new()
                };
                assert_eq!(kinds(&report), expected, "{kind:?} at {value}");
            }
        }
    }

    #[test]
    fn an_empty_series_and_a_series_without_a_live_sample_are_incomplete() {
        let report = assess(&lenient(), &[]);
        assert_eq!(
            (report.verdict, kinds(&report)),
            (Verdict::Incomplete, vec![FindingKind::EmptySeries])
        );
        let g = MemoryGovernor::new(100);
        let samples = [
            ConformanceSample::without_engine("a", EngineAbsence::Closed, &g, avail(1)),
            ConformanceSample::without_engine(
                "b",
                EngineAbsence::Exclusive(LifecycleOperation::Reopen),
                &g,
                avail(1),
            ),
        ];
        let report = assess(&lenient(), &samples);
        assert_eq!(
            (report.verdict, kinds(&report)),
            (Verdict::Incomplete, vec![FindingKind::NoLiveSample])
        );
    }

    #[test]
    fn gaps_and_lifecycle_rows_do_not_make_a_series_incomplete() {
        let g = MemoryGovernor::new(100);
        let samples = [
            live(quiet(), avail(1)),
            ConformanceSample::without_engine(
                "closing",
                EngineAbsence::Exclusive(LifecycleOperation::Close),
                &g,
                avail(1),
            ),
            ConformanceSample::without_engine("closed", EngineAbsence::Closed, &g, avail(1)),
        ];
        let report = assess(&options(avail(0), true), &samples);
        assert_eq!(report.verdict, Verdict::Conforms, "{report:?}");
        assert!(matches!(
            row(&report, Row::BlockOnlyUsage)[..],
            [RowOutcome::Gap(_)]
        ));
        assert_eq!(
            row(&report, Row::Engine),
            [RowOutcome::Inapplicable, RowOutcome::Inapplicable]
        );
        assert_eq!(report.labels, ["s", "closing", "closed"]);
    }

    #[test]
    fn a_failed_observation_makes_a_series_with_successes_incomplete_and_leaves_an_unread_row() {
        let g = MemoryGovernor::new(100);
        let samples = [
            live(quiet(), avail(1)),
            live(quiet(), avail(1)),
            ConformanceSample::without_engine(
                "failed",
                EngineAbsence::Failed(StorageError::Io("boom".into())),
                &g,
                avail(1),
            ),
        ];
        let report = assess(&lenient(), &samples);
        assert_eq!(report.verdict, Verdict::Incomplete);
        assert_eq!(report.findings.len(), 1);
        assert_eq!(report.findings[0].sample, Some(2));
        assert!(
            matches!(&report.findings[0].kind, FindingKind::EngineReadFailed(t) if t.contains("boom"))
        );
        assert!(
            matches!(&row(&report, Row::Engine)[..], [RowOutcome::Unread(t)] if t.contains("boom"))
        );
    }

    #[test]
    fn every_unverified_figure_is_one_finding_with_its_reason_whether_carried_or_read() {
        let err = |t: &str| Err(StorageError::Io(t.into()));
        let figure = |figure, reason: &str| FindingKind::UnverifiedFigure {
            figure,
            reason: reason.to_owned(),
        };
        // Read from the accounting alone (the carried list is cleared), with the cache-capacity
        // reason kept.
        let mut a = quiet();
        a.engine.table_readers = err("x");
        a.engine.cache_capacity = Err(StorageError::Io("y".into()));
        let mut p = classify(&T, &a);
        assert_eq!(p.unverified.len(), 2, "the classifier lists both");
        p.unverified.clear();
        let report = assess(&lenient(), &[carrying(a, p)]);
        assert_eq!(report.verdict, Verdict::Incomplete);
        assert_eq!(
            kinds(&report),
            [
                figure("cache_capacity", "io error: y"),
                figure("table_readers", "io error: x")
            ]
        );
        assert!(matches!(
            row(&report, Row::TableReaders)[..],
            [RowOutcome::Unread(_)]
        ));
        // Carried only: the classification says a figure was unverified that the accounting shows read.
        let mut p = classify(&T, &quiet());
        p.unverified.push(Unverified {
            figure: "memtable_active",
            reason: "carried".into(),
        });
        let report = assess(&lenient(), &[carrying(quiet(), p)]);
        assert_eq!(
            (report.verdict, kinds(&report)),
            (
                Verdict::Incomplete,
                vec![figure("memtable_active", "carried")]
            )
        );
        // Both: reported once.
        let mut a = quiet();
        a.engine.table_readers = err("x");
        let mut p = classify(&T, &a);
        assert_eq!(p.unverified.len(), 1);
        p.unverified.push(Unverified {
            figure: "iterator_memory",
            reason: "carried".into(),
        });
        let report = assess(&lenient(), &[carrying(a, p)]);
        assert_eq!(
            kinds(&report),
            [
                figure("table_readers", "io error: x"),
                figure("iterator_memory", "carried")
            ]
        );
    }

    #[test]
    fn the_class_rows_with_their_context_and_notes_travel_with_the_report() {
        use crate::memory_accounting::{build_classes, ClassInputs};
        let mut a = quiet();
        a.engine.memtable_active = Ok(Availability::Available(1000));
        a.engine.table_readers = Ok(Availability::Available(4000));
        a.classes = build_classes(&ClassInputs {
            engine: &a.engine,
            write_lane_bytes: 8,
            foreground_in_use: 123,
            max_open_read_txns: 1024,
            open_reads: 2,
            query_in_use: 456,
        });
        let expected = a.classes.clone();
        assert_eq!(expected.len(), 7);
        assert!(expected
            .iter()
            .any(|c| !c.context.is_empty() && !c.note.is_empty()));
        let report = assess(&lenient(), &[live(a, avail(0))]);
        assert_eq!(
            report.classes,
            [SampleClasses {
                sample: 0,
                classes: expected
            }]
        );
        assert_eq!(
            report.verdict,
            Verdict::Conforms,
            "context changes no verdict"
        );
        // A sample with no engine has none.
        let closed = ConformanceSample::without_engine(
            "c",
            EngineAbsence::Closed,
            &MemoryGovernor::new(1),
            avail(0),
        );
        assert!(assess(&lenient(), &[closed]).classes.is_empty());
    }

    #[test]
    fn verdict_precedence_is_defect_then_incomplete_then_drift_and_every_finding_is_kept() {
        let drifting = || {
            let mut a = quiet();
            a.engine.shared_cache.usage = CAPACITY + 1;
            a
        };
        let options = options(avail(0), true);
        let report = assess(&options, &[live(drifting(), avail(0))]);
        assert_eq!(report.verdict, Verdict::Drift);
        let report = assess(
            &options,
            &[live(drifting(), avail(0)), live(quiet(), no_resident())],
        );
        assert_eq!(report.verdict, Verdict::Incomplete);
        let report = assess(
            &options,
            &[
                live(drifting(), avail(0)),
                live(quiet(), no_resident()),
                carrying(calls_for(PressureKind::PinnedUsage), unsignalled()),
            ],
        );
        assert_eq!(report.verdict, Verdict::Defect);
        // Every lower finding is still listed: the drift row, both required resident failures of
        // the second sample and the missing signal of the third.
        assert!(report
            .rows
            .iter()
            .any(|r| r.sample == 0 && matches!(r.outcome, RowOutcome::Drift { .. })));
        let found: Vec<_> = report
            .findings
            .iter()
            .map(|f| (f.sample, f.kind.clone()))
            .collect();
        assert_eq!(
            found,
            [
                (Some(1), FindingKind::ResidentMissing("resident_size")),
                (Some(1), FindingKind::ResidentMissing("resident_growth")),
                (Some(2), FindingKind::Unsignalled(PressureKind::PinnedUsage)),
            ]
        );
    }
}
