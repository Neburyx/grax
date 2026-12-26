//! The thresholds a database is configured with for judging how close its accounted memory is to
//! its bounds. They are validated with the rest of the memory configuration at every create and
//! open and retained for the life of the handle.

/// Percentages of a bound at which accounted memory counts as nearing it. Each is between 1 and
/// 100 inclusive, so a threshold is a warning at or below its bound and never above it.
///
/// Library configuration only: nothing stores these in the database, so each create or open
/// supplies its own. The defaults are provisional and not derived from any measurement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PressureThresholds {
    /// Governed use as a percentage of the governor's ceiling. Reaching it (equality included)
    /// raises the governed signal.
    pub governed_percent: u8,
    /// Write-buffer manager usage as a percentage of its limit. Only usage strictly above it
    /// raises a signal; equality does not.
    pub write_buffer_percent_of_limit: u8,
    /// Shared block cache usage as a percentage of its capacity. Only usage strictly above it
    /// raises a signal; equality does not.
    pub cache_percent_of_capacity: u8,
    /// Pinned (unevictable) cache usage as a percentage of the cache capacity. Only usage
    /// strictly above it raises a signal; equality does not.
    pub pinned_percent_of_capacity: u8,
}

impl PressureThresholds {
    pub const DEFAULT_GOVERNED_PERCENT: u8 = 80;
    pub const DEFAULT_WRITE_BUFFER_PERCENT_OF_LIMIT: u8 = 100;
    pub const DEFAULT_CACHE_PERCENT_OF_CAPACITY: u8 = 100;
    pub const DEFAULT_PINNED_PERCENT_OF_CAPACITY: u8 = 50;

    /// The first field outside 1 to 100, named.
    pub(crate) fn validate(&self) -> Result<(), String> {
        for (name, value) in [
            ("governed_percent", self.governed_percent),
            (
                "write_buffer_percent_of_limit",
                self.write_buffer_percent_of_limit,
            ),
            ("cache_percent_of_capacity", self.cache_percent_of_capacity),
            (
                "pinned_percent_of_capacity",
                self.pinned_percent_of_capacity,
            ),
        ] {
            if !(1..=100).contains(&value) {
                return Err(format!(
                    "pressure threshold {name} ({value}) must be between 1 and 100"
                ));
            }
        }
        Ok(())
    }
}

impl Default for PressureThresholds {
    fn default() -> Self {
        PressureThresholds {
            governed_percent: Self::DEFAULT_GOVERNED_PERCENT,
            write_buffer_percent_of_limit: Self::DEFAULT_WRITE_BUFFER_PERCENT_OF_LIMIT,
            cache_percent_of_capacity: Self::DEFAULT_CACHE_PERCENT_OF_CAPACITY,
            pinned_percent_of_capacity: Self::DEFAULT_PINNED_PERCENT_OF_CAPACITY,
        }
    }
}

/// Whether any pressure signal is raised.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PressureState {
    Normal,
    /// At least one signal is raised. This is recoverable and is not an error: it clears the
    /// moment the accounted state no longer raises any signal.
    Pressure,
}

/// Which bound a signal is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PressureKind {
    /// Governed use against the governor's ceiling. Raised on reaching the threshold, because the
    /// governor never lets use exceed its ceiling, so exhaustion is the highest state it shows.
    GovernedUsage,
    /// Write-buffer manager usage against its soft limit. Raised only when usage is strictly above
    /// the threshold share of the limit: equality is not an overshoot.
    WriteBufferUsage,
    /// Shared block cache usage against its capacity. Raised only when strictly above the
    /// threshold share of the capacity.
    CacheUsage,
    /// Pinned (unevictable) cache usage against the cache capacity. Raised only when strictly
    /// above the threshold share of the capacity.
    PinnedUsage,
}

/// One raised signal: what was observed against which bound at which threshold. The governed
/// signal is raised at equality with its threshold, the three soft signals only above it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PressureSignal {
    pub kind: PressureKind,
    pub observed: usize,
    pub bound: usize,
    pub threshold_percent: u8,
}

/// A figure that could not be read, so what it would have shown is not known.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unverified {
    pub figure: &'static str,
    pub reason: String,
}

/// The classification of one memory-accounting observation.
///
/// The figures are read one after another, not at one instant, so a signal can be missed or be
/// spurious for the moment of the read; the next call recomputes. Signals overlap by design (one
/// cause, such as write-buffer reservations charged to the cache, can raise several) and nothing
/// is subtracted. `Normal` with a non-empty `unverified` means no signal was raised by the
/// figures that were read, and the listed ones could not be verified. It is an observation:
/// nothing here acts on it. The server counts it as a reason not to be ready, and publishes which
/// signals are raised on `GET /metrics`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryPressure {
    pub state: PressureState,
    pub signals: Vec<PressureSignal>,
    pub unverified: Vec<Unverified>,
}

/// The four observed and bound pairs a classification reads.
struct Inputs {
    governed: (usize, usize),
    write_buffer: (usize, usize),
    cache: (usize, usize),
    pinned: (usize, usize),
}

/// Raised signals in a fixed order. Comparison is exact in `u128`.
fn evaluate(thresholds: &PressureThresholds, inputs: &Inputs) -> Vec<PressureSignal> {
    let rows = [
        (
            PressureKind::GovernedUsage,
            inputs.governed,
            thresholds.governed_percent,
            true,
        ),
        (
            PressureKind::WriteBufferUsage,
            inputs.write_buffer,
            thresholds.write_buffer_percent_of_limit,
            false,
        ),
        (
            PressureKind::CacheUsage,
            inputs.cache,
            thresholds.cache_percent_of_capacity,
            false,
        ),
        (
            PressureKind::PinnedUsage,
            inputs.pinned,
            thresholds.pinned_percent_of_capacity,
            false,
        ),
    ];
    rows.into_iter()
        .filter(|&(_, (observed, bound), percent, inclusive)| {
            let left = observed as u128 * 100;
            let right = bound as u128 * u128::from(percent);
            if inclusive {
                left >= right
            } else {
                left > right
            }
        })
        .map(
            |(kind, (observed, bound), threshold_percent, _)| PressureSignal {
                kind,
                observed,
                bound,
                threshold_percent,
            },
        )
        .collect()
}

/// Classifies one observation. Only the governor's figures and the plain cache and manager
/// figures decide the state; they cannot fail individually. Resident size is not read.
pub(crate) fn classify(
    thresholds: &PressureThresholds,
    accounting: &crate::MemoryAccounting,
) -> MemoryPressure {
    let engine = &accounting.engine;
    let inputs = Inputs {
        governed: (accounting.governor_in_use, accounting.governor_ceiling),
        write_buffer: (
            engine.write_buffers.usage,
            engine.write_buffers.configured_limit,
        ),
        cache: (
            engine.shared_cache.usage,
            engine.shared_cache.configured_capacity,
        ),
        pinned: (
            engine.shared_cache.pinned_usage,
            engine.shared_cache.configured_capacity,
        ),
    };
    let signals = evaluate(thresholds, &inputs);
    let mut unverified = Vec::new();
    fn note<T>(
        list: &mut Vec<Unverified>,
        figure: &'static str,
        value: &Result<T, crate::StorageError>,
    ) {
        if let Err(error) = value {
            list.push(Unverified {
                figure,
                reason: error.to_string(),
            });
        }
    }
    note(&mut unverified, "cache_capacity", &engine.cache_capacity);
    note(&mut unverified, "memtable_active", &engine.memtable_active);
    note(
        &mut unverified,
        "memtable_unflushed",
        &engine.memtable_unflushed,
    );
    note(
        &mut unverified,
        "memtable_retained",
        &engine.memtable_retained,
    );
    note(&mut unverified, "table_readers", &engine.table_readers);
    note(
        &mut unverified,
        "block_only_usage",
        &engine.block_only_usage,
    );
    note(
        &mut unverified,
        "compaction_memory",
        &engine.compaction_memory,
    );
    note(&mut unverified, "iterator_memory", &engine.iterator_memory);
    MemoryPressure {
        state: if signals.is_empty() {
            PressureState::Normal
        } else {
            PressureState::Pressure
        },
        signals,
        unverified,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::PressureThresholds;

    #[test]
    fn defaults_are_the_documented_values_and_valid() {
        let d = PressureThresholds::default();
        assert_eq!(
            (
                d.governed_percent,
                d.write_buffer_percent_of_limit,
                d.cache_percent_of_capacity,
                d.pinned_percent_of_capacity
            ),
            (80, 100, 100, 50)
        );
        assert!(d.validate().is_ok());
    }

    #[test]
    fn each_field_is_checked_at_both_ends_and_named() {
        type Set = fn(&mut PressureThresholds, u8);
        let setters: [(&str, Set); 4] = [
            ("governed_percent", |t, v| t.governed_percent = v),
            ("write_buffer_percent_of_limit", |t, v| {
                t.write_buffer_percent_of_limit = v
            }),
            ("cache_percent_of_capacity", |t, v| {
                t.cache_percent_of_capacity = v
            }),
            ("pinned_percent_of_capacity", |t, v| {
                t.pinned_percent_of_capacity = v
            }),
        ];
        for (name, set) in setters {
            for ok in [1u8, 100] {
                let mut t = PressureThresholds::default();
                set(&mut t, ok);
                assert!(t.validate().is_ok(), "{name}={ok}");
            }
            for bad in [0u8, 101, 255] {
                let mut t = PressureThresholds::default();
                set(&mut t, bad);
                let text = t.validate().unwrap_err();
                assert!(
                    text.contains(name) && text.contains(&bad.to_string()),
                    "{text}"
                );
            }
        }
    }

    use super::{classify, PressureKind, PressureSignal, PressureState};
    use crate::{
        Availability, EngineMemory, MemoryAccounting, NativeOverheadEvidence, SharedCacheFigures,
        StorageError, WriteBufferFigures,
    };

    /// Distinct per kind, so a wrongly selected threshold changes the outcome.
    pub(crate) const T: PressureThresholds = PressureThresholds {
        governed_percent: 80,
        write_buffer_percent_of_limit: 60,
        cache_percent_of_capacity: 40,
        pinned_percent_of_capacity: 20,
    };
    pub(crate) const CEILING: usize = 1000;
    pub(crate) const LIMIT: usize = 500;
    pub(crate) const CAPACITY: usize = 2000;

    /// Nothing in use; each test sets the one field it is about.
    pub(crate) fn quiet() -> MemoryAccounting {
        MemoryAccounting {
            governor_ceiling: CEILING,
            governor_in_use: 0,
            engine: EngineMemory {
                shared_cache: SharedCacheFigures {
                    configured_capacity: CAPACITY,
                    usage: 0,
                    pinned_usage: 0,
                },
                write_buffers: WriteBufferFigures {
                    configured_limit: LIMIT,
                    usage: 0,
                    overshoot: 0,
                    configured_family_buffer: 1,
                },
                cache_capacity: Ok(Availability::Available(CAPACITY)),
                memtable_active: Ok(Availability::Available(0)),
                memtable_unflushed: Ok(Availability::Available(0)),
                memtable_retained: Ok(Availability::Available(0)),
                table_readers: Ok(Availability::Available(0)),
                block_only_usage: Ok(Availability::NotExposed("gap")),
                compaction_memory: Ok(Availability::NotExposed("gap")),
                iterator_memory: Ok(Availability::NotExposed("gap")),
            },
            native_overhead: NativeOverheadEvidence::recorded(),
            classes: Vec::new(),
        }
    }

    fn signal(
        kind: PressureKind,
        observed: usize,
        bound: usize,
        threshold_percent: u8,
    ) -> PressureSignal {
        PressureSignal {
            kind,
            observed,
            bound,
            threshold_percent,
        }
    }

    /// For one kind: `set` places a value in the one field it reads; below the threshold nothing
    /// is raised, at it the inclusive kind is raised and the strict ones are not, above it the
    /// signal is raised with its exact payload, and the other kinds stay quiet throughout.
    fn walk(
        set: fn(&mut MemoryAccounting, usize),
        kind: PressureKind,
        at_threshold: usize,
        bound: usize,
        percent: u8,
        inclusive: bool,
    ) {
        let run = |value: usize| {
            let mut accounting = quiet();
            set(&mut accounting, value);
            classify(&T, &accounting)
        };
        let below = run(at_threshold - 1);
        assert_eq!(
            (below.state, below.signals.len()),
            (PressureState::Normal, 0),
            "{kind:?}"
        );
        let at = run(at_threshold);
        if inclusive {
            assert_eq!(at.state, PressureState::Pressure, "{kind:?}");
            assert_eq!(at.signals, [signal(kind, at_threshold, bound, percent)]);
        } else {
            assert_eq!(
                (at.state, at.signals.len()),
                (PressureState::Normal, 0),
                "{kind:?}"
            );
        }
        for value in [at_threshold + 1, bound] {
            let above = run(value);
            assert_eq!(above.state, PressureState::Pressure, "{kind:?} {value}");
            assert_eq!(above.signals, [signal(kind, value, bound, percent)]);
            assert!(above.unverified.is_empty());
        }
    }

    #[test]
    fn governed_usage_is_raised_at_its_threshold_and_above() {
        walk(
            |a, v| a.governor_in_use = v,
            PressureKind::GovernedUsage,
            800,
            CEILING,
            80,
            true,
        );
    }

    #[test]
    fn write_buffer_usage_is_raised_only_above_its_threshold() {
        walk(
            |a, v| a.engine.write_buffers.usage = v,
            PressureKind::WriteBufferUsage,
            300,
            LIMIT,
            60,
            false,
        );
    }

    #[test]
    fn cache_usage_is_raised_only_above_its_threshold() {
        walk(
            |a, v| a.engine.shared_cache.usage = v,
            PressureKind::CacheUsage,
            800,
            CAPACITY,
            40,
            false,
        );
    }

    #[test]
    fn pinned_usage_is_raised_only_above_its_threshold() {
        walk(
            |a, v| a.engine.shared_cache.pinned_usage = v,
            PressureKind::PinnedUsage,
            400,
            CAPACITY,
            20,
            false,
        );
    }

    #[test]
    fn a_bound_of_zero_raises_a_soft_signal_only_for_use_above_zero() {
        let mut accounting = quiet();
        accounting.engine.shared_cache.configured_capacity = 0;
        assert!(classify(&T, &accounting).signals.is_empty());
        accounting.engine.shared_cache.pinned_usage = 1;
        let pressure = classify(&T, &accounting);
        assert_eq!(
            pressure.signals,
            [signal(PressureKind::PinnedUsage, 1, 0, 20)]
        );
    }

    #[test]
    fn all_four_signals_are_raised_together_in_a_fixed_order() {
        let mut accounting = quiet();
        accounting.governor_in_use = 900;
        accounting.engine.write_buffers.usage = 450;
        accounting.engine.shared_cache.usage = 1500;
        accounting.engine.shared_cache.pinned_usage = 700;
        let pressure = classify(&T, &accounting);
        assert_eq!(pressure.state, PressureState::Pressure);
        assert_eq!(
            pressure.signals,
            [
                signal(PressureKind::GovernedUsage, 900, CEILING, 80),
                signal(PressureKind::WriteBufferUsage, 450, LIMIT, 60),
                signal(PressureKind::CacheUsage, 1500, CAPACITY, 40),
                signal(PressureKind::PinnedUsage, 700, CAPACITY, 20),
            ]
        );
    }

    #[test]
    fn classification_is_exact_at_the_largest_values() {
        let max = usize::MAX;
        let mut accounting = quiet();
        accounting.governor_ceiling = max;
        accounting.governor_in_use = max;
        accounting.engine.write_buffers.configured_limit = max;
        accounting.engine.write_buffers.usage = max;
        accounting.engine.shared_cache.configured_capacity = max;
        accounting.engine.shared_cache.usage = max;
        accounting.engine.shared_cache.pinned_usage = max;
        let full = PressureThresholds {
            governed_percent: 100,
            write_buffer_percent_of_limit: 100,
            cache_percent_of_capacity: 100,
            pinned_percent_of_capacity: 100,
        };
        // Full use is exactly the bound: only the governed signal, which is inclusive.
        let pressure = classify(&full, &accounting);
        assert_eq!(
            pressure.signals,
            [signal(PressureKind::GovernedUsage, max, max, 100)]
        );
        accounting.governor_in_use = max - 1;
        assert!(classify(&full, &accounting).signals.is_empty());
        accounting.engine.shared_cache.configured_capacity = max - 1;
        let pressure = classify(&full, &accounting);
        let kinds: Vec<_> = pressure.signals.iter().map(|s| s.kind).collect();
        assert_eq!(kinds, [PressureKind::CacheUsage, PressureKind::PinnedUsage]);
    }

    #[test]
    fn a_failed_figure_is_listed_and_a_gap_is_not() {
        type Fail = fn(&mut EngineMemory);
        let cases: [(&str, Fail); 8] = [
            ("cache_capacity", |e| {
                e.cache_capacity = Err(StorageError::Io("x".into()))
            }),
            ("memtable_active", |e| {
                e.memtable_active = Err(StorageError::Io("x".into()))
            }),
            ("memtable_unflushed", |e| {
                e.memtable_unflushed = Err(StorageError::Io("x".into()))
            }),
            ("memtable_retained", |e| {
                e.memtable_retained = Err(StorageError::Io("x".into()))
            }),
            ("table_readers", |e| {
                e.table_readers = Err(StorageError::Io("x".into()))
            }),
            ("block_only_usage", |e| {
                e.block_only_usage = Err(StorageError::Io("x".into()))
            }),
            ("compaction_memory", |e| {
                e.compaction_memory = Err(StorageError::Io("x".into()))
            }),
            ("iterator_memory", |e| {
                e.iterator_memory = Err(StorageError::Io("x".into()))
            }),
        ];
        assert!(
            classify(&T, &quiet()).unverified.is_empty(),
            "gaps are not listed"
        );
        for (name, fail) in cases {
            let mut accounting = quiet();
            fail(&mut accounting.engine);
            let pressure = classify(&T, &accounting);
            assert_eq!(pressure.state, PressureState::Normal, "{name}");
            assert_eq!(pressure.unverified.len(), 1, "{name}");
            assert_eq!(pressure.unverified[0].figure, name);
            assert!(pressure.unverified[0].reason.contains('x'), "{name}");
        }
    }
}
