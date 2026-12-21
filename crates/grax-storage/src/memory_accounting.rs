//! The engine's memory figures and the first memory-accounting observation: the governor's ceiling
//! and use beside the shared block cache and the write-buffer manager. A figure is what the engine
//! reports, which for the memtable sizes and the table-reader memory is the engine's own
//! approximation; nothing here is Grax's estimate. Each figure says whether the engine reported it
//! or the configuration supplied it. The figures
//! are read one after another, not at one instant, so they can disagree by what changed between
//! two reads.

use crate::StorageError;

/// The one block cache every family shares.
///
/// `usage` and `pinned_usage` overlap: pinned entries are part of the cache's usage, and the
/// write-buffer manager's reservations are charged to the same cache and count in both, so adding
/// the rows of one observation double-counts. `pinned_usage` is pressure the engine cannot evict.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SharedCacheFigures {
    /// The capacity the cache was built with: the combined store budget. Configured, not read
    /// back from the engine.
    pub configured_capacity: usize,
    /// Bytes charged to the cache, as the engine reports: cached blocks plus the write-buffer
    /// manager's reservations.
    pub usage: usize,
    /// Bytes of the cache the engine cannot evict, as the engine reports: pinned index and filter
    /// blocks among them.
    pub pinned_usage: usize,
}

/// The write-buffer manager that watches every family's memtables together.
///
/// The limit is soft and the manager does not stall writers. A commit larger than one family
/// buffer lands whole in a single memtable, and the engine keeps flushed memtables for conflict
/// checking, so usage can stay above the limit until a later flush releases them. The tests
/// measured, at 16 MiB and 256 MiB budgets, usage of roughly twice one commit's payload after
/// consecutive commits that each held more than the limit in one family. That is a measurement of
/// those workloads, not a bound for any other.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteBufferFigures {
    /// The manager's limit: the share of the store budget given to write buffers. Configured.
    pub configured_limit: usize,
    /// Bytes the manager has reserved for memtables, as the engine reports. They are charged to
    /// the shared cache. This includes flushed memtables kept for conflict checking.
    pub usage: usize,
    /// `usage` above `configured_limit`, or zero: memory held beyond the soft limit. Charged
    /// pressure, not an error.
    pub overshoot: usize,
    /// The configured size of one family's write buffer.
    pub configured_family_buffer: usize,
}

/// A figure that is read, or that the engine does not expose.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Availability<T> {
    Available(T),
    /// The engine, or the safe binding to it, gives no such figure. It is a gap, never an
    /// estimate: the reason says what is missing.
    NotExposed(&'static str),
}

/// One figure of an observation, or the error that kept it from being read. A figure that failed
/// does not discard the others.
pub type Figure<T> = Result<Availability<T>, StorageError>;

/// What the engine reports about its own memory.
#[derive(Debug)]
#[non_exhaustive]
pub struct EngineMemory {
    pub shared_cache: SharedCacheFigures,
    pub write_buffers: WriteBufferFigures,
    /// The cache capacity every family reports. It is read from the engine and compared with the
    /// configured budget; a family that reports another value is a failure naming it.
    pub cache_capacity: Figure<usize>,
    /// Bytes in the memtables being written to, summed over the families.
    pub memtable_active: Figure<u64>,
    /// `memtable_active` plus the immutable memtables not yet flushed.
    pub memtable_unflushed: Figure<u64>,
    /// `memtable_unflushed` plus the flushed memtables the engine keeps for conflict checking.
    /// The three are read one after another, so while a flush is under way they need not nest;
    /// in a quiet store `active <= unflushed <= retained`.
    pub memtable_retained: Figure<u64>,
    /// Memory held by table readers outside the cache.
    pub table_readers: Figure<u64>,
    /// Cache usage by block role alone: not exposed.
    pub block_only_usage: Figure<u64>,
    /// Memory in use by compactions: not exposed.
    pub compaction_memory: Figure<u64>,
    /// Memory held by open iterators: not exposed.
    pub iterator_memory: Figure<u64>,
}

const MIB: usize = 1 << 20;

/// The condition a recorded native-overhead reading was taken under.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum NativeOverheadCondition {
    /// Only samples tagged as taken while no write transaction was open, which leaves out the
    /// memory a wide transaction holds while it is built (the allocator may still have kept some of
    /// it). The tag was read just after the resident size, so a sample at the edge of a transaction
    /// may be tagged wrongly.
    NoWriteTransactionOpen,
    /// Every sample that had a cache-usage reading, including those taken while a write
    /// transaction was being built (a sample without that reading yields no residual).
    AllSamples,
}

/// One recorded reading: resident memory of the measuring process beyond its baseline and beyond
/// the shared cache's usage, as a range over three runs rounded outward to whole MiB.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct NativeOverheadFigure {
    /// The store budget the database ran with.
    pub store_budget: usize,
    pub condition: NativeOverheadCondition,
    /// Lowest and highest maximum over the three runs, in bytes.
    pub low: usize,
    pub high: usize,
}

/// What is recorded about native memory overhead: **no floor is established.** The figures are
/// observed upper readings from one measurement, not a bound, not a reservation and not a live
/// reading; nothing is validated or reserved against them.
///
/// The readings are resident size beyond a baseline and beyond the shared cache's usage. They mix
/// the engine's own allocations, memory the allocator kept after freeing it, and memory the
/// process held to stage writes, and this record does not separate the three.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct NativeOverheadEvidence {
    /// Always `None`: no floor is established.
    pub established_floor: Option<usize>,
    pub reason: &'static str,
    pub figures: &'static [NativeOverheadFigure],
    /// What the readings mix.
    pub mixes: &'static str,
    /// Always true.
    pub provisional: bool,
    /// Always false: this is a recorded measurement, not something sampled from this database.
    pub live_reading: bool,
    pub machine: &'static str,
    pub measured_on: &'static str,
    pub reference: &'static str,
}

const fn figure(
    store_budget_mib: usize,
    condition: NativeOverheadCondition,
    low_mib: usize,
    high_mib: usize,
) -> NativeOverheadFigure {
    NativeOverheadFigure {
        store_budget: store_budget_mib * MIB,
        condition,
        low: low_mib * MIB,
        high: high_mib * MIB,
    }
}

const RECORDED_FIGURES: [NativeOverheadFigure; 4] = [
    figure(16, NativeOverheadCondition::NoWriteTransactionOpen, 96, 98),
    figure(16, NativeOverheadCondition::AllSamples, 96, 98),
    figure(
        256,
        NativeOverheadCondition::NoWriteTransactionOpen,
        385,
        394,
    ),
    figure(256, NativeOverheadCondition::AllSamples, 393, 427),
];

impl NativeOverheadEvidence {
    /// The recorded measurement.
    pub const fn recorded() -> Self {
        NativeOverheadEvidence {
            established_floor: None,
            reason: "no native-overhead floor is established: the figures are observed upper \
                     readings from one measurement, not a bound and not a reservation",
            figures: &RECORDED_FIGURES,
            mixes: "engine allocations, memory the allocator kept after freeing it, and memory \
                    the process held to stage writes; the three are not separated",
            provisional: true,
            live_reading: false,
            machine: "one macOS arm64 machine; not measured on Linux",
            measured_on: "2026-12-21 (UTC)",
            reference: "native-overhead measurement, six runs (three at each of two store budgets)",
        }
    }
}

/// Which kind of memory a class is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MemoryCategory {
    /// Memory Grax charges to its governor or that the engine charges to its shared cache.
    Charged,
    /// Memory held by pins or by reads in flight, which cannot be given back on demand.
    Pinned,
    /// Memory the engine and process use beyond what is charged. Reported only: nothing is
    /// reserved or validated for it.
    NativeOverhead,
}

/// What a class is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MemoryClassName {
    SharedCache,
    WriteBuffers,
    ForegroundWriteBatches,
    PinnedCachePressure,
    GovernedReadReservations,
    CompactionWork,
    NativeOverhead,
}

/// What kind of limit a bound is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum BoundKind {
    /// A capacity the engine is configured with. It is not a hard ceiling: the engine may hold
    /// more, and how much and for how long is not bounded here.
    Capacity,
    /// A threshold the engine acts on but does not enforce as a ceiling.
    SoftThreshold,
    /// A configured limit Grax enforces on what it is defined over, which a class's note says; the
    /// class's use may count more than that.
    ConfiguredLimit,
    /// A configured limit on a count, which implies no limit on bytes.
    CountLimit,
    /// A capacity the engine does not enforce for this class.
    SoftCapacity,
    /// No bound exists, for the reason given.
    None(&'static str),
}

/// The unit of a bound's value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum BoundUnit {
    Bytes,
    Count,
}

/// A class's bound: its kind, and its value in `unit` when it has one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ClassBound {
    pub kind: BoundKind,
    pub value: Option<u64>,
    pub unit: BoundUnit,
}

/// A class's use, and whether it could be read.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClassUse {
    /// The figure, read.
    Available(u64),
    /// A figure that covers only part of the class, with what is missing.
    Partial(u64, &'static str),
    /// The engine, or its safe binding, gives no such figure; never an estimate.
    NotExposed(&'static str),
    /// Reading the figure failed; the other classes are unaffected. The error's classification and
    /// its detail are both kept.
    Failed {
        code: grax_core::ErrorCode,
        detail: String,
    },
}

impl ClassUse {
    fn from_figure(figure: &Figure<u64>, partial: Option<&'static str>) -> Self {
        match (figure, partial) {
            (Ok(Availability::Available(value)), Some(reason)) => ClassUse::Partial(*value, reason),
            (Ok(Availability::Available(value)), None) => ClassUse::Available(*value),
            (Ok(Availability::NotExposed(reason)), _) => ClassUse::NotExposed(reason),
            (Err(error), _) => ClassUse::Failed {
                code: error.code(),
                detail: error.to_string(),
            },
        }
    }
}

/// A figure read beside a class.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ClassContext {
    pub label: &'static str,
    pub unit: BoundUnit,
    pub value: ClassUse,
}

/// One class of memory with its category, bound, use and availability.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct MemoryClass {
    pub name: MemoryClassName,
    pub category: MemoryCategory,
    pub bound: ClassBound,
    pub used: ClassUse,
    /// Figures read beside this class.
    pub context: Vec<ClassContext>,
    /// What overlaps with other classes, and what is missing.
    pub note: &'static str,
}

/// What the class rows are built from: measured figures only.
pub(crate) struct ClassInputs<'a> {
    pub engine: &'a EngineMemory,
    pub write_lane_bytes: usize,
    pub foreground_in_use: usize,
    pub max_open_read_txns: u64,
    pub open_reads: u64,
    pub query_in_use: usize,
}

fn bytes_bound(kind: BoundKind, value: usize) -> ClassBound {
    ClassBound {
        kind,
        value: Some(value as u64),
        unit: BoundUnit::Bytes,
    }
}

fn no_bound(reason: &'static str) -> ClassBound {
    ClassBound {
        kind: BoundKind::None(reason),
        value: None,
        unit: BoundUnit::Bytes,
    }
}

fn context(label: &'static str, unit: BoundUnit, value: ClassUse) -> ClassContext {
    ClassContext { label, unit, value }
}

/// The seven classes. A figure that failed to read fails only the rows that use it.
pub(crate) fn build_classes(input: &ClassInputs<'_>) -> Vec<MemoryClass> {
    let engine = input.engine;
    let bytes = BoundUnit::Bytes;
    vec![
        MemoryClass {
            name: MemoryClassName::SharedCache,
            category: MemoryCategory::Charged,
            bound: bytes_bound(BoundKind::Capacity, engine.shared_cache.configured_capacity),
            used: ClassUse::Available(engine.shared_cache.usage as u64),
            context: Vec::new(),
            note: "blocks and the write-buffer manager's charges; overlaps the write-buffer and \
                   pinned rows",
        },
        MemoryClass {
            name: MemoryClassName::WriteBuffers,
            category: MemoryCategory::Charged,
            bound: bytes_bound(
                BoundKind::SoftThreshold,
                engine.write_buffers.configured_limit,
            ),
            used: ClassUse::Available(engine.write_buffers.usage as u64),
            context: vec![
                context(
                    "overshoot",
                    bytes,
                    ClassUse::Available(engine.write_buffers.overshoot as u64),
                ),
                context(
                    "active memtables",
                    bytes,
                    ClassUse::from_figure(&engine.memtable_active, None),
                ),
                context(
                    "active and unflushed memtables",
                    bytes,
                    ClassUse::from_figure(&engine.memtable_unflushed, None),
                ),
                context(
                    "memtables including flushed ones kept for conflict checking",
                    bytes,
                    ClassUse::from_figure(&engine.memtable_retained, None),
                ),
            ],
            note: "the limit is a threshold, not a ceiling: memtables kept for conflict checking \
                   stay charged, and the overshoot is what was observed, not a bound",
        },
        MemoryClass {
            name: MemoryClassName::ForegroundWriteBatches,
            category: MemoryCategory::Charged,
            bound: bytes_bound(BoundKind::ConfiguredLimit, input.write_lane_bytes),
            used: ClassUse::Available(input.foreground_in_use as u64),
            context: Vec::new(),
            note:
                "the bound is the limit on one transaction's logical write bytes; the use is the \
                   governor's whole write-overlay charge, which also holds the separately \
                   charged edge-counter accumulator of a bulk ingest, so it can sit above one \
                   transaction's limit; maintenance writes are exempt",
        },
        MemoryClass {
            name: MemoryClassName::PinnedCachePressure,
            category: MemoryCategory::Pinned,
            bound: bytes_bound(
                BoundKind::SoftCapacity,
                engine.shared_cache.configured_capacity,
            ),
            used: ClassUse::Partial(
                engine.shared_cache.pinned_usage as u64,
                "block-only and read-only pinned bytes are not exposed",
            ),
            context: Vec::new(),
            note:
                "pinned entries include the level-0 index and filter blocks and the write-buffer \
                   manager's charges, so this overlaps the shared-cache row",
        },
        MemoryClass {
            name: MemoryClassName::GovernedReadReservations,
            category: MemoryCategory::Pinned,
            bound: ClassBound {
                kind: BoundKind::CountLimit,
                value: Some(input.max_open_read_txns),
                unit: BoundUnit::Count,
            },
            used: ClassUse::NotExposed(
                "cursor charges share the query owner and are not attributable",
            ),
            context: vec![
                context(
                    "query bytes in use",
                    bytes,
                    ClassUse::Available(input.query_in_use as u64),
                ),
                context(
                    "open read transactions",
                    BoundUnit::Count,
                    ClassUse::Available(input.open_reads),
                ),
            ],
            note: "a limit on the number of reads implies no limit on their bytes",
        },
        MemoryClass {
            name: MemoryClassName::CompactionWork,
            category: MemoryCategory::NativeOverhead,
            bound: no_bound("no native-overhead allowance exists"),
            used: ClassUse::from_figure(&engine.compaction_memory, None),
            context: Vec::new(),
            note: "reported only; nothing is reserved for it",
        },
        MemoryClass {
            name: MemoryClassName::NativeOverhead,
            category: MemoryCategory::NativeOverhead,
            bound: no_bound("no native-overhead floor is established"),
            used: ClassUse::from_figure(
                &engine.table_readers,
                Some("table-reader bytes only; the recorded readings are in `native_overhead`"),
            ),
            context: Vec::new(),
            note: "reported only; nothing is reserved or validated against it",
        },
    ]
}

/// The first memory-accounting observation of a database: the governor's ceiling and use, and the
/// engine's own figures. The engine's rows overlap one another and are not part of the governor's
/// use, so no total is given.
#[derive(Debug)]
#[non_exhaustive]
pub struct MemoryAccounting {
    /// The governor's ceiling.
    pub governor_ceiling: usize,
    /// Bytes reserved in the governor, fixed floors included.
    pub governor_in_use: usize,
    pub engine: EngineMemory,
    /// The recorded native-overhead readings. A recorded measurement, not a sample of this
    /// database: nothing is reserved or validated against it.
    pub native_overhead: NativeOverheadEvidence,
    /// The seven classes of memory, each with its category, bound, use and availability. They are
    /// read one after another from the same observation and overlap as each row's note says, so
    /// they are not added together.
    pub classes: Vec<MemoryClass>,
}

#[cfg(test)]
mod evidence_tests {
    use super::*;

    fn engine() -> EngineMemory {
        EngineMemory {
            shared_cache: SharedCacheFigures {
                configured_capacity: 64 * MIB,
                usage: 10 * MIB,
                pinned_usage: 2 * MIB,
            },
            write_buffers: WriteBufferFigures {
                configured_limit: 16 * MIB,
                usage: 21 * MIB,
                overshoot: 5 * MIB,
                configured_family_buffer: MIB / 2,
            },
            cache_capacity: Ok(Availability::Available(64 * MIB)),
            memtable_active: Ok(Availability::Available(1000)),
            memtable_unflushed: Ok(Availability::Available(2000)),
            memtable_retained: Ok(Availability::Available(3000)),
            table_readers: Ok(Availability::Available(4000)),
            block_only_usage: Ok(Availability::NotExposed("gap")),
            compaction_memory: Ok(Availability::NotExposed("compaction gap")),
            iterator_memory: Ok(Availability::NotExposed("iterator gap")),
        }
    }

    fn classes_of(engine: &EngineMemory) -> Vec<MemoryClass> {
        build_classes(&ClassInputs {
            engine,
            write_lane_bytes: 8 * MIB,
            foreground_in_use: 123,
            max_open_read_txns: 1024,
            open_reads: 2,
            query_in_use: 456,
        })
    }

    fn class(classes: &[MemoryClass], name: MemoryClassName) -> &MemoryClass {
        classes.iter().find(|c| c.name == name).unwrap()
    }

    #[test]
    fn there_are_seven_classes_in_three_categories() {
        use MemoryCategory::*;
        use MemoryClassName::*;
        let engine = engine();
        let classes = classes_of(&engine);
        let got: Vec<_> = classes.iter().map(|c| (c.name, c.category)).collect();
        assert_eq!(
            got,
            vec![
                (SharedCache, Charged),
                (WriteBuffers, Charged),
                (ForegroundWriteBatches, Charged),
                (PinnedCachePressure, Pinned),
                (GovernedReadReservations, Pinned),
                (CompactionWork, MemoryCategory::NativeOverhead),
                (
                    MemoryClassName::NativeOverhead,
                    MemoryCategory::NativeOverhead
                ),
            ]
        );
    }

    #[test]
    fn bounds_and_uses_are_the_named_figures() {
        use MemoryClassName::*;
        let engine = engine();
        let classes = classes_of(&engine);
        let cache = class(&classes, SharedCache);
        assert_eq!(cache.bound.value, Some(64 * MIB as u64));
        assert_eq!(cache.bound.kind, BoundKind::Capacity);
        assert_eq!(cache.used, ClassUse::Available(10 * MIB as u64));
        let buffers = class(&classes, WriteBuffers);
        assert_eq!(buffers.bound.kind, BoundKind::SoftThreshold);
        assert_eq!(buffers.bound.value, Some(16 * MIB as u64));
        assert_eq!(buffers.used, ClassUse::Available(21 * MIB as u64));
        let context: Vec<_> = buffers
            .context
            .iter()
            .map(|c| (c.label, c.unit, c.value.clone()))
            .collect();
        assert_eq!(
            context,
            vec![
                (
                    "overshoot",
                    BoundUnit::Bytes,
                    ClassUse::Available(5 * MIB as u64)
                ),
                (
                    "active memtables",
                    BoundUnit::Bytes,
                    ClassUse::Available(1000)
                ),
                (
                    "active and unflushed memtables",
                    BoundUnit::Bytes,
                    ClassUse::Available(2000)
                ),
                (
                    "memtables including flushed ones kept for conflict checking",
                    BoundUnit::Bytes,
                    ClassUse::Available(3000)
                ),
            ]
        );
        let batches = class(&classes, ForegroundWriteBatches);
        assert_eq!(batches.bound.value, Some(8 * MIB as u64));
        assert_eq!(batches.used, ClassUse::Available(123));
        let pinned = class(&classes, PinnedCachePressure);
        assert_eq!(pinned.bound.kind, BoundKind::SoftCapacity);
        assert!(matches!(pinned.used, ClassUse::Partial(v, _) if v == 2 * MIB as u64));
    }

    #[test]
    fn reads_are_a_count_limit_with_no_byte_figure_and_gaps_stay_gaps() {
        use MemoryClassName::*;
        let engine = engine();
        let classes = classes_of(&engine);
        let reads = class(&classes, GovernedReadReservations);
        assert_eq!(reads.bound.kind, BoundKind::CountLimit);
        assert_eq!(reads.bound.unit, BoundUnit::Count);
        assert_eq!(reads.bound.value, Some(1024));
        assert!(matches!(reads.used, ClassUse::NotExposed(_)));
        let context: Vec<_> = reads
            .context
            .iter()
            .map(|c| (c.label, c.value.clone()))
            .collect();
        assert_eq!(
            context,
            vec![
                ("query bytes in use", ClassUse::Available(456)),
                ("open read transactions", ClassUse::Available(2)),
            ]
        );
        let compaction = class(&classes, CompactionWork);
        assert!(matches!(compaction.bound.kind, BoundKind::None(_)));
        assert_eq!(compaction.bound.value, None);
        assert_eq!(compaction.used, ClassUse::NotExposed("compaction gap"));
        let native = class(&classes, MemoryClassName::NativeOverhead);
        assert!(matches!(native.bound.kind, BoundKind::None(_)));
        assert!(matches!(native.used, ClassUse::Partial(4000, _)));
    }

    #[test]
    fn a_failed_figure_fails_only_the_rows_that_use_it() {
        use MemoryClassName::*;
        let mut engine = engine();
        engine.table_readers = Err(StorageError::Corrupt("table readers".to_owned()));
        engine.memtable_active = Err(StorageError::Corrupt("active".to_owned()));
        let classes = classes_of(&engine);
        assert_eq!(
            class(&classes, MemoryClassName::NativeOverhead).used,
            ClassUse::Failed {
                code: grax_core::ErrorCode::Corruption,
                detail: "corrupt record for table readers".to_owned(),
            }
        );
        let buffers = class(&classes, WriteBuffers);
        assert_eq!(buffers.used, ClassUse::Available(21 * MIB as u64));
        let active = buffers
            .context
            .iter()
            .find(|c| c.label == "active memtables")
            .unwrap();
        assert_eq!(
            active.value,
            ClassUse::Failed {
                code: grax_core::ErrorCode::Corruption,
                detail: "corrupt record for active".to_owned(),
            }
        );
        assert_eq!(
            buffers
                .context
                .iter()
                .filter(|c| matches!(c.value, ClassUse::Available(_)))
                .count(),
            3
        );
        assert_eq!(
            class(&classes, SharedCache).used,
            ClassUse::Available(10 * MIB as u64)
        );
    }

    #[test]
    fn the_record_establishes_no_floor_and_says_what_it_is() {
        let record = NativeOverheadEvidence::recorded();
        assert_eq!(record.established_floor, None);
        assert!(record.provisional);
        assert!(!record.live_reading);
        for (text, needle) in [
            (record.reason, "no native-overhead floor"),
            (record.reason, "not a bound"),
            (record.mixes, "allocator"),
            (record.mixes, "stage writes"),
            (record.machine, "macOS arm64"),
            (record.machine, "not measured on Linux"),
            (record.measured_on, "UTC"),
            (record.reference, "six runs"),
        ] {
            assert!(text.contains(needle), "{text:?} lacks {needle:?}");
        }
    }

    #[test]
    fn the_published_figures_are_exactly_these() {
        let record = NativeOverheadEvidence::recorded();
        let recorded: Vec<(usize, NativeOverheadCondition, usize, usize)> = record
            .figures
            .iter()
            .map(|f| (f.store_budget / MIB, f.condition, f.low / MIB, f.high / MIB))
            .collect();
        assert_eq!(
            recorded,
            vec![
                (16, NativeOverheadCondition::NoWriteTransactionOpen, 96, 98),
                (16, NativeOverheadCondition::AllSamples, 96, 98),
                (
                    256,
                    NativeOverheadCondition::NoWriteTransactionOpen,
                    385,
                    394
                ),
                (256, NativeOverheadCondition::AllSamples, 393, 427),
            ]
        );
        assert!(record
            .figures
            .iter()
            .all(|f| f.low % MIB == 0 && f.high % MIB == 0 && f.store_budget % MIB == 0));
    }

    #[test]
    fn the_published_labels_are_exactly_these() {
        let record = NativeOverheadEvidence::recorded();
        assert_eq!(record.measured_on, "2026-12-21 (UTC)");
        assert_eq!(
            record.reference,
            "native-overhead measurement, six runs (three at each of two store budgets)"
        );
        assert_eq!(
            record.machine,
            "one macOS arm64 machine; not measured on Linux"
        );
        assert_eq!(
            record.reason,
            "no native-overhead floor is established: the figures are observed upper readings from \
             one measurement, not a bound and not a reservation"
        );
        assert_eq!(
            record.mixes,
            "engine allocations, memory the allocator kept after freeing it, and memory the process \
             held to stage writes; the three are not separated"
        );
    }
}
