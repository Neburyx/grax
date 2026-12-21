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
    /// Only samples taken while no write transaction was open, which leaves out the memory a wide
    /// transaction holds while it is built (the allocator may still have kept some of it).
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
}

#[cfg(test)]
mod evidence_tests {
    use super::*;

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
