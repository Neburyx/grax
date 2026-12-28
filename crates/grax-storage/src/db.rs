//! The durable `Database`: create/open (persisted UUID + `commit_seq`, reopen-preserved), and the
//! minimal **Mutation Coordinator** — every write applies the record + B (out/in adjacency) + E
//! (endpoint pairs) + label-index + degree counters + the candidate `commit_seq` in **one** durable
//! commit (ADR-036/052). Durability = `Immediate` (fsync on commit).
//!
//! P1 slice 1: create/open + node/edge create + reads. Full CRUD and topology land in later slices.

use crate::catalog::{DictCache, DictKind, StoreCatalog};
use crate::gate::{WriteGate, WriterClass};
use crate::kv::batch::{MutationBatch, SelectedMutationBatch};
use crate::kv::codec::{Codec, CodecError, DecodedValue, LogicalValue};
use crate::kv::family::CfId;
#[cfg(any(test, feature = "fault-injection"))]
use crate::kv::fault::{CreateStep, FaultPlan, LiveTableFile};
use crate::kv::identity::{
    refuse_unresolved_target, CompatibilityMismatch, DetectedIdentity, IntendedIdentity,
    LayoutFinding, RecordedEngine,
};
#[cfg(any(test, feature = "fault-injection"))]
use crate::kv::lifecycle::MaintenanceOutcome;
use crate::kv::lifecycle::{
    database_physical_bytes, flush_parent, DatabaseLifecycle, DatabaseTarget, DatabaseTargetKind,
    MeasurementAvailability, SelectedDatabaseLifecycle,
};
#[cfg(any(test, feature = "fault-injection"))]
use crate::kv::owner::TableSettingsForTest;
use crate::kv::owner::{AscendingReads, SharedIterator};
use crate::kv::owner::{
    DatabaseOwner, InitializationSession, OpenObservation, SelectedDatabaseOwner,
    SelectedInitializationSession, SelectedSnapshot, StoreOptions,
};
use crate::kv::point::{PointRead, ValueGuard};
use crate::kv::traversal::{
    BorrowingCursor, BorrowingTraversal, OwnedTraversal, SnapshotDiagnostics, SnapshotTraversal,
    TraversalBound, TraversalBounds, TraversalEntry,
};
use crate::kv::write::{CommitError, SelectedWriteSession, WriteSession};
mod maintenance;

use crate::bulk::BulkCounters;
use crate::lock::{DatabaseAdmission, PathLock};
#[cfg(any(test, feature = "fault-injection"))]
use crate::maintenance::MaintenanceLimits;
use crate::open_report::{OpenReport, OpenReportError, RecoveryBudget};
use crate::order_key;
use crate::prop_index::{
    CatalogRow, Generation, IndexId, IndexJobId, IndexRegistration, IndexState, JobKind, JobRecord,
    JobStatus,
};
use crate::read::IndexJobRead;
use crate::record::{decode, encode, EdgeRecord, NodeRecord};
use crate::registry::{TxnKind, TxnRegistry};
use crate::scheduler::gate::SchedulerGate;
use crate::scheduler::SchedulerShared;
use crate::tables::*;
use crate::{
    CommitOutcome, LocalRead, MaintenanceProgress, SnapshotRead, StorageError, TopologyReadProduct,
};
use grax_core::{
    ActiveServiceClaim, CancellationToken, DatabaseId, Deadline, EdgeId, EdgeSnapshot, LabelId,
    MemoryGovernor, MemoryOwner, NodeId, NodeSnapshot, PropKeyId, RelTypeId, Reservation, Value,
};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
#[cfg(any(test, feature = "fault-injection"))]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
#[cfg(any(test, feature = "fault-injection"))]
use std::sync::mpsc;
use std::sync::{Arc, Mutex, Weak};

mod backup;
mod consistency;
mod health;
pub(crate) mod index_summary;
mod resume;
use consistency::consistency_in;
use resume::{Resume, ResumePositions};
#[cfg(test)]
mod edge_creation_tests;
#[cfg(test)]
mod partial_write_tests;
mod segment_budget;
#[cfg(test)]
mod segment_key_tests;
mod shutdown;
mod signals;

#[cfg(any(test, feature = "fault-injection"))]
use segment_budget::note_staged_nodes;
use segment_budget::{
    check_write_caps, report_slot, staged_list, ReportSlot, SegmentBudget, StagedList,
    CREATE_SEGMENT_FIXED_MUTATIONS, DROP_SEGMENT_FIXED_MUTATIONS, PROP_INDEX_ENTRY_FIXED_BYTES,
    PROP_INDEX_ENTRY_MAX_MUTATIONS, PROP_INDEX_ENTRY_MIN_FIXED_BYTES,
};

type PropMap = BTreeMap<grax_core::PropKeyId, Value>;

/// Per-component **logical** byte breakdown of the B+E storage schema (space-gate seam). "Logical" =
/// the minimal key+value bytes the schema must store; the on-disk file size ÷ [`Self::logical_total`]
/// is the space amplification (the selected backend's physical storage overhead sits on top and is
/// not part of this report). The `e_pair_index` field isolates the additive cost of the E
/// endpoint-pair index (the layout choice that trades space for `edges_between` speed, ADR-057).
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct SpaceReport {
    pub node_records: u64,
    pub edge_records: u64,
    /// Base adjacency B: `out_adj` + `in_adj` (neighbor id in value).
    pub b_adjacency: u64,
    /// Endpoint-pair index E: `out_pair` (both directions -- see `TopologyReadProduct::pair`).
    pub e_pair_index: u64,
    /// `degree` + `self_loop_degree`.
    pub degree_counters: u64,
    pub label_index: u64,
    /// `stat_*` cardinality counters + `meta` scalars.
    pub stats_meta: u64,
    /// `prop_index` (P3 scope item 7's "index write-amplification" gate): every physical entry's
    /// full key length (`k_gen`'s 8-byte prefix + the encoded `OrderKey` + the trailing 8-byte
    /// `NodeId`) across every generation currently on disk, `Online` or not (the value type is
    /// `()`), and for each indexed value the key and value of its count. Isolated from the B+E fields above since
    /// it scales with indexed properties, not with the base graph.
    pub prop_index: u64,
}

/// Storage-neutral physical, logical, and backend-provided lifecycle measurements.
///
/// `physical_bytes` is an observational filesystem value. `logical` is read from one counted MVCC
/// snapshot; the stored, live-byte and file-count fields are read from the live engine and are not
/// snapshot-scoped. `wal_bytes` is a filesystem observation of the store directory, exact only for
/// a quiet store. Unsupported backend metrics are explicit and remain
/// distinct from both a real zero and an attempted measurement error.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct LifecycleMeasurements {
    pub physical_bytes: u64,
    pub logical: SpaceReport,
    pub backend_stored_bytes: MeasurementAvailability<u64>,
    pub backend_live_bytes: MeasurementAvailability<u64>,
    pub wal_bytes: MeasurementAvailability<u64>,
    pub store_file_count: MeasurementAvailability<u64>,
}

impl SpaceReport {
    pub fn logical_total(&self) -> u64 {
        self.node_records
            + self.edge_records
            + self.b_adjacency
            + self.e_pair_index
            + self.degree_counters
            + self.label_index
            + self.stats_meta
            + self.prop_index
    }
}

fn io<E: std::fmt::Display>(e: E) -> StorageError {
    StorageError::Io(e.to_string())
}

/// Bounded-write caps for one explicit `WriteTxn` (durability.md §5, ADR-052), and for each index
/// maintenance segment and each chunk of job-history pruning or failed-generation reclamation, which
/// are held to both the mutation and the byte cap. Mutation count and byte estimates are
/// **deterministic logical admission measures** — not a promise about the selected backend's
/// physical bytes. Provisional defaults match `spec/durability.md` §8; configurable per
/// [`Database::create_with_limits`]/[`Database::open_with_limits`].
#[derive(Clone, Copy, Debug)]
pub struct WriteLimits {
    /// The most mutations of one explicit write, index maintenance segment, pruning chunk or
    /// reclamation chunk. A generation whose reclamation needs more by itself is left `Failed` (see
    /// [`Database::reclaim_failed_generations`]). Pruning spends one for each job record it deletes.
    pub max_write_mutations: u64,
    /// The most logical key and value bytes of one explicit write, index maintenance segment,
    /// pruning chunk or reclamation chunk. A generation whose reclamation needs more by itself is
    /// left `Failed`, as above. Pruning spends four for each job record it deletes.
    pub max_write_bytes: u64,
    pub max_detach_relationships: u64,
    /// Bounds concurrent open read snapshots across embedded and server use (durability.md §5).
    pub max_open_read_txns: u64,
    /// Bounds queued **foreground** writers on the shared write lane (durability.md §5, ADR-025); one
    /// additional slot is always reserved for internal maintenance. A writer that acquires
    /// immediately consumes no slot. Exceeding this returns typed [`StorageError::Busy`]. Provisional
    /// default `1_024` (`spec/durability.md` §8).
    pub max_write_waiters: usize,
    /// Bounds durable `index_jobs` history (P3 scope item 6, ADR-060): once more than this many
    /// **terminal** (`Online`/`Failed`/`Cancelled`/`Removed`) rows exist, [`Database::prune_index_job_history`]
    /// deletes the oldest excess by `IndexJobId` (allocation order == chronological order). Active
    /// (`Building`/`Dropping`) rows are never counted against this bound and never pruned,
    /// regardless of how old they are relative to newer terminal rows. A terminal row that a
    /// `Failed` generation's catalog row names is counted but not deleted, because reclaiming that
    /// generation needs it, so the history can exceed the bound while such rows outnumber it.
    pub max_index_job_history: u32,
}

impl Default for WriteLimits {
    fn default() -> Self {
        WriteLimits {
            max_write_mutations: 1_000_000,
            max_write_bytes: 268_435_456, // 256 MiB
            max_detach_relationships: 100_000,
            max_open_read_txns: 1_024,
            max_write_waiters: 1_024,
            max_index_job_history: 1_000,
        }
    }
}

/// Why a `WriteTxn` became rollback-only. Carries what [`WriteTxn::check_not_poisoned`]/`commit()`
/// need to reconstruct the exact original [`StorageError`] on every subsequent call, rather than
/// collapsing every poison cause into one hardcoded variant. `pub(crate)` (not merely private) so
/// [`crate::read::LocalRead`] can recognize the counter-related reasons and a partial write,
/// and reproduce their exact error via [`Self::into_error`] — a partly written transaction must
/// stay permanently unreadable, not only uncommittable.
#[derive(Clone)]
pub(crate) enum PoisonReason {
    WriteTooLarge(String),
    /// A bulk ingest's edge-id allocator overflowed, or a write unwound after staging a row. It
    /// also names a counter flush skipped by an unwind of the `ingest` closure, which is then
    /// recorded as [`Self::PartialWrite`] holding this error or an earlier one.
    CounterFlushFailed(&'static str),
    /// A bulk `create_edge` returned a governed-memory refusal that no partial write had already
    /// recorded. A coalesced counter bump refused after the edge id is allocated is recorded as
    /// [`Self::PartialWrite`] instead.
    CounterResourceFailed(grax_core::ResourceLimit),
    /// Part of a write is in the transaction: it failed after staging a row, or a bulk ingest's
    /// edge counters are incomplete. Holds a copy of the first error that made the transaction
    /// rollback-only.
    PartialWrite(Box<StorageError>),
    /// Growing the transaction's governed memory reservation for its logical byte charge was
    /// refused. The refused operation's writes already landed in the uncommitted transaction, so it
    /// is rollback-only like `WriteTooLarge`; the counters stay complete, so reads stay available.
    WriteMemoryRefused(grax_core::ResourceLimit),
}

impl PoisonReason {
    pub(crate) fn into_error(self) -> StorageError {
        match self {
            PoisonReason::WriteTooLarge(reason) => StorageError::WriteTooLarge { reason },
            PoisonReason::CounterFlushFailed(name) => StorageError::CounterOverflow(name),
            PoisonReason::CounterResourceFailed(limit) => StorageError::Resource(limit),
            PoisonReason::PartialWrite(error) => *error,
            PoisonReason::WriteMemoryRefused(limit) => StorageError::Resource(limit),
        }
    }
}

/// Records that a bulk ingest's edge counters are incomplete, which blocks reads as well as
/// `commit`. Both give the error of the first reason recorded, `cause` if there was none.
fn poison_incomplete_counters(
    poisoned: &std::cell::RefCell<Option<PoisonReason>>,
    cause: PoisonReason,
) {
    let mut held = poisoned.borrow_mut();
    let first = held.take().unwrap_or(cause).into_error();
    *held = Some(PoisonReason::PartialWrite(Box::new(first)));
}

/// Makes the transaction rollback-only if the write it covers fails or unwinds after staging a row:
/// an error is kept as the reason, and an unwind is recorded as an unfinished write. A write that
/// ends with nothing staged stays retryable, and a reason already recorded is kept.
struct WriteGuard<'a, 'db> {
    poisoned: &'a std::cell::RefCell<Option<PoisonReason>>,
    session: &'a SelectedWriteSession<'db>,
    before: u64,
    armed: bool,
}

impl<'a, 'db> WriteGuard<'a, 'db> {
    fn arm(
        poisoned: &'a std::cell::RefCell<Option<PoisonReason>>,
        session: &'a SelectedWriteSession<'db>,
    ) -> Self {
        Self {
            poisoned,
            session,
            before: session.staged_rows().count(),
            armed: true,
        }
    }

    fn poison_if_staged(&self, reason: impl FnOnce() -> PoisonReason) {
        if self.session.staged_rows().count() != self.before {
            self.poisoned.borrow_mut().get_or_insert_with(reason);
        }
    }

    fn finish<T>(mut self, result: Result<T, StorageError>) -> Result<T, StorageError> {
        self.armed = false;
        if let Err(error) = &result {
            self.poison_if_staged(|| PoisonReason::PartialWrite(Box::new(error.clone())));
        }
        result
    }
}

impl Drop for WriteGuard<'_, '_> {
    fn drop(&mut self) {
        if self.armed {
            self.poison_if_staged(|| {
                PoisonReason::CounterFlushFailed("a write unwound before it completed")
            });
        }
    }
}

/// The deterministic logical cost of a coordinator operation: table writes (inserts/removes) and
/// an estimate of the encoded key/value bytes touched. Tallied by the `apply_*` functions from
/// what they actually write (record lengths are real encoded sizes; adjacency/pair/degree/label
/// entries use their fixed key/value byte widths from `tables.rs`).
#[derive(Clone, Copy, Default)]
struct WriteCost {
    mutations: u64,
    bytes: u64,
    /// Set when this write creates new **index-scheduler** work that a background scheduler should
    /// pick up (Slice 02): a `CREATE`/`DROP INDEX` registration, or a normal mutation that transitions
    /// a `Building` generation to `Failed` (needs asynchronous cleanup). Propagated up via `merge` and,
    /// once the write commits, published as a post-commit wake (`WriteTxn::commit`). This is the
    /// "resumable work" wake the periodic scan would otherwise be the sole source of.
    scheduler_work: bool,
}

impl WriteCost {
    fn add(&mut self, mutations: u64, bytes: u64) {
        self.mutations += mutations;
        self.bytes += bytes;
    }
    fn merge(&mut self, other: WriteCost) {
        self.mutations += other.mutations;
        self.bytes += other.bytes;
        self.scheduler_work |= other.scheduler_work;
    }
}

/// Post-commit effects produced by a successful `commit()` — **never** part of the atomic
/// transaction itself (ADR-036: a cache mutation cannot be made atomic with the durable commit; it
/// happens strictly after `commit()` resolves and can never turn that `Ok` into an `Err`). P1
/// ships `NoopEffectsSink`; P7's topology cache is the real consumer (ADR-061).
///
/// Conservative by design: some entries here may be unnecessary invalidations (e.g. a brand-new
/// node has nothing cached yet to invalidate) and coarse-grained for multi-edge operations (e.g.
/// `detach_delete` reports only the detached node, not every former neighbor) — the precise
/// invalidation contract is P7's to design against its actual cache data structure; P1 only proves
/// the seam delivers *at least* the touched keys, in commit order, with the writer permit still
/// held through delivery.
#[derive(Debug, Clone, Default)]
pub struct CommitEffects {
    pub commit_seq: u64,
    /// Nodes whose topology (adjacency/degree) or record changed in this commit.
    pub topology_keys: Vec<NodeId>,
    /// Labels added/removed anywhere in this commit (label-scan cache invalidation).
    pub label_ids: Vec<LabelId>,
}

/// Consumes post-commit effects (`grax-storage` calls this once per successful `commit()`, while
/// the `WriteGate` permit is still held).
///
/// No method may call into the database: the lane is held around each. A write, a compaction or a
/// backup begun on the calling thread is refused, without waiting; a compaction begun while a
/// compaction runs is refused as already running, and a sealed database answers a compaction or a
/// backup as cancelled. What a method hands to another thread is not detected and waits for the
/// lane, so the method must not wait for it. Nor may a method join or drop an index scheduler:
/// the worker may be the calling thread, or waiting for the call to return.
pub trait EffectsSink: Send + Sync {
    /// Called after the commit is durable, on the committing thread. A write it begins is refused
    /// with [`StorageError::InvalidArgument`] and changes nothing about that commit.
    fn consume(&self, effects: CommitEffects);

    /// Called by a compaction run on its own thread once it holds the write lane, so no
    /// [`consume`](Self::consume) runs until [`resume`](Self::resume). It must not fail, panic or
    /// call into the database (see the trait). No bound of the run and no token of its caller
    /// covers this call, so a sink with a worker of its own bounds its own wait.
    /// The default does nothing.
    fn quiesce(&self) {}

    /// Ends a [`quiesce`](Self::quiesce), on every way out of the run, a panic included. The run
    /// still holds the write lane, so this must not call into the database either (see the
    /// trait). It must not fail or panic. If `quiesce` panics, no `resume` follows. A panic from
    /// `resume` reaches the run's caller, with the lane, the scheduler pause and the claim still
    /// let go, unless the run was already panicking, which aborts the process. The default does
    /// nothing.
    fn resume(&self) {}
}

/// The P1 stub consumer: discards everything. P7 implements the real cache-invalidation sink.
pub struct NoopEffectsSink;
impl EffectsSink for NoopEffectsSink {
    fn consume(&self, _effects: CommitEffects) {}
}

#[derive(Default)]
struct CommitEffectsAccum {
    topology_keys: Vec<NodeId>,
    label_ids: Vec<LabelId>,
}

/// Fixed budget for the shared, bounded, non-authoritative dictionary read cache (ADR-041). The
/// only other fixed floor besides `store_cache` for now — more accrete as later slices add
/// reservations (write-staging buffers, detach-preflight staging, etc.).
const DICT_CACHE_BUDGET_BYTES: usize = 1 << 20; // 1 MiB

/// Memory configuration (ADR-070), set at open alongside [`WriteLimits`]: the ceiling, the store
/// budget and the share of that budget write buffers may use.
///
/// `store_cache` is reserved against `total_ceiling` as a fixed line item and applied to the engine
/// at create and open as the capacity of one shared block cache, with the write-buffer share charged
/// to it. The governor does not yet account for the engine's own figures
/// ([`Database::engine_memory`] reports them), and the write-buffer manager does not stall writers.
#[derive(Clone, Copy, Debug)]
pub struct MemoryConfig {
    /// The per-`Database` memory budget (HF-5) — the primary knob. The [`grax_core::MemoryGovernor`]
    /// enforces it over the reservations it accounts for; the engine's own memory is not among them
    /// yet, so the resident-memory ceiling itself is not established.
    pub total_ceiling: usize,
    /// The combined store budget, a fixed line item in the ceiling: the block cache and the write
    /// buffers share it (see the struct-level note above).
    pub store_cache: usize,
    /// The write-buffer limit as a percentage of `store_cache` (default 25, provisional): a soft
    /// threshold on the memory write buffers may hold, not a separate allocation, since write
    /// buffers are charged to the same budget as the cache. Valid from 1 to 99 inclusive; the
    /// limit is rounded down and must be at least 4 MiB, and `store_cache` may not exceed an
    /// eighth of `usize::MAX`. A configuration outside these bounds is refused before the
    /// filesystem is touched. It is applied to the engine as the write-buffer manager's limit, which does
    /// not stall writers.
    pub write_buffer_percent: u8,
    /// The pressure thresholds, each between 1 and 100 inclusive. A value outside that range is
    /// refused at create and at open, before the filesystem is touched, and the validated values
    /// are readable through [`Database::pressure_thresholds`]. Library configuration only: they
    /// are not stored in the database.
    pub thresholds: crate::PressureThresholds,
}

/// The write-buffer limit and the per-family buffer size derived from a [`MemoryConfig`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WriteBufferSplit {
    pub(crate) limit: usize,
    pub(crate) family_buffer: usize,
}

/// The smallest write-buffer limit accepted: enough for every family's first buffer and room to
/// flush. Provisional.
const MIN_WRITE_BUFFER_LIMIT: usize = 4 << 20;
/// A family's buffer is the limit divided by this, within the bounds below. Provisional.
const FAMILY_BUFFER_DIVISOR: usize = 32;
/// The engine's own lower bound for a family's buffer.
const FAMILY_BUFFER_FLOOR: usize = 64 << 10;
const FAMILY_BUFFER_CAP: usize = 64 << 20;
/// The engine multiplies the limit by 7 and divides by 8, so the budget may not exceed an eighth
/// of what a `usize` holds.
const MAX_STORE_BUDGET: usize = usize::MAX / 8;

/// What a create or an open with a [`MemoryConfig`] that it takes holds back of the ceiling.
#[derive(Clone, Copy, Debug)]
pub struct MemoryFigures {
    /// The fixed floors beside the store budget.
    pub fixed_floors: usize,
    /// The most one write transaction may reserve.
    pub write_lane: usize,
}

impl MemoryConfig {
    /// Whether a create or an open with these limits takes this configuration, asked without
    /// touching the filesystem, and what it then holds back.
    pub fn check(&self, limits: &WriteLimits) -> Result<MemoryFigures, StorageError> {
        self.validate(limits)?;
        Ok(MemoryFigures {
            fixed_floors: DICT_CACHE_BUDGET_BYTES,
            // Representable, as validated.
            write_lane: limits.max_write_bytes as usize,
        })
    }

    /// Provisional defaults (P0B-tuned).
    pub const DEFAULT_TOTAL_CEILING: usize = 1 << 30; // 1 GiB
    pub const DEFAULT_STORE_CACHE: usize = 256 << 20; // 256 MiB
    /// The default write-buffer limit: a quarter of the store budget, leaving the nominal remainder
    /// (three quarters) to blocks. Provisional.
    pub const DEFAULT_WRITE_BUFFER_PERCENT: u8 = 25;

    /// A caller-chosen ceiling with `store_cache` defaulted to a quarter of it — never auto-grabbing
    /// more than the caller's own chosen ceiling (ADR-070: "never auto-grab a fraction of host
    /// RAM"). Matches [`MemoryConfig::default`] exactly at the default ceiling (1 GiB / 4 = 256
    /// MiB).
    pub fn with_ceiling(total_ceiling: usize) -> Self {
        MemoryConfig {
            total_ceiling,
            store_cache: total_ceiling / 4,
            write_buffer_percent: Self::DEFAULT_WRITE_BUFFER_PERCENT,
            thresholds: crate::PressureThresholds::default(),
        }
    }

    /// The write-buffer limit and per-family buffer size this configuration implies, or why it
    /// has none. The percentage is applied to quotient and remainder separately, so it cannot
    /// overflow, and rounds down.
    pub(crate) fn write_buffer_split(&self) -> Result<WriteBufferSplit, String> {
        let percent = usize::from(self.write_buffer_percent);
        if !(1..=99).contains(&percent) {
            return Err(format!(
                "write_buffer_percent ({percent}) must be between 1 and 99"
            ));
        }
        if self.store_cache > MAX_STORE_BUDGET {
            return Err(format!(
                "store_cache ({}) exceeds the largest budget the write-buffer limit can be derived from ({MAX_STORE_BUDGET})",
                self.store_cache
            ));
        }
        let limit = (self.store_cache / 100) * percent + (self.store_cache % 100) * percent / 100;
        if limit < MIN_WRITE_BUFFER_LIMIT {
            return Err(format!(
                "write buffer limit ({limit}) = store_cache ({}) x write_buffer_percent ({percent}) / 100 is below the minimum ({MIN_WRITE_BUFFER_LIMIT})",
                self.store_cache
            ));
        }
        Ok(WriteBufferSplit {
            limit,
            family_buffer: (limit / FAMILY_BUFFER_DIVISOR)
                .clamp(FAMILY_BUFFER_FLOOR, FAMILY_BUFFER_CAP),
        })
    }

    /// Validate the budget against its fixed floors and the write lane (ADR-070: "reject before
    /// serving"): `store_cache` + the dictionary floor + `limits.max_write_bytes` must not exceed
    /// `total_ceiling`, because a write transaction may reserve up to its byte cap from the same
    /// governor. Every addition is checked and no comparison saturates, so an unrepresentable sum
    /// is reported as an overflow rather than as a value it cannot compute. The server layers the
    /// `max_read_concurrency`-covering guard on top of this.
    fn validate(&self, limits: &WriteLimits) -> Result<(), StorageError> {
        let invalid = |reason: String| Err(StorageError::MemoryConfigInvalid { reason });
        if let Err(reason) = self.thresholds.validate() {
            return invalid(reason);
        }
        let Some(floors) = self.store_cache.checked_add(DICT_CACHE_BUDGET_BYTES) else {
            return invalid(format!(
                "store_cache ({}) + fixed floors ({}) overflows",
                self.store_cache, DICT_CACHE_BUDGET_BYTES
            ));
        };
        if floors > self.total_ceiling {
            return invalid(format!(
                "store_cache ({}) + fixed floors ({}) = {} exceeds total_ceiling ({})",
                self.store_cache, DICT_CACHE_BUDGET_BYTES, floors, self.total_ceiling
            ));
        }
        let Ok(lane) = usize::try_from(limits.max_write_bytes) else {
            return invalid(format!(
                "max_write_bytes ({}) is not representable as a memory size",
                limits.max_write_bytes
            ));
        };
        match floors.checked_add(lane) {
            Some(total) if total <= self.total_ceiling => {
                self.write_buffer_split().map(drop).or_else(invalid)
            }
            Some(total) => invalid(format!(
                "store_cache ({}) + fixed floors ({}) + write lane ({}) = {} exceeds total_ceiling ({})",
                self.store_cache, DICT_CACHE_BUDGET_BYTES, lane, total, self.total_ceiling
            )),
            None => invalid(format!(
                "store_cache ({}) + fixed floors ({}) + write lane ({}) overflows",
                self.store_cache, DICT_CACHE_BUDGET_BYTES, lane
            )),
        }
    }
}

impl Default for MemoryConfig {
    fn default() -> Self {
        MemoryConfig {
            total_ceiling: Self::DEFAULT_TOTAL_CEILING,
            store_cache: Self::DEFAULT_STORE_CACHE,
            write_buffer_percent: Self::DEFAULT_WRITE_BUFFER_PERCENT,
            thresholds: crate::PressureThresholds::default(),
        }
    }
}

pub(crate) fn store_options(
    memory: &MemoryConfig,
    recovery: &RecoveryConfig,
) -> Result<StoreOptions, StorageError> {
    StoreOptions::from_memory(memory, recovery.wal_flush_trigger_bytes)
        .map_err(|reason| StorageError::MemoryConfigInvalid { reason })
}

/// How the engine's write-ahead log is bounded, applied at every open and create of the store.
///
/// `wal_flush_trigger_bytes` is a soft trigger: once the logs of all families together pass it, the
/// engine flushes the families that still hold the oldest log, and with them the other eligible
/// dirty families, so old log files can be retired. It
/// is not a cap on replay at open, and a single commit can exceed it. It is not tied to
/// [`WriteLimits::max_write_bytes`] and the memory governor does not account for it. It is an open
/// option and is not persisted: each open applies the value it is given. A value of zero is
/// refused because the engine reads it as "derive the limit from the write-buffer settings", not as
/// "no trigger".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecoveryConfig {
    /// The total log size that makes the engine start flushing, in bytes.
    pub wal_flush_trigger_bytes: u64,
}

impl RecoveryConfig {
    /// Provisional default, 512 MiB.
    pub const DEFAULT_WAL_FLUSH_TRIGGER_BYTES: u64 = 512 << 20;
    /// The smallest accepted trigger, 1 MiB.
    pub const MIN_WAL_FLUSH_TRIGGER_BYTES: u64 = 1 << 20;
    /// The largest accepted trigger, 1 TiB.
    pub const MAX_WAL_FLUSH_TRIGGER_BYTES: u64 = 1 << 40;

    /// Refuses a trigger outside the accepted range, before anything is created or opened.
    fn validate(&self) -> Result<(), StorageError> {
        let bytes = self.wal_flush_trigger_bytes;
        if (Self::MIN_WAL_FLUSH_TRIGGER_BYTES..=Self::MAX_WAL_FLUSH_TRIGGER_BYTES).contains(&bytes)
        {
            return Ok(());
        }
        Err(StorageError::MemoryConfigInvalid {
            reason: format!(
                "wal_flush_trigger_bytes ({bytes}) is outside {}..={}",
                Self::MIN_WAL_FLUSH_TRIGGER_BYTES,
                Self::MAX_WAL_FLUSH_TRIGGER_BYTES
            ),
        })
    }
}

impl Default for RecoveryConfig {
    fn default() -> Self {
        RecoveryConfig {
            wal_flush_trigger_bytes: Self::DEFAULT_WAL_FLUSH_TRIGGER_BYTES,
        }
    }
}

/// Every durable row of the index-definition and index-job families, as returned by
/// [`Database::index_ddl_rows_for_test`]. Plain bytes and integers: the key and value encodings are
/// the stored ones, with no engine type involved.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexDdlRowsForTest {
    /// `index_by_definition` rows, ascending by key: `([label BE][prop BE], [index_id BE][generation BE])`.
    pub definitions: Vec<([u8; 8], [u8; 8])>,
    /// `index_jobs` rows, ascending by job id: the id and the stored record bytes.
    pub jobs: Vec<(u32, Vec<u8>)>,
}

/// A durable Grax database over the selected storage engine (single writer / many snapshot
/// readers): a cheap, cloneable handle over one shared database core. Cloning does **not** reopen the backend, reacquire the path lock, or create
/// another governor/cache/registry/UUID — every clone shares the one `DatabaseInner` via `Arc`.
/// The backend and path lock stay alive until the last `Database` clone **and** every retained
/// share of a [`SnapshotLease`] are gone: a lease share is held by the snapshot product and by each
/// unfinished cursor derived from it, so a read snapshot or an unfinished cursor can safely outlive
/// the handle it was opened from, and the database and its path stay owned until the last of them
/// finishes or drops.
/// Independent `open`/`create` calls against the live path still return `DatabaseBusy` (the `Arc`
/// holds the single [`PathLock`]).
#[derive(Clone)]
pub struct Database {
    core: Arc<DatabaseInner>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug)]
enum MaintenanceTerminalForTest {
    Success,
    Error,
    Panic,
}

/// Test-only barrier that blocks *inside* an in-flight index-job segment (Slice 02 review): once
/// armed, the next segment to reach `run_index_job_segment` records an arrival and blocks until
/// released. Lets a test deterministically hold the scheduler worker inside a real segment — to
/// prove `join()` is a true barrier and that a shutdown requested mid-segment finishes that segment
/// but starts no next one. Always compiled so cross-crate tests can use the `_for_test` methods.
#[derive(Default)]
struct SegGateState {
    armed: bool,
    arrivals: u64,
    /// Arrivals up to this one have been let through while the barrier stays armed.
    passed: u64,
}

struct SegmentGate {
    state: Mutex<SegGateState>,
    cv: std::sync::Condvar,
}

impl SegmentGate {
    fn new() -> Self {
        SegmentGate {
            state: Mutex::new(SegGateState::default()),
            cv: std::sync::Condvar::new(),
        }
    }
    fn arm(&self) {
        self.state.lock().unwrap().armed = true;
    }
    fn arrivals(&self) -> u64 {
        self.state.lock().unwrap().arrivals
    }
    #[cfg(any(test, feature = "fault-injection"))]
    fn pass_arrived(&self) {
        let mut st = self.state.lock().unwrap();
        st.passed = st.arrivals;
        self.cv.notify_all();
    }
    fn release(&self) {
        let mut st = self.state.lock().unwrap();
        st.armed = false;
        self.cv.notify_all();
    }
    /// If armed, record one arrival (waking any observer) and block until released.
    fn wait_if_armed(&self) {
        let mut st = self.state.lock().unwrap();
        if st.armed {
            st.arrivals += 1;
            let mine = st.arrivals;
            self.cv.notify_all();
            while st.armed && st.passed < mine {
                st = self.cv.wait(st).unwrap();
            }
        }
    }
}

/// **Test seam**: the in-segment barrier alone. It holds nothing of the database, so whoever keeps
/// it does not keep the database from closing.
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub struct SegmentGateForTest(Arc<SegmentGate>);

#[cfg(any(test, feature = "fault-injection"))]
impl SegmentGateForTest {
    /// How many segments have blocked at the barrier.
    pub fn arrivals(&self) -> u64 {
        self.0.arrivals()
    }

    /// Disarm it and wake the blocked segment.
    pub fn release(&self) {
        self.0.release();
    }
}

#[cfg(any(test, feature = "fault-injection"))]
type GapHook = Box<dyn FnOnce(&Database) + Send>;

#[cfg(any(test, feature = "fault-injection"))]
impl DatabaseInner {
    fn park_maintenance_commit(&self) {
        self.maintenance_park.wait();
    }
}

/// The reservations a database holds for its whole life, taken from the governor before the store
/// is created or opened, so the engine never allocates ahead of the budget that covers it (reserve
/// before grow). Dropping them releases the bytes. A constructor takes them after admission and
/// before the native owner, so a failure drops them before the path lock is released.
struct FixedReservations {
    governor: MemoryGovernor,
    cache: Reservation,
    dict: DictCache,
}

/// What a handle retains of its validated configuration.
struct Configured {
    limits: WriteLimits,
    thresholds: crate::PressureThresholds,
}

/// A memory configuration with the governor its reservations are taken from.
struct Budget {
    memory: MemoryConfig,
    governor: MemoryGovernor,
}

impl FixedReservations {
    fn take(governor: MemoryGovernor, memory: &MemoryConfig) -> Result<Self, StorageError> {
        let cache = governor
            .try_reserve(MemoryOwner::StoreCache, memory.store_cache)
            .map_err(io)?;
        let dict = DictCache::new(&governor, DICT_CACHE_BUDGET_BYTES)?;
        Ok(FixedReservations {
            governor,
            cache,
            dict,
        })
    }
}

/// The shared, reference-counted database core. Owns the selected backend, the persisted lineage
/// UUID, the canonical path lock, the memory governor + its fixed store-cache reservation, the
/// dictionary cache, the write gate, the bounded-write limits, the effects sink, and the transaction
/// registry. Held alive by every [`Database`] clone and every retained [`SnapshotLease`] share,
/// including the shares held by unfinished cursors derived from a snapshot; dropping the last of
/// either drops this and releases the backend + path lock. **Crate-private**: the selected backend and shared implementation core are never public, and `Database`
/// deliberately does not `Deref` to it — its methods reach state explicitly through
/// `self.core.<field>`.
struct DatabaseInner {
    owner: SelectedDatabaseOwner,
    uuid: DatabaseId,
    /// Canonical target identity retained from create/open admission for lifecycle observation.
    /// This permits a database admitted through a platform alias such as macOS `/var` to measure
    /// itself without weakening the public measurement API's refusal to traverse caller aliases.
    path: PathBuf,
    gate: WriteGate,
    governor: MemoryGovernor,
    /// Fixed store-cache reservation held for the database lifetime (ADR-058/HF-5).
    _cache_reservation: Reservation,
    /// Shared, bounded, non-authoritative dictionary read cache (ADR-041).
    dict: DictCache,
    /// Bounded-write caps applied to every explicit `WriteTxn` and every maintenance segment
    /// (durability.md §5).
    limits: WriteLimits,
    /// The validated pressure thresholds this handle was created or opened with.
    thresholds: crate::PressureThresholds,
    /// Post-commit effects consumer (ADR-036/048/061). `NoopEffectsSink` in P1; P7's cache is the
    /// real consumer.
    effects_sink: Box<dyn EffectsSink>,
    /// Process-global advisory lock on this database's canonical path (durability.md §4);
    /// released only when the last clone and last snapshot lease are gone.
    _path_lock: PathLock,
    /// Open read/write handle registry: kind/start-time/`commit_seq`. A read slot is unregistered
    /// when the last retained share of its snapshot goes (the handle's own, or that of an unfinished
    /// derived cursor); a write slot when the handle drops. Bounds concurrent reads via
    /// `max_open_read_txns`.
    txn_registry: TxnRegistry,
    /// Non-owning index-scheduler registration + singleton claim (Slice 02, ADR-060). `Some(weak)`
    /// with a live target means exactly one scheduler is active for this backend; a second
    /// [`Database::try_register_scheduler`] is refused. The `Weak` is the post-commit DDL wake target
    /// (upgraded and notified after a successful `create_index`/`drop_index` commit). It never owns
    /// the scheduler, so the facade→scheduler→`Arc<Database>`→core graph cannot cycle.
    scheduler_hook: Mutex<Option<Weak<SchedulerShared>>>,
    /// Pauses the index scheduler of this database, whichever one is registered.
    scheduler_gate: SchedulerGate,
    /// The one-active-service claim of this open database, see [`Database::serving_claim`].
    serving_claim: ActiveServiceClaim,
    /// Count of post-commit scheduler wakes published (Slice 02 observability): incremented once per
    /// committed txn that created scheduler work (a `create_index`/`drop_index` registration, or a
    /// foreground mutation that transitioned a building generation to `Failed`). A failed or
    /// rolled-back txn never reaches the publish point, so it never increments this.
    post_commit_wakes: AtomicU64,
    /// In-segment barrier for deterministic cross-crate tests (always present; `_for_test` naming
    /// signals test-only use). Unused in production paths.
    seg_gate: Arc<SegmentGate>,
    /// Test seam: a barrier between the scheduler's discovery batches, which holds no write lane.
    #[cfg(any(test, feature = "fault-injection"))]
    batch_gate: SegmentGate,
    /// Test seam: run once by a pruning call that captured something, when it has committed this
    /// many chunks and is about to ask for the write lane.
    #[cfg(any(test, feature = "fault-injection"))]
    prune_gap_hook: Mutex<Option<(u64, GapHook)>>,
    /// Test seam: run once by a reclamation call that listed something, before it asks for the
    /// write lane.
    #[cfg(any(test, feature = "fault-injection"))]
    reclaim_gap_hook: Mutex<Option<(u64, GapHook)>>,
    /// Test seam: the next maintenance transaction to reach its end parks here once.
    #[cfg(any(test, feature = "fault-injection"))]
    maintenance_park: segment_budget::Park,
    /// Test seams lent to every segment.
    #[cfg(any(test, feature = "fault-injection"))]
    segment_probe: Arc<segment_budget::SegmentProbe>,
    /// Where each partly cleaned index generation's next cleanup segment starts.
    resume: ResumePositions,
    /// Set while a backup of this database runs, so a second one is refused.
    backup_claim: AtomicBool,
    /// Test-only: the accounted mutations and bytes of every maintenance segment that committed, in
    /// commit order. Only a committed segment appends.
    #[cfg(any(test, feature = "fault-injection"))]
    segment_log: Mutex<SegmentLog>,
    /// Test-only fault hook (Slice 03): when set, the next `begin_write_with_permit` fails at the
    /// store `begin_write` step *after* the write permit is already acquired, to prove that failure
    /// releases the permit and all accounting. Absent from production/dependency builds.
    #[cfg(test)]
    fail_store_begin_write: AtomicBool,
    /// Test seam: when set, the next maintenance admission is refused as a queued writer the
    /// governor cannot hold (one-shot).
    #[cfg(any(test, feature = "fault-injection"))]
    refuse_next_maintenance: AtomicBool,
    /// Test seam: a nonzero capacity replaces the production discovery batch size.
    #[cfg(any(test, feature = "fault-injection"))]
    due_batch_capacity: AtomicUsize,
    /// Test seam: how many discovery attempts have been made, collected or refused.
    #[cfg(any(test, feature = "fault-injection"))]
    due_batches: AtomicU64,
}

impl DatabaseInner {
    /// Publish a post-commit scheduler wake, strictly after a successful `commit()` (Slice 02): count
    /// it, then — if a scheduler is live — upgrade the non-owning `Weak` and nudge it to re-scan. The
    /// count advances even when no scheduler is registered, so durable work is still discoverable via
    /// a later startup scan; the notify is best-effort (an expired `Weak` is a dropped scheduler,
    /// whose own startup/periodic scan will find the work). Never owns the scheduler, so it cannot
    /// keep a shut-down worker alive.
    fn publish_scheduler_wake(&self) {
        let wake_id = self.post_commit_wakes.fetch_add(1, Ordering::AcqRel) + 1;
        let hook = self.scheduler_hook.lock().unwrap();
        if let Some(weak) = hook.as_ref() {
            if let Some(shared) = weak.upgrade() {
                shared.notify_post_commit_wake(wake_id);
            }
        }
    }
}

/// Test-only capture of committed segment accounting: off until armed, bounded by the armed
/// capacity, and remembering an overflow rather than dropping records unnoticed.
#[cfg(any(test, feature = "fault-injection"))]
#[derive(Default)]
struct SegmentLog {
    capacity: Option<usize>,
    entries: Vec<(u64, u64)>,
    overflowed: bool,
}

#[cfg(any(test, feature = "fault-injection"))]
impl SegmentLog {
    fn record(&mut self, totals: (u64, u64)) {
        match self.capacity {
            Some(capacity) if self.entries.len() < capacity => self.entries.push(totals),
            Some(_) => self.overflowed = true,
            None => {}
        }
    }
}

/// Each family's name and its rows in key order.
#[cfg(any(test, feature = "fault-injection"))]
pub type StoreRows = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

impl Database {
    /// Create a new database, generating and persisting a fresh lineage UUID. It refuses a target
    /// that already exists, whatever its kind, with a typed refusal: it never replaces, truncates,
    /// re-keys or adopts one. If the folder that holds the new store cannot be flushed, the create
    /// returns that error and leaves the store it made in place.
    pub fn create(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::create_with_limits(path, WriteLimits::default())
    }

    /// Create with explicit bounded-write caps (see [`WriteLimits`]).
    pub fn create_with_limits(
        path: impl AsRef<Path>,
        limits: WriteLimits,
    ) -> Result<Self, StorageError> {
        Self::create_with_limits_and_sink(path, limits, Box::new(NoopEffectsSink))
    }

    /// Create with explicit bounded-write caps **and** a post-commit effects consumer (test/P7
    /// seam; see [`EffectsSink`]).
    pub fn create_with_limits_and_sink(
        path: impl AsRef<Path>,
        limits: WriteLimits,
        effects_sink: Box<dyn EffectsSink>,
    ) -> Result<Self, StorageError> {
        Self::create_with_config(path, limits, MemoryConfig::default(), effects_sink)
    }

    /// Create with explicit bounded-write caps, an explicit [`MemoryConfig`] (ADR-070), **and** a
    /// post-commit effects consumer. Uses the default [`RecoveryConfig`]; rejects an invalid
    /// `MemoryConfig` with [`StorageError::MemoryConfigInvalid`] before touching the filesystem.
    /// [`Database::create_with_recovery_config`] is the most general constructor.
    pub fn create_with_config(
        path: impl AsRef<Path>,
        limits: WriteLimits,
        memory: MemoryConfig,
        effects_sink: Box<dyn EffectsSink>,
    ) -> Result<Self, StorageError> {
        Self::create_with_recovery_config(
            path,
            limits,
            memory,
            RecoveryConfig::default(),
            effects_sink,
        )
    }

    /// [`Database::create_with_config`] with an explicit [`RecoveryConfig`], validated with the
    /// memory budget before the filesystem is touched
    /// ([`StorageError::MemoryConfigInvalid`]).
    pub fn create_with_recovery_config(
        path: impl AsRef<Path>,
        limits: WriteLimits,
        memory: MemoryConfig,
        recovery: RecoveryConfig,
        effects_sink: Box<dyn EffectsSink>,
    ) -> Result<Self, StorageError> {
        Self::create_admitted(
            path.as_ref(),
            limits,
            Budget {
                governor: MemoryGovernor::new(memory.total_ceiling),
                memory,
            },
            recovery,
            effects_sink,
            SelectedDatabaseOwner::create,
            |_| Ok(()),
        )
    }

    /// The one create sequence, shared by the ordinary and the fault-injecting constructors, which
    /// differ only in how the owner is built from the admitted target.
    fn create_admitted(
        path: &Path,
        limits: WriteLimits,
        budget: Budget,
        recovery: RecoveryConfig,
        effects_sink: Box<dyn EffectsSink>,
        build_owner: impl FnOnce(
            &DatabaseTarget,
            StoreOptions,
        ) -> Result<SelectedDatabaseOwner, StorageError>,
        after_initialization: impl FnOnce(&SelectedDatabaseOwner) -> Result<(), StorageError>,
    ) -> Result<Self, StorageError> {
        let Budget { memory, governor } = budget;
        memory.validate(&limits)?;
        recovery.validate()?;
        let target = resolve_for_create(path)?;
        let admission = DatabaseAdmission::acquire(target)?;
        SelectedDatabaseLifecycle::validate_create(admission.target())?;
        let reservations = FixedReservations::take(governor, &memory)?;
        let owner = build_owner(admission.target(), store_options(&memory, &recovery)?)?;
        let uuid = DatabaseId(random_u128()?);
        initialize_fresh_database(&owner, uuid)?;
        after_initialization(&owner)?;
        let path = admission.target().lock_identity().to_path_buf();
        // The engine flushes the store's own directory, not the entry that names it.
        flush_parent(&path)?;
        let path_lock = admission.into_path_lock();

        Ok(Self::assemble(
            owner,
            uuid,
            path,
            Configured {
                limits,
                thresholds: memory.thresholds,
            },
            reservations,
            effects_sink,
            path_lock,
        ))
    }

    /// **Test/fault-injection seam**: create a fresh database whose commits, and the steps of the
    /// create itself, can be armed to fail (or, in a child process, to end the process), and whose
    /// maintenance runs can be held at four points, via a backend-neutral [`FaultPlan`], with no
    /// caller-supplied backend type.
    /// Otherwise identical to [`Database::create`] (default limits/memory/`NoopEffectsSink`).
    /// Portable: the selected owner's fault-plan constructor hands the plan to that backend's
    /// decorator (`kv::rocks_impl::fault`). Gated by the non-default
    /// `fault-injection` feature (or `cfg(test)`): this is test-only surface, not part of the
    /// ordinary product build.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn create_with_fault_plan_for_test(
        path: impl AsRef<Path>,
        plan: FaultPlan,
    ) -> Result<Self, StorageError> {
        Self::create_with_fault_plan_and_sink_for_test(path, plan, Box::new(NoopEffectsSink))
    }

    /// [`Database::create_with_fault_plan_for_test`] with a caller-supplied post-commit effects
    /// sink, so a test can observe whether a failed commit delivered any effect.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn create_with_fault_plan_and_sink_for_test(
        path: impl AsRef<Path>,
        plan: FaultPlan,
        effects_sink: Box<dyn EffectsSink>,
    ) -> Result<Self, StorageError> {
        Self::create_admitted(
            path.as_ref(),
            WriteLimits::default(),
            Budget {
                governor: MemoryGovernor::new(MemoryConfig::default().total_ceiling),
                memory: MemoryConfig::default(),
            },
            RecoveryConfig::default(),
            effects_sink,
            |target, options| {
                SelectedDatabaseOwner::create_with_fault_plan_for_test(target, options, plan)
            },
            |owner| owner.create_step_for_test(CreateStep::AfterInitCommit),
        )
    }

    /// **Test seam**: [`Database::open`] with `plan` attached to the store before the open writes
    /// its record, so that record's write and flush can be failed or ended.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn open_with_fault_plan_for_test(
        path: impl AsRef<Path>,
        plan: FaultPlan,
    ) -> Result<Self, StorageError> {
        Self::open_with_fault_plan_and_config_for_test(path, plan, MemoryConfig::default())
    }

    /// **Test seam**: [`Database::open_with_fault_plan_for_test`] with an explicit
    /// [`MemoryConfig`].
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn open_with_fault_plan_and_config_for_test(
        path: impl AsRef<Path>,
        plan: FaultPlan,
        memory: MemoryConfig,
    ) -> Result<Self, StorageError> {
        Self::open_admitted(
            path.as_ref(),
            WriteLimits::default(),
            memory,
            RecoveryConfig::default(),
            Box::new(NoopEffectsSink),
            None,
            MemoryGovernor::new(memory.total_ceiling),
            |_| {},
            |owner| owner.attach_fault_plan_for_test(plan),
        )
    }

    /// **Test seam**: [`Database::create`] with the engine's automatic compaction off and, unless
    /// `tracked`, without its log tracking, as an earlier build created a store.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn create_uncompacted_for_test(
        path: impl AsRef<Path>,
        tracked: bool,
    ) -> Result<Self, StorageError> {
        let memory = MemoryConfig::default();
        Self::create_admitted(
            path.as_ref(),
            WriteLimits::default(),
            Budget {
                governor: MemoryGovernor::new(memory.total_ceiling),
                memory,
            },
            RecoveryConfig::default(),
            Box::new(NoopEffectsSink),
            |target, mut options| {
                options.untracked_logs = !tracked;
                options.no_automatic_compaction = true;
                SelectedDatabaseOwner::create(target, options)
            },
            |_| Ok(()),
        )
    }

    /// **Test seam**: [`Database::open`] with the engine's automatic compaction off and, unless
    /// `tracked`, as [`Database::open_untracked_for_test`].
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn open_uncompacted_for_test(
        path: impl AsRef<Path>,
        tracked: bool,
    ) -> Result<Self, StorageError> {
        Self::open_adjusted_for_test(path.as_ref(), |options| {
            options.untracked_logs = !tracked;
            options.no_automatic_compaction = true;
        })
    }

    /// **Test seam**: [`Database::open`] as an earlier build opened a store: without the engine's
    /// log tracking and without an open record.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn open_untracked_for_test(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::open_adjusted_for_test(path.as_ref(), |options| options.untracked_logs = true)
    }

    /// **Test seam**: [`Database::open`] with log tracking on, automatic compaction off and no open
    /// record.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn open_uncompacted_without_record_for_test(
        path: impl AsRef<Path>,
    ) -> Result<Self, StorageError> {
        Self::open_adjusted_for_test(path.as_ref(), |options| {
            options.no_automatic_compaction = true;
            options.no_open_record = true;
        })
    }

    /// **Test seam**: [`Database::create_with_recovery_config`] with the given table settings and,
    /// unless `automatic_compaction`, the engine's automatic compaction off.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn create_with_table_settings_for_test(
        path: impl AsRef<Path>,
        settings: TableSettingsForTest,
        automatic_compaction: bool,
        limits: WriteLimits,
        memory: MemoryConfig,
        recovery: RecoveryConfig,
    ) -> Result<Self, StorageError> {
        Self::create_admitted(
            path.as_ref(),
            limits,
            Budget {
                governor: MemoryGovernor::new(memory.total_ceiling),
                memory,
            },
            recovery,
            Box::new(NoopEffectsSink),
            |target, mut options| {
                options.table_settings = settings;
                options.no_automatic_compaction = !automatic_compaction;
                SelectedDatabaseOwner::create(target, options)
            },
            |_| Ok(()),
        )
    }

    /// **Test seam**: [`Database::open_with_recovery_config`] with the given table settings and,
    /// unless `automatic_compaction`, the engine's automatic compaction off. The settings are not
    /// recorded in the store, so every open that needs them passes them.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn open_with_table_settings_for_test(
        path: impl AsRef<Path>,
        settings: TableSettingsForTest,
        automatic_compaction: bool,
        limits: WriteLimits,
        memory: MemoryConfig,
        recovery: RecoveryConfig,
    ) -> Result<Self, StorageError> {
        Self::open_admitted(
            path.as_ref(),
            limits,
            memory,
            recovery,
            Box::new(NoopEffectsSink),
            None,
            MemoryGovernor::new(memory.total_ceiling),
            |options| {
                options.table_settings = settings;
                options.no_automatic_compaction = !automatic_compaction;
            },
            |_| {},
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    fn open_adjusted_for_test(
        path: &Path,
        adjust: impl FnOnce(&mut StoreOptions),
    ) -> Result<Self, StorageError> {
        let memory = MemoryConfig::default();
        Self::open_admitted(
            path,
            WriteLimits::default(),
            memory,
            RecoveryConfig::default(),
            Box::new(NoopEffectsSink),
            None,
            MemoryGovernor::new(memory.total_ceiling),
            adjust,
            |_| {},
        )
    }

    /// **Test seam**: flushes every family that holds unflushed rows, as one atomic flush.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn flush_for_test(&self) -> Result<(), StorageError> {
        self.core.owner.flush_families_for_test()
    }

    /// **Test seam**: [`Database::create_with_fault_plan_for_test`] on a governor the caller
    /// supplies (its ceiling is the default ceiling), so a test keeps a clone and can read what a
    /// failed create left reserved. Gated like the other seams.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn create_with_fault_plan_and_governor_for_test(
        path: impl AsRef<Path>,
        plan: FaultPlan,
        governor: MemoryGovernor,
    ) -> Result<Self, StorageError> {
        Self::create_admitted(
            path.as_ref(),
            WriteLimits::default(),
            Budget {
                governor,
                memory: MemoryConfig::default(),
            },
            RecoveryConfig::default(),
            Box::new(NoopEffectsSink),
            |target, options| {
                SelectedDatabaseOwner::create_with_fault_plan_for_test(target, options, plan)
            },
            |owner| owner.create_step_for_test(CreateStep::AfterInitCommit),
        )
    }

    /// **Test seam**: [`Database::create_with_fault_plan_for_test`] under the write limits and
    /// memory configuration the caller supplies, with a governor of that configuration's ceiling,
    /// so a maintenance hold can run at a chosen budget. Gated like the other seams.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn create_with_fault_plan_and_config_for_test(
        path: impl AsRef<Path>,
        plan: FaultPlan,
        limits: WriteLimits,
        memory: MemoryConfig,
    ) -> Result<Self, StorageError> {
        let governor = MemoryGovernor::new(memory.total_ceiling);
        Self::create_admitted(
            path.as_ref(),
            limits,
            Budget { governor, memory },
            RecoveryConfig::default(),
            Box::new(NoopEffectsSink),
            |target, options| {
                SelectedDatabaseOwner::create_with_fault_plan_for_test(target, options, plan)
            },
            |owner| owner.create_step_for_test(CreateStep::AfterInitCommit),
        )
    }

    /// **Test seam**: [`Database::create_with_config`] on a governor the caller supplies, so a test
    /// keeps a clone and reads what the database and any failure of the create leave reserved.
    /// Gated like the other seams.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn create_with_governor_for_test(
        path: impl AsRef<Path>,
        limits: WriteLimits,
        memory: MemoryConfig,
        governor: MemoryGovernor,
    ) -> Result<Self, StorageError> {
        Self::create_admitted(
            path.as_ref(),
            limits,
            Budget { memory, governor },
            RecoveryConfig::default(),
            Box::new(NoopEffectsSink),
            SelectedDatabaseOwner::create,
            |_| Ok(()),
        )
    }

    /// **Test seam** (memory-budget proofs): [`Database::create_with_config`] with the engine
    /// recording statistics, so [`Database::manager_flush_requests_for_test`] has a count to read.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn create_recording_statistics_for_test(
        path: impl AsRef<Path>,
        limits: WriteLimits,
        memory: MemoryConfig,
        effects_sink: Box<dyn EffectsSink>,
    ) -> Result<Self, StorageError> {
        let governor = MemoryGovernor::new(memory.total_ceiling);
        Self::create_admitted(
            path.as_ref(),
            limits,
            Budget { memory, governor },
            RecoveryConfig::default(),
            effects_sink,
            |target, mut options| {
                options.record_statistics = true;
                SelectedDatabaseOwner::create(target, options)
            },
            |_| Ok(()),
        )
    }

    /// **Test seam**: [`Database::open_reported_with_config`] on a governor the caller supplies,
    /// so a test keeps a clone and sees how far a failed open got. Gated like the other seams.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn open_with_governor_for_test(
        path: impl AsRef<Path>,
        limits: WriteLimits,
        memory: MemoryConfig,
        governor: MemoryGovernor,
    ) -> Result<Self, OpenReportError> {
        let mut seen = OpenObservation::new();
        let budget = RecoveryBudget::default();
        Self::open_inner(
            path.as_ref(),
            limits,
            memory,
            RecoveryConfig::default(),
            Box::new(NoopEffectsSink),
            Some(&mut seen),
            governor,
        )
        .map_err(|error| OpenReportError::new(error, &seen, budget))
    }

    /// **Test seam**: plant one malformed row in the node table of the existing, closed store at
    /// `path`, so a later scan of every node meets a typed decode failure after the valid rows. It
    /// never creates a store and is not a native I/O failure. Gated like
    /// [`Database::create_with_fault_plan_for_test`].
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn plant_malformed_node_key_for_test(path: impl AsRef<Path>) -> Result<(), StorageError> {
        crate::kv::plant_malformed_node_key_for_test(path.as_ref())
    }

    /// **Test seam**: plant a three-byte value (a valid one is eight) as the index definition of
    /// `(label, prop)` in the existing, closed store at `path`, so a later lookup of that definition
    /// meets a typed decode failure. It never creates a store. Gated like
    /// [`Database::plant_malformed_node_key_for_test`].
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn plant_malformed_index_definition_for_test(
        path: impl AsRef<Path>,
        label: LabelId,
        prop: PropKeyId,
    ) -> Result<(), StorageError> {
        crate::kv::plant_malformed_index_definition_for_test(path.as_ref(), label.get(), prop.get())
    }

    /// **Test seam**: plant a three-byte value (a valid one is eight) as the stored schema version
    /// of the existing, closed store at `path`, so a later open recovers the store and then fails
    /// to read it. It never creates a store. Gated like
    /// [`Database::plant_malformed_node_key_for_test`].
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn plant_malformed_schema_version_for_test(
        path: impl AsRef<Path>,
    ) -> Result<(), StorageError> {
        crate::kv::plant_malformed_schema_version_for_test(path.as_ref())
    }

    /// **Test seam** (crash & disk-full gates): assert the base-storage cross-table invariants that
    /// a torn/partial write or a drifted counter would violate. All hold by construction because
    /// the Mutation Coordinator writes every table in **one** durable commit (ADR-036), so this must
    /// stay `Ok` across any crash/rollback. Returns [`StorageError::Corrupt`] on any mismatch.
    #[doc(hidden)]
    pub fn verify_consistency_for_test(&self) -> Result<(), StorageError> {
        let snapshot = self.snapshot_read()?;
        consistency_in(snapshot.lease())
    }

    /// **Test seam** (whole-store row comparisons): every row of every family as bytes, read at one
    /// snapshot, in family order. No engine type crosses; gated like the other test seams that need
    /// the fault-injection feature.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn store_rows_for_test(&self) -> Result<StoreRows, StorageError> {
        self.with_read_slot(|| self.core.owner.store_rows_for_test())
    }

    /// Holds a registry read slot for exactly `read`, so a bypassing read is counted and refused.
    #[cfg(any(test, feature = "fault-injection"))]
    fn with_read_slot<T>(
        &self,
        read: impl FnOnce() -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let reg_id = self.core.txn_registry.reserve_read()?;
        let _slot = ReadSlotGuard {
            registry: &self.core.txn_registry,
            reg_id,
            committed: false,
        };
        read()
    }

    /// **Test seam** (schema-rejection proofs): every row of every family of a closed store, read
    /// after a native open that does not validate the schema. Admission, the family inventory and
    /// the empty-`default` check still apply. It opens the engine itself, so it must not be called
    /// while any process holds the store, and it leaves its own residue in the directory.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn closed_store_rows_for_test(path: impl AsRef<Path>) -> Result<StoreRows, StorageError> {
        let target = SelectedDatabaseLifecycle::resolve_target(path.as_ref())?;
        let admission = DatabaseAdmission::acquire(target)?;
        SelectedDatabaseLifecycle::validate_open(admission.target())?;
        let owner =
            SelectedDatabaseOwner::open(admission.target(), MemoryConfig::default().store_cache)?;
        let rows = owner.store_rows_for_test();
        // The engine closes before the path registration is released.
        drop(owner);
        drop(admission);
        rows
    }

    /// **Test seam** (maintenance failure proofs): every live table file of the store with its
    /// family, name, level and the smallest and largest key the engine records for it, sorted by
    /// family and name. Reads the engine's file list only; no row is read.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn live_table_files_for_test(&self) -> Result<Vec<LiveTableFile>, StorageError> {
        self.core.owner.live_table_files_for_test()
    }

    /// **Test seam** (maintenance failure proofs): waits for the engine's outstanding flush and
    /// compaction jobs on a quiet fixture, so a table-file change it makes on its own cannot land
    /// during a proof. Bounded; a bound that runs out panics.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn settle_background_work_for_test(&self) -> Result<(), StorageError> {
        self.core.owner.settle_background_work_for_test()
    }

    /// **Test seam** (live-read refusal proofs): how many writes this database has refused because a
    /// cursor or read callback was still live on the write session that attempted them.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn refused_writes_for_test(&self) -> u64 {
        self.core.owner.refused_writes_for_test()
    }

    /// **Test seam** (memory-budget proofs): how many flushes the engine's write-buffer manager has
    /// asked for since the store opened.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn manager_flush_requests_for_test(&self) -> u64 {
        self.core.owner.manager_flush_requests_for_test()
    }

    /// **Test seam** (index DDL cardinality proofs): every durable row of the `index_by_definition`
    /// and `index_jobs` families from one fresh snapshot, unfiltered. A typed read (`due_index_jobs`,
    /// `index_job`, `index_definition`) cannot show an extra row it never looks up, such as a terminal
    /// job at a non-adjacent id or a definition for an unrelated `(label, prop)` pair; this lists
    /// everything, so a caller can assert the exact contents of both families.
    #[doc(hidden)]
    pub fn index_ddl_rows_for_test(&self) -> Result<IndexDdlRowsForTest, StorageError> {
        let snapshot = self.snapshot_read()?;
        index_ddl_rows_in(snapshot.lease())
    }

    /// **Test seam** (recovery gate): overwrite the persisted schema version so a subsequent
    /// [`Database::open`] exercises the [`StorageError::MigrationRequired`] path. Routed through the
    /// shared gated write machinery (Slice 03): it acquires a real `WriteGate` permit like any other
    /// writer, so this seam cannot bypass FIFO/admission/governor/cancellation with a raw backend
    /// write.
    #[doc(hidden)]
    pub fn tamper_schema_version_for_test(&self, bad: u64) -> Result<(), StorageError> {
        let w = self.begin_write()?;
        w.session().blind_put(
            CfId::Meta,
            LogicalValue::Utf8(M_SCHEMA_VERSION),
            LogicalValue::Bytes(&bad.to_be_bytes()),
        )?;
        w.commit()?;
        Ok(())
    }

    /// **Test seam**: stores `count` as the number of relationships of type `ty`, so that a test
    /// can make the next edge creation of that type fail where it raises that count. Gated like
    /// [`Database::plant_malformed_node_key_for_test`].
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn plant_reltype_count_for_test(
        &self,
        ty: RelTypeId,
        count: u64,
    ) -> Result<(), StorageError> {
        let w = self.begin_write()?;
        {
            let mut tables = w.batch_core()?;
            batch_write_u64(
                &mut tables,
                CfId::StatReltypeCount,
                LogicalValue::U32(ty.get()),
                count,
            )?;
        }
        w.commit()?;
        Ok(())
    }

    /// **Test seam**: stores an outgoing adjacency row for `node` that names `edge`, so that a test
    /// can make a detach-delete of `node` fail after it has removed that relationship. Gated like
    /// [`Database::plant_malformed_node_key_for_test`].
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn plant_stray_adjacency_for_test(
        &self,
        node: NodeId,
        ty: RelTypeId,
        edge: EdgeId,
    ) -> Result<(), StorageError> {
        let w = self.begin_write()?;
        {
            let mut tables = w.batch_core()?;
            tables.blind_put(
                CfId::OutAdj,
                LogicalValue::Bytes(&k_out(node.get(), ty.get(), edge.get())),
                LogicalValue::U64(node.get()),
            )?;
        }
        w.commit()?;
        Ok(())
    }

    /// **Test seam** (space gate): reclaim dead space so the on-disk files reflect live data
    /// (space amplification is measured **after compaction**, perf-contract §2). Runs `compact` to a
    /// fixed point (the selected backend may need several passes).
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn compact_for_test(&mut self) -> Result<bool, StorageError> {
        Ok(matches!(
            self.run_exclusive_maintenance_operation(DatabaseOwner::maintain)?,
            MaintenanceOutcome::WorkPerformed
        ))
    }

    #[cfg(any(test, feature = "fault-injection"))]
    fn run_exclusive_maintenance_operation<T>(
        &mut self,
        operation: impl FnOnce(&SelectedDatabaseOwner) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        if Arc::get_mut(&mut self.core).is_none() {
            return Err(StorageError::Busy {
                reason:
                    "compact_for_test requires exclusive ownership (no live clones or snapshots)"
                        .to_string(),
            });
        }
        Ok(self.maintain_admitted(MaintenanceLimits::default(), |owner, _| operation(owner))?)
    }

    #[cfg(test)]
    fn run_exclusive_maintenance_terminal_for_test(
        &mut self,
        terminal: MaintenanceTerminalForTest,
        observe_while_admitted: impl FnOnce(),
    ) -> Result<(), StorageError> {
        self.run_exclusive_maintenance_operation(|_| {
            observe_while_admitted();
            match terminal {
                MaintenanceTerminalForTest::Success => Ok(()),
                MaintenanceTerminalForTest::Error => Err(StorageError::Io(
                    "injected maintenance terminal error".to_owned(),
                )),
                MaintenanceTerminalForTest::Panic => {
                    panic!("injected maintenance terminal panic")
                }
            }
        })
    }

    /// Observe physical, logical, and backend-provided lifecycle measurements.
    pub fn lifecycle_measurements(&self) -> Result<LifecycleMeasurements, StorageError> {
        let snapshot = self.snapshot_read()?;
        let lease = snapshot.lease();
        let logical = Self::logical_space_report(lease)?;
        let backend = self
            .core
            .owner
            .backend_measurements(lease, &self.core.path)?;
        let physical_bytes = database_physical_bytes(&self.core.path)?;
        Ok(LifecycleMeasurements {
            physical_bytes,
            logical,
            backend_stored_bytes: backend.stored_bytes,
            backend_live_bytes: backend.live_bytes,
            wal_bytes: backend.wal_bytes,
            store_file_count: backend.store_file_count,
        })
    }

    /// Compatibility seam for the existing backend stored-byte diagnostic.
    #[doc(hidden)]
    pub fn backend_stored_bytes_for_test(&self) -> Result<u64, StorageError> {
        match self.lifecycle_measurements()?.backend_stored_bytes {
            MeasurementAvailability::Available(bytes) => Ok(bytes),
            MeasurementAvailability::Unavailable => Err(StorageError::Io(
                "selected backend did not provide stored bytes".to_owned(),
            )),
        }
    }

    /// Compatibility seam for the existing logical space diagnostic.
    #[doc(hidden)]
    pub fn space_report_for_test(&self) -> Result<SpaceReport, StorageError> {
        Ok(self.lifecycle_measurements()?.logical)
    }

    fn logical_space_report(lease: &impl SnapshotTraversal) -> Result<SpaceReport, StorageError> {
        // record families share the `u64 -> bytes` shape, so one closure covers both.
        let sum_records = |family: CfId| -> Result<u64, StorageError> {
            let mut cursor = lease.traverse(family, TraversalBounds::UNBOUNDED)?;
            let mut total = 0u64;
            while let Some(entry) = cursor.next_entry()? {
                total += 8 + entry.value().len() as u64; // 8-byte key + encoded record
            }
            Ok(total)
        };
        let mut meta_bytes = 0u64;
        let mut cursor = lease.traverse(CfId::Meta, TraversalBounds::UNBOUNDED)?;
        while let Some(entry) = cursor.next_entry()? {
            meta_bytes += entry.key().len() as u64 + entry.value().len() as u64;
        }
        // `prop_index` keys are variable-length (`k_gen`'s 8-byte prefix + the encoded `OrderKey` +
        // an 8-byte NodeId tiebreaker); the value is `()`, so the key length is the whole cost. Each value also has a count row.
        let mut prop_index_bytes = 0u64;
        let mut cursor = lease.traverse(CfId::PropIndex, TraversalBounds::UNBOUNDED)?;
        while let Some(entry) = cursor.next_entry()? {
            prop_index_bytes += entry.key().len() as u64;
        }
        let mut cursor = lease.traverse(CfId::StatIndexValueCount, TraversalBounds::UNBOUNDED)?;
        while let Some(entry) = cursor.next_entry()? {
            prop_index_bytes += (entry.key().len() + entry.value().len()) as u64;
        }
        Ok(SpaceReport {
            node_records: sum_records(CfId::Nodes)?,
            edge_records: sum_records(CfId::Edges)?,
            // fixed key/value widths (tables.rs): out/in_adj 20+8, out_pair 28+0
            b_adjacency: (lease.entry_count(CfId::OutAdj)? + lease.entry_count(CfId::InAdj)?) * 28,
            e_pair_index: lease.entry_count(CfId::OutPair)? * 28,
            degree_counters: lease.entry_count(CfId::Degree)? * 21
                + lease.entry_count(CfId::SelfLoopDegree)? * 20,
            label_index: lease.entry_count(CfId::LabelIndex)? * 12,
            stats_meta: (lease.entry_count(CfId::StatLabelCount)?
                + lease.entry_count(CfId::StatReltypeCount)?)
                * 12
                + meta_bytes,
            prop_index: prop_index_bytes,
        })
    }

    /// Open an existing database, restoring its UUID and `commit_seq` (reopen = same lineage).
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::open_with_limits(path, WriteLimits::default())
    }

    /// Open with explicit bounded-write caps (see [`WriteLimits`]).
    pub fn open_with_limits(
        path: impl AsRef<Path>,
        limits: WriteLimits,
    ) -> Result<Self, StorageError> {
        Self::open_with_limits_and_sink(path, limits, Box::new(NoopEffectsSink))
    }

    /// Open with explicit bounded-write caps **and** a post-commit effects consumer.
    pub fn open_with_limits_and_sink(
        path: impl AsRef<Path>,
        limits: WriteLimits,
        effects_sink: Box<dyn EffectsSink>,
    ) -> Result<Self, StorageError> {
        Self::open_with_config(path, limits, MemoryConfig::default(), effects_sink)
    }

    /// Open with explicit bounded-write caps, an explicit [`MemoryConfig`] (ADR-070), **and** a
    /// post-commit effects consumer. Uses the default [`RecoveryConfig`]; rejects an invalid
    /// `MemoryConfig` with [`StorageError::MemoryConfigInvalid`] before touching the filesystem.
    /// [`Database::open_with_recovery_config`] is the most general constructor.
    pub fn open_with_config(
        path: impl AsRef<Path>,
        limits: WriteLimits,
        memory: MemoryConfig,
        effects_sink: Box<dyn EffectsSink>,
    ) -> Result<Self, StorageError> {
        Self::open_with_recovery_config(
            path,
            limits,
            memory,
            RecoveryConfig::default(),
            effects_sink,
        )
    }

    /// [`Database::open_with_config`] with an explicit [`RecoveryConfig`], validated with the
    /// memory budget before the filesystem is touched
    /// ([`StorageError::MemoryConfigInvalid`]). The value applies to this open only.
    pub fn open_with_recovery_config(
        path: impl AsRef<Path>,
        limits: WriteLimits,
        memory: MemoryConfig,
        recovery: RecoveryConfig,
        effects_sink: Box<dyn EffectsSink>,
    ) -> Result<Self, StorageError> {
        let governor = MemoryGovernor::new(memory.total_ceiling);
        Self::open_inner(
            path.as_ref(),
            limits,
            memory,
            recovery,
            effects_sink,
            None,
            governor,
        )
    }

    /// [`Database::open_reported_with_config`] with every setting at its default and the given
    /// budget.
    pub fn open_reported(
        path: impl AsRef<Path>,
        budget: RecoveryBudget,
    ) -> Result<(Self, OpenReport), OpenReportError> {
        Self::open_reported_with_config(
            path,
            WriteLimits::default(),
            MemoryConfig::default(),
            RecoveryConfig::default(),
            Box::new(NoopEffectsSink),
            budget,
        )
    }

    /// Opens as [`Database::open_with_recovery_config`] does, and reports what the open saw: the
    /// time of the native open attempt (replay included) and the bytes of log in front of it, each
    /// against `budget`, and the disk headroom after it. The budget is reported and never
    /// enforced. Only this form walks the log files and reads the clock; an ordinary open does
    /// neither. A failed open returns the error an ordinary open would have, with how far it got.
    pub fn open_reported_with_config(
        path: impl AsRef<Path>,
        limits: WriteLimits,
        memory: MemoryConfig,
        recovery: RecoveryConfig,
        effects_sink: Box<dyn EffectsSink>,
        budget: RecoveryBudget,
    ) -> Result<(Self, OpenReport), OpenReportError> {
        let mut seen = OpenObservation::new();
        let governor = MemoryGovernor::new(memory.total_ceiling);
        let opened = Self::open_inner(
            path.as_ref(),
            limits,
            memory,
            recovery,
            effects_sink,
            Some(&mut seen),
            governor,
        );
        match opened {
            Ok(db) => {
                let headroom = db.core.owner.store_headroom(&db.core.path);
                Ok((db, OpenReport::new(&seen, headroom, budget)))
            }
            Err(error) => Err(OpenReportError::new(error, &seen, budget)),
        }
    }

    /// The one open both forms share. `observe` is `None` for an ordinary open.
    fn open_inner(
        path: &Path,
        limits: WriteLimits,
        memory: MemoryConfig,
        recovery: RecoveryConfig,
        effects_sink: Box<dyn EffectsSink>,
        observe: Option<&mut OpenObservation>,
        governor: MemoryGovernor,
    ) -> Result<Self, StorageError> {
        Self::open_admitted(
            path,
            limits,
            memory,
            recovery,
            effects_sink,
            observe,
            governor,
            |_| {},
            |_| {},
        )
    }

    /// The open behind [`Database::open_inner`] and the test seams, which differ only in the store
    /// options and in what the owner is given before it writes its open record.
    #[allow(clippy::too_many_arguments)]
    fn open_admitted(
        path: &Path,
        limits: WriteLimits,
        memory: MemoryConfig,
        recovery: RecoveryConfig,
        effects_sink: Box<dyn EffectsSink>,
        observe: Option<&mut OpenObservation>,
        governor: MemoryGovernor,
        adjust: impl FnOnce(&mut StoreOptions),
        before_record: impl FnOnce(&mut SelectedDatabaseOwner),
    ) -> Result<Self, StorageError> {
        memory.validate(&limits)?;
        recovery.validate()?;
        let path = path.to_path_buf();
        let target = SelectedDatabaseLifecycle::resolve_target(&path)?;
        let admission = DatabaseAdmission::acquire(target)?;
        SelectedDatabaseLifecycle::validate_open(admission.target())?;
        let reservations = FixedReservations::take(governor, &memory)?;
        let mut options = store_options(&memory, &recovery)?;
        adjust(&mut options);
        let mut owner = SelectedDatabaseOwner::open_observed(admission.target(), options, observe)?;
        let target_kind = admission.target().kind();
        let uuid = {
            let snapshot = owner.begin_read()?;
            validate_metadata_identity(&snapshot, target_kind)?;
            let uuid = DatabaseId(
                crate::read::meta_u128(&snapshot, M_UUID)?
                    .ok_or(StorageError::Corrupt("missing uuid".into()))?,
            );
            for family in CfId::ALL {
                snapshot.validate_family(family)?;
            }
            uuid
        };
        // Admission has made its rejections, so a store it refuses gets no record. Writing the record
        // can still fail the open, after it has written.
        before_record(&mut owner);
        owner.record_open()?;
        let path = admission.target().lock_identity().to_path_buf();
        let path_lock = admission.into_path_lock();
        Ok(Self::assemble(
            owner,
            uuid,
            path,
            Configured {
                limits,
                thresholds: memory.thresholds,
            },
            reservations,
            effects_sink,
            path_lock,
        ))
    }

    fn assemble(
        owner: SelectedDatabaseOwner,
        uuid: DatabaseId,
        path: PathBuf,
        configured: Configured,
        reservations: FixedReservations,
        effects_sink: Box<dyn EffectsSink>,
        path_lock: PathLock,
    ) -> Self {
        let FixedReservations {
            governor,
            cache: cache_reservation,
            dict,
        } = reservations;
        let Configured { limits, thresholds } = configured;
        Database {
            core: Arc::new(DatabaseInner {
                owner,
                uuid,
                path,
                gate: WriteGate::new(limits.max_write_waiters, governor.clone()),
                governor,
                _cache_reservation: cache_reservation,
                dict,
                limits,
                thresholds,
                effects_sink,
                _path_lock: path_lock,
                txn_registry: TxnRegistry::new(limits.max_open_read_txns),
                scheduler_hook: Mutex::new(None),
                scheduler_gate: SchedulerGate::default(),
                serving_claim: ActiveServiceClaim::new(),
                post_commit_wakes: AtomicU64::new(0),
                seg_gate: Arc::new(SegmentGate::new()),
                #[cfg(any(test, feature = "fault-injection"))]
                batch_gate: SegmentGate::new(),
                #[cfg(any(test, feature = "fault-injection"))]
                prune_gap_hook: Mutex::new(None),
                #[cfg(any(test, feature = "fault-injection"))]
                reclaim_gap_hook: Mutex::new(None),
                #[cfg(any(test, feature = "fault-injection"))]
                maintenance_park: segment_budget::Park::default(),
                #[cfg(any(test, feature = "fault-injection"))]
                segment_probe: Arc::default(),
                resume: ResumePositions::default(),
                backup_claim: AtomicBool::new(false),
                #[cfg(any(test, feature = "fault-injection"))]
                segment_log: Mutex::new(SegmentLog::default()),
                #[cfg(test)]
                fail_store_begin_write: AtomicBool::new(false),
                #[cfg(any(test, feature = "fault-injection"))]
                refuse_next_maintenance: AtomicBool::new(false),
                #[cfg(any(test, feature = "fault-injection"))]
                due_batch_capacity: AtomicUsize::new(0),
                #[cfg(any(test, feature = "fault-injection"))]
                due_batches: AtomicU64::new(0),
            }),
        }
    }

    /// Arm the test-only in-segment barrier: the next index-job segment blocks until released.
    pub fn arm_segment_gate_for_test(&self) {
        self.core.seg_gate.arm();
    }

    /// How many segments have blocked on the armed test barrier (observability for the unit tests).
    pub fn segment_gate_arrivals_for_test(&self) -> u64 {
        self.core.seg_gate.arrivals()
    }

    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn segment_gate_for_test(&self) -> SegmentGateForTest {
        SegmentGateForTest(Arc::clone(&self.core.seg_gate))
    }

    /// How many discovery attempts the scheduler has made so far, whether the batch was collected or
    /// refused.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn due_batches_for_test(&self) -> u64 {
        self.core.due_batches.load(Ordering::Acquire)
    }

    /// Replaces the scheduler's discovery batch size (zero restores the production size).
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn set_due_batch_capacity_for_test(&self, capacity: usize) {
        self.core
            .due_batch_capacity
            .store(capacity, Ordering::Release);
    }

    /// Lets the segments now blocked at the in-segment barrier run, keeping it armed for the next.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn pass_segment_gate_for_test(&self) {
        self.core.seg_gate.pass_arrived();
    }

    /// Arms the barrier between discovery batches: the scheduler parks before collecting each batch,
    /// holding neither a snapshot nor the write lane, so a test can commit while a sweep is under way.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn arm_batch_gate_for_test(&self) {
        self.core.batch_gate.arm();
    }

    /// How many times the scheduler has parked at the barrier between batches.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn batch_gate_arrivals_for_test(&self) -> u64 {
        self.core.batch_gate.arrivals()
    }

    /// Lets the scheduler past the parks so far, keeping the barrier armed for the next.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn pass_batch_gate_for_test(&self) {
        self.core.batch_gate.pass_arrived();
    }

    /// Disarms the barrier between batches and frees a parked scheduler.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn release_batch_gate_for_test(&self) {
        self.core.batch_gate.release();
    }

    /// The scheduler's point between discovery batches (a no-op outside tests).
    pub(crate) fn between_batches(&self) {
        #[cfg(any(test, feature = "fault-injection"))]
        self.core.batch_gate.wait_if_armed();
    }

    /// Makes the next maintenance admission (a segment, reclamation or pruning) fail as a queued
    /// writer the governor cannot hold; one-shot.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn refuse_next_maintenance_admission_for_test(&self) {
        self.core
            .refuse_next_maintenance
            .store(true, Ordering::Release);
    }

    /// The next pruning call that captured something and, if it reports, reserved its report slot
    /// runs `hook` before it first asks for the write lane, holding no snapshot and no permit. A
    /// call that stops earlier leaves the hook armed.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn arm_prune_gap_hook_for_test(&self, hook: impl FnOnce(&Database) + Send + 'static) {
        self.arm_prune_gap_hook_at_for_test(0, hook);
    }

    /// The next reclamation call that listed something and, if it reports, reserved its report slot
    /// runs `hook` before it first asks for the write lane, holding no snapshot and no permit. A
    /// call that stops earlier leaves the hook armed.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn arm_reclaim_gap_hook_for_test(&self, hook: impl FnOnce(&Database) + Send + 'static) {
        self.arm_reclaim_gap_hook_at_for_test(0, hook);
    }

    /// [`Database::arm_reclaim_gap_hook_for_test`] for the gap after `chunks` committed chunks of a
    /// reclamation call.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn arm_reclaim_gap_hook_at_for_test(
        &self,
        chunks: u64,
        hook: impl FnOnce(&Database) + Send + 'static,
    ) {
        *self.core.reclaim_gap_hook.lock().unwrap() = Some((chunks, Box::new(hook)));
    }

    /// [`Database::arm_prune_gap_hook_for_test`] for the gap after `chunks` committed chunks of a
    /// pruning call.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn arm_prune_gap_hook_at_for_test(
        &self,
        chunks: u64,
        hook: impl FnOnce(&Database) + Send + 'static,
    ) {
        *self.core.prune_gap_hook.lock().unwrap() = Some((chunks, Box::new(hook)));
    }

    /// Parks the next maintenance transaction once, its writes done and neither committed nor rolled
    /// back. It reports on the receiver and goes on when the sender is used or dropped, or after a
    /// minute.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn park_next_maintenance_commit_for_test(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        self.core.maintenance_park.arm()
    }

    /// Parks the next segment to have reserved its lists, as
    /// [`Database::park_next_maintenance_commit_for_test`] parks a commit.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn park_next_staged_segment_for_test(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        self.core.segment_probe.staged.arm()
    }

    /// Starts waiting for a segment's list reservation to be refused; only the first is kept.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn arm_segment_refusal_record_for_test(&self) {
        self.core.segment_probe.arm_refusal();
    }

    /// The refusal recorded and the `JobStaging` total at that moment, disarming the record.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn take_segment_refusal_for_test(&self) -> Option<(grax_core::ResourceLimit, usize)> {
        self.core.segment_probe.take_refusal()
    }

    /// [`Database::prune_index_job_history`] with a caller's token on the wait for the write lane.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn prune_index_job_history_controlled_for_test(
        &self,
        cancel: &CancellationToken,
    ) -> Result<u64, StorageError> {
        self.prune_reporting(Some(cancel))
    }

    /// [`Database::reclaim_failed_generations`] with a caller's token on the wait for the write
    /// lane.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn reclaim_failed_generations_controlled_for_test(
        &self,
        cancel: &CancellationToken,
    ) -> Result<Vec<IndexJobId>, StorageError> {
        self.reclaim_reporting(Some(cancel))
    }

    /// Records, once, the `JobStaging` total held as the next pruning or reclamation transaction of
    /// this thread ends, its permit still held.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn arm_staging_at_write_end_for_test() {
        segment_budget::arm_write_end();
    }

    /// Consumes that record; `None` if no such transaction ended.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn take_staging_at_write_end_for_test() -> Option<usize> {
        segment_budget::take_write_end()
    }

    /// Release the test-only in-segment barrier (disarm + wake the blocked segment).
    pub fn release_segment_gate_for_test(&self) {
        self.core.seg_gate.release();
    }

    /// Arm the test-only fault hook: the next `begin_write_with_permit` fails at the store
    /// begin-write step after acquiring the permit (one-shot).
    #[cfg(test)]
    pub(crate) fn arm_store_begin_write_failure_for_test(&self) {
        self.core
            .fail_store_begin_write
            .store(true, Ordering::Release);
    }

    /// Arm the crate-only one-shot dictionary-cache publication-panic seam (Slice 04c): the next
    /// `DictCache::publish` panics between its forward and reverse inserts. Test builds only.
    #[cfg(test)]
    pub(crate) fn arm_cache_publish_panic_for_test(&self) {
        self.core.dict.arm_publish_panic_for_test();
    }

    /// Current reserved dictionary-cache bytes and the fixed budget (test-only accounting observers).
    #[cfg(test)]
    pub(crate) fn dict_cache_used_bytes_for_test(&self) -> usize {
        self.core.dict.used_bytes_for_test()
    }
    #[cfg(test)]
    pub(crate) fn dict_cache_budget_bytes_for_test(&self) -> usize {
        self.core.dict.budget_bytes_for_test()
    }

    // ---- index-scheduler singleton claim + post-commit wake seam (Slice 02) ------------------

    /// Take the backend's singleton scheduler claim, registering `shared` as the post-commit wake
    /// target. Race-free (one mutex): a second live registration is refused with
    /// [`StorageError::SchedulerAlreadyRunning`] *before* the caller reserves budget or spawns a
    /// thread. A previously-registered-but-now-dropped scheduler leaves an expired `Weak`, which is
    /// treated as free (its owner released the claim on drop; this is a defensive backstop).
    pub(crate) fn try_register_scheduler(
        &self,
        shared: &Arc<SchedulerShared>,
    ) -> Result<(), StorageError> {
        let mut hook = self.core.scheduler_hook.lock().unwrap();
        if let Some(existing) = hook.as_ref() {
            if existing.strong_count() > 0 {
                return Err(StorageError::SchedulerAlreadyRunning);
            }
        }
        *hook = Some(Arc::downgrade(shared));
        Ok(())
    }

    /// Release the singleton scheduler claim. Called exactly once when the scheduler is dropped;
    /// idempotent (clearing an already-empty hook is a no-op).
    pub(crate) fn unregister_scheduler(&self) {
        *self.core.scheduler_hook.lock().unwrap() = None;
    }

    pub(crate) fn scheduler_gate(&self) -> &SchedulerGate {
        &self.core.scheduler_gate
    }

    /// Whether the index scheduler is paused, as it is while a compaction or a backup runs: true
    /// from the moment a pause is asked for, when a tick may still be finishing, until the last
    /// pause ends.
    pub fn scheduler_paused(&self) -> bool {
        self.core.scheduler_gate.paused()
    }

    /// Whether new reads are refused for maintenance: true from the moment a compaction closes
    /// them until it admits them again, and for good when a seal keeps them closed. Answers from
    /// the transaction registry alone and never calls the engine.
    pub fn reads_held_by_maintenance(&self) -> bool {
        self.core.txn_registry.reads_held()
    }

    /// Number of post-commit scheduler wakes published — DDL registrations plus foreground mutations
    /// that created cleanup work (Slice 02 observability/tests); published by the commit path via
    /// `DatabaseInner::publish_scheduler_wake`.
    pub fn post_commit_wake_count(&self) -> u64 {
        self.core.post_commit_wakes.load(Ordering::Acquire)
    }

    /// Passive, read-only snapshot of the one shared write gate's grant activity (Slice 20.1,
    /// ADR-025): total and per-class grant counts plus each class's most-recent grant sequence.
    /// Diagnostic introspection for deterministic fairness tests; it neither exposes nor can acquire
    /// the crate-private write gate.
    pub fn write_gate_turns(&self) -> crate::gate::WriteGateTurns {
        self.core.gate.turns()
    }

    /// Passive, read-only snapshot of the one shared write gate's current queue composition (Slice
    /// 20.1): queued foreground count and whether the reserved maintenance slot is queued. Diagnostic
    /// introspection for deterministic fairness tests; it neither exposes nor can acquire the gate.
    pub fn write_gate_waiters(&self) -> crate::gate::WriteGateWaiters {
        self.core.gate.waiters()
    }

    /// The persisted lineage UUID.
    pub fn database_id(&self) -> DatabaseId {
        self.core.uuid
    }

    /// The last durable `commit_seq`. Auto-commit convenience: opens one **counted** read snapshot
    /// (admission-checked against `max_open_read_txns`), reads, and releases it.
    pub fn commit_seq(&self) -> Result<u64, StorageError> {
        self.snapshot_read()?.commit_seq()
    }

    /// Open the explicit owned snapshot-backed read product.
    pub fn snapshot_read(&self) -> Result<SnapshotRead, StorageError> {
        Ok(SnapshotRead::new(self.lease_snapshot()?))
    }

    /// Open a **counted** snapshot lease with cap-safe admission ordering (durability.md §5;
    /// Slice 01): (1) atomically reserve a `max_open_read_txns` slot **before** touching the
    /// backend, so concurrent callers can never transiently open more snapshots than the cap; (2)
    /// open the selected snapshot; (3) capture and record its visible `commit_seq`; (4) hand the
    /// completed lease its slot. Any error or panic between the reservation and the completed lease
    /// releases the slot exactly once (RAII [`ReadSlotGuard`]), so a failed open never leaks a
    /// slot. The returned lease owns an `Arc<DatabaseInner>`, so the backend/path lock/registry
    /// outlive every `Database` clone.
    fn lease_snapshot(&self) -> Result<SnapshotLease, StorageError> {
        let reg_id = self.core.txn_registry.reserve_read()?; // step 1: authoritative, cap-checked reserve
        let guard = ReadSlotGuard {
            registry: &self.core.txn_registry,
            reg_id,
            committed: false,
        };
        let probe = self.core.owner.begin_read()?; // step 2: open snapshot (may error/panic)

        // step 3: capture the visible commit_seq through the neutral boundary. `R = ()` because no
        // pin exists yet; the raw transaction is reclaimed immediately below and rewrapped with the
        // real retention token once the pin exists.
        let commit_seq = crate::read::meta_u64(&probe, M_COMMIT_SEQ)?;
        let txn = probe.into_txn();
        self.core.txn_registry.record_commit_seq(reg_id, commit_seq);
        // The one registration + `DatabaseInner`/path ownership live in a shared, reference-counted
        // pin. The lease and every snapshot-backed cursor derived from this view hold a clone of this
        // `Arc`; a selected traversal gives its share up at its own terminal result (exhaustion or
        // its first engine or range error) or when it drops. The slot is unregistered when the last
        // share goes, and a forgotten unfinished cursor keeps it.
        let pin = guard.into_pin(Arc::clone(&self.core)); // step 4: slot ownership transfers to the pin
        Ok(SnapshotLease {
            snapshot: SelectedSnapshot::new(txn, pin),
            commit_seq,
        })
    }

    /// A [`Catalog`](crate::Catalog) reading through a fresh snapshot, with the shared dictionary
    /// cache as a fast path (ADR-041).
    ///
    /// Not a snapshot-faithful source: the cache can hold names committed after this catalog's
    /// snapshot opened, so a catalog held across a commit may resolve them, and it may miss a name
    /// whose publication was skipped. For
    /// one coherent state, hold [`Database::snapshot_read`] and read through
    /// [`RefCatalog`](crate::RefCatalog). The catalog keeps its snapshot's read slot until dropped.
    pub fn catalog(&self) -> Result<StoreCatalog<'_, 'static>, StorageError> {
        Ok(StoreCatalog::from_snapshot(
            &self.core.dict,
            self.snapshot_read()?,
        ))
    }

    /// Begin an explicit, registered read transaction: reserves a `max_open_read_txns` slot
    /// atomically **before** opening a snapshot (a full registry refuses with `Busy`), captures the
    /// visible `commit_seq` at open, and registers in the shared handle registry. The slot is
    /// unregistered when the last retained share of the snapshot goes: the handle's own, or that of
    /// an unfinished cursor derived from it, whichever finishes or drops last.
    pub fn begin_read(&self) -> Result<ReadTxn, StorageError> {
        let lease = self.lease_snapshot()?;
        let commit_seq = lease.commit_seq();
        Ok(ReadTxn {
            snapshot: Some(SnapshotRead::new(lease)),
            commit_seq,
        })
    }

    /// The owner's lease counts, for tests that prove a path released everything it opened.
    #[cfg(test)]
    pub(crate) fn lease_observation_for_test(&self) -> crate::kv::owner::LeaseObservation {
        self.core.owner.lease_observation_for_test()
    }

    /// Read leases opened so far, released or not, for tests that prove a refusal made no read.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn reads_opened_for_test(&self) -> u64 {
        self.core.owner.leases_opened_for_test()
    }

    /// Leased snapshot iterators requested on the owner so far, for tests that prove a refusal came
    /// first.
    #[cfg(test)]
    pub(crate) fn iterators_opened_for_test(&self) -> u64 {
        self.core.owner.iterators_opened_for_test()
    }

    /// How many times a maintenance run has decided to park until the open reads end. A waiter
    /// counted here may not be asleep yet, and a wake sent from now on is remembered.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn read_drain_waits_for_test(&self) -> u64 {
        self.core.txn_registry.drain_waits()
    }

    /// How many times a run has read the figures of a maintenance report.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn maintenance_figure_reads_for_test(&self) -> u64 {
        self.core.owner.figure_reads_for_test()
    }

    /// Number of currently-open registered read handles (introspection/tests).
    pub fn open_read_txn_count(&self) -> u64 {
        self.core.txn_registry.open_read_count()
    }

    /// Whether a write handle is currently registered (introspection/tests; P7's exclusive-drain
    /// seam reads this too).
    pub fn write_txn_active(&self) -> bool {
        self.core.txn_registry.write_active()
    }

    // ---- Mutation Coordinator: explicit WriteTxn + auto-commit wrappers ---------------------

    /// Begin an explicit multi-statement write transaction (holds the write lane until
    /// commit/rollback/drop). Reads via [`WriteTxn::local_read`] observe the txn's own uncommitted
    /// writes (read-your-own-writes, ADR-065); `commit_seq` advances by one at commit. This is the
    /// uncancelled/no-deadline embedded convenience wrapper over the one controlled write machinery
    /// (an inert control context) — there is no second gate or bypass path.
    ///
    /// Once a failure has said the store can no longer write, this and every other write entrance
    /// answer [`StorageError::WriteRefused`] until the store is reopened.
    pub fn begin_write(&self) -> Result<WriteTxn<'_>, StorageError> {
        self.core.owner.admit_write()?;
        let permit = self
            .core
            .gate
            .acquire(WriterClass::Foreground, None, None)?;
        self.begin_write_with_permit(permit, None, None)
    }

    /// Begin an explicit write transaction that is cancellable and/or deadline-bounded *while waiting
    /// for the shared write lane* (Phase 5 Slice 03, ADR-025/037/049). A cancelled token or expired
    /// deadline observed before the permit is acquired fails with typed [`StorageError::Cancelled`] /
    /// [`StorageError::DeadlineExceeded`] and never mutates, except that once the store can no longer
    /// write the answer is [`StorageError::WriteRefused`], whatever the token or deadline says. The
    /// same token/deadline is re-checked
    /// **once**, immediately before durable commit begins in [`WriteTxn::commit`]; once the durable
    /// commit/fsync starts it is never interrupted or reinterpreted (a durable success is never turned
    /// into cancellation/timeout). Uses the identical permit and commit machinery as [`begin_write`],
    /// only with a live control context.
    ///
    /// [`begin_write`]: Database::begin_write
    ///
    /// The raw write gate and permit are crate-private (Slice 03): a dependency crate cannot construct
    /// a gate, forge a permit, or acquire the lane directly — the controlled `Database` methods are the
    /// only entrance. This is enforced at the type boundary:
    ///
    /// ```compile_fail
    /// // `WriteGate`/`WritePermit` are not exported by `grax-storage`, so neither path resolves.
    /// let _gate = grax_storage::WriteGate::new(4);
    /// let _permit: grax_storage::WritePermit = unimplemented!();
    /// ```
    pub fn begin_write_controlled(
        &self,
        cancel: &CancellationToken,
        deadline: Option<Deadline>,
    ) -> Result<WriteTxn<'_>, StorageError> {
        self.core.owner.admit_write()?;
        let permit = self
            .core
            .gate
            .acquire(WriterClass::Foreground, Some(cancel), deadline)?;
        self.begin_write_with_permit(permit, Some(cancel.clone()), deadline)
    }

    /// Claims the write lane's reserved maintenance slot (bypasses the foreground waiter bound;
    /// still fair-FIFO once queued) for a maintenance transaction. Not `pub` — the only callers are
    /// the maintenance drivers; a maintenance slot is not something arbitrary multi-statement
    /// callers should be able to claim. `cancel` makes only the lane **wait**
    /// cancellable: the scheduler passes its tick's token so a maintenance acquisition still
    /// queued when a shutdown or a pause is asked for is removed promptly instead of blocking behind a
    /// foreground writer; `None` leaves the wait uncancellable. An already-acquired permit is
    /// unaffected either way: a commit once begun is not interrupted, and its result is never
    /// reinterpreted as a cancellation or an expiry. A failure before the engine's commit changed
    /// nothing; an error from that commit leaves the outcome unknown.
    ///
    /// Maintenance writes are exempt from pending-batch charging: no pending-batch bytes are
    /// reserved from the governor for them. An index segment's pending bytes are bounded by the write
    /// limits, and it reserves the list it stages (cleanup keys, backfill node ids) under
    /// `MemoryOwner::JobStaging`, so it needs that many free governor bytes; a scheduler-sized
    /// segment takes only what the governor can hold. Pruning reserves its list of candidates the
    /// same way, whole, and keeps it between its chunks, and reclaim does the same with its lists of
    /// generations and new job ids. Each chunk of pruning or reclaim is held to the mutation and
    /// byte limits. Admission and the waiter-charge refusal are unchanged, so a maintenance writer
    /// that must queue can still be refused.
    fn begin_maintenance_write_maybe_controlled(
        &self,
        cancel: Option<&CancellationToken>,
    ) -> Result<WriteTxn<'_>, StorageError> {
        #[cfg(any(test, feature = "fault-injection"))]
        if self
            .core
            .refuse_next_maintenance
            .swap(false, Ordering::AcqRel)
        {
            return Err(StorageError::Resource(grax_core::ResourceLimit {
                owner: MemoryOwner::WriteWaiter,
                requested: crate::gate::WAITER_BYTES,
                in_use: self.core.governor.in_use(),
                cap: self.core.governor.cap(),
            }));
        }
        self.core.owner.admit_write()?;
        let permit = self
            .core
            .gate
            .acquire(WriterClass::Maintenance, cancel, None)?;
        // The token gates only the *wait*: an acquired maintenance segment is never cancelled
        // mid-flight, so the returned txn carries an INERT commit context (`None`). A commit once
        // begun is not interrupted, and its result is never reinterpreted as a cancellation or an
        // expiry (ADR-037/049). A failure before the engine's commit changed nothing; an error from
        // that commit leaves the outcome unknown.
        self.begin_write_with_permit(permit, None, None)
    }

    fn begin_write_with_permit(
        &self,
        permit: crate::gate::WritePermit,
        cancel: Option<CancellationToken>,
        deadline: Option<Deadline>,
    ) -> Result<WriteTxn<'_>, StorageError> {
        // Test-only: simulate the store write transaction failing to open *after* the permit was
        // acquired. Returning here drops `permit` (releasing the lane) and never registers a txn —
        // proving a post-acquire open failure leaks no permit or accounting. Absent in production.
        #[cfg(test)]
        if self
            .core
            .fail_store_begin_write
            .swap(false, Ordering::AcqRel)
        {
            drop(permit);
            return Err(StorageError::Io(
                "injected store begin_write failure (test)".to_string(),
            ));
        }
        // The latch may have been set while this writer waited for the permit.
        self.core.owner.admit_write()?;
        let session = self.core.owner.begin_write()?;
        let reg_id = self.core.txn_registry.register(TxnKind::Write, 0)?;
        Ok(WriteTxn {
            session: Some(session),
            pending: std::cell::RefCell::new(None),
            _permit: permit,
            dict: &self.core.dict,
            governor: &self.core.governor,
            limits: self.core.limits,
            effects_sink: self.core.effects_sink.as_ref(),
            overlay: Default::default(),
            mutation_count: std::cell::Cell::new(0),
            byte_count: std::cell::Cell::new(0),
            poisoned: std::cell::RefCell::new(None),
            ingest_active: std::cell::Cell::new(false),
            effects: std::cell::RefCell::new(CommitEffectsAccum::default()),
            registry: &self.core.txn_registry,
            reg_id,
            core: &self.core,
            wake_on_commit: std::cell::Cell::new(false),
            cancel,
            deadline,
        })
    }

    /// Number of writers currently queued for the shared write lane (foreground + maintenance).
    /// Narrow read-only introspection for deterministic tests and later metrics — it cannot forge a
    /// ticket, release another writer, or acquire the lane.
    pub fn write_waiter_count(&self) -> usize {
        self.core.gate.waiter_count()
    }

    /// Bytes currently reserved on the shared governor for queued write waiters
    /// (`MemoryOwner::WriteWaiter`). Returns to zero when no writer is queued. Introspection only.
    pub fn write_waiter_reserved_bytes(&self) -> usize {
        self.core.governor.in_use_by(MemoryOwner::WriteWaiter)
    }

    /// Auto-commit node create.
    pub fn create_node(
        &self,
        labels: Vec<LabelId>,
        props: PropMap,
    ) -> Result<NodeId, StorageError> {
        let w = self.begin_write()?;
        let id = w.create_node(labels, props)?;
        w.commit()?;
        Ok(id)
    }

    /// Auto-commit edge create (validates endpoints).
    pub fn create_edge(
        &self,
        src: NodeId,
        dst: NodeId,
        ty: RelTypeId,
        props: PropMap,
    ) -> Result<EdgeId, StorageError> {
        let w = self.begin_write()?;
        let id = w.create_edge(src, dst, ty, props)?;
        w.commit()?;
        Ok(id)
    }

    /// Auto-commit node delete (fails with `NodeHasEdges` if edges remain).
    pub fn delete_node(&self, node: NodeId) -> Result<(), StorageError> {
        let w = self.begin_write()?;
        w.delete_node(node)?;
        w.commit()?;
        Ok(())
    }

    /// Auto-commit detach-delete (removes incident edges in the same commit).
    pub fn detach_delete(&self, node: NodeId) -> Result<(), StorageError> {
        let w = self.begin_write()?;
        w.detach_delete(node)?;
        w.commit()?;
        Ok(())
    }

    /// Auto-commit edge delete.
    pub fn delete_edge(&self, edge: EdgeId) -> Result<(), StorageError> {
        let w = self.begin_write()?;
        w.delete_edge(edge)?;
        w.commit()?;
        Ok(())
    }

    /// Auto-commit add a label to a node.
    pub fn add_label(&self, node: NodeId, label: LabelId) -> Result<(), StorageError> {
        let w = self.begin_write()?;
        w.add_label(node, label)?;
        w.commit()?;
        Ok(())
    }

    /// Auto-commit remove a label from a node.
    pub fn remove_label(&self, node: NodeId, label: LabelId) -> Result<(), StorageError> {
        let w = self.begin_write()?;
        w.remove_label(node, label)?;
        w.commit()?;
        Ok(())
    }

    /// `CREATE INDEX` on `(label, prop)` (P3 scope item 6, ADR-060): registers a fresh `Building`
    /// generation and returns its `IndexJobId`. Errors [`StorageError::IndexAlreadyExists`] if the
    /// current definition is already `Building`/`Online`; retries transparently (a fresh
    /// `IndexId`/`Generation`, the old one retired to `Dropping`) if it is `Failed`. V1 DDL is
    /// auto-commit only — this is the sole entry point; there is no `WriteTxn::create_index`.
    pub fn create_index(
        &self,
        label: LabelId,
        prop: PropKeyId,
    ) -> Result<IndexJobId, StorageError> {
        let w = self.begin_write()?;
        let job_id = w.create_index_impl(label, prop)?;
        // `apply_create_index` flagged `scheduler_work`, so the wake fires from inside `commit()` at
        // the authoritative commit boundary (Slice 02) — never here. A failed registration or failed
        // commit returns above via `?` and never reaches a wake, so no work that did not durably land
        // is ever advertised.
        w.commit()?;
        Ok(job_id)
    }

    /// Name-aware `CREATE INDEX` auto-commit primitive (Phase 5 Slice 04a, ADR-041/048/060): in
    /// **one** write transaction — a single `WriteGate` acquisition —
    /// resolve or intern the `label` and `prop` names, register the ADR-060 generation/catalog/job,
    /// and capture the exact typed job record; then commit exactly once and return the typed
    /// [`IndexRegistration`] only after that commit succeeds. Because names and registration share
    /// the single transaction, any failure before commit rolls both back together (no durable name
    /// is ever left with no job), and a success advances `commit_seq` by exactly one — unlike the
    /// two-transaction query path (`resolve_names` commit + `create_index` commit) this replaces in
    /// 04d.
    ///
    /// V1 DDL is auto-commit only (ADR-060): this and the numeric-id [`Database::create_index`] are
    /// the only entry points — there is no public `WriteTxn::create_index*`. The post-commit
    /// scheduler wake fires from inside [`WriteTxn::commit`] at the one authoritative commit boundary
    /// (Slice 02), never before durable commit; the dictionary overlay likewise publishes only after
    /// commit (ADR-041/048).
    pub fn create_index_named(
        &self,
        label: &str,
        prop: &str,
    ) -> Result<IndexRegistration, StorageError> {
        IndexStatement(self.begin_write()?).create(label, prop)
    }

    /// Takes the write lane for one `CREATE INDEX` or `DROP INDEX` that `cancel` or `deadline` can
    /// refuse, both while it waits and before it commits, as [`Database::begin_write_controlled`]
    /// does. The statement is planned through [`IndexStatement::view`] and then committed by it.
    pub fn begin_index_statement(
        &self,
        cancel: &CancellationToken,
        deadline: Option<Deadline>,
    ) -> Result<IndexStatement<'_>, StorageError> {
        self.begin_write_controlled(cancel, deadline)
            .map(IndexStatement)
    }

    /// `DROP INDEX` on `(label, prop)` (P3 scope item 6, ADR-060): withdraws the logical mapping,
    /// cancels an in-flight `Building` create job if there is one, and returns the cleanup job's
    /// `IndexJobId`. Errors [`StorageError::IndexNotFound`] if there is no current definition.
    pub fn drop_index(&self, label: LabelId, prop: PropKeyId) -> Result<IndexJobId, StorageError> {
        let w = self.begin_write()?;
        let job_id = w.drop_index_impl(label, prop)?;
        // The wake fires from `commit()` at the commit boundary (Slice 02); see `create_index`.
        w.commit()?;
        Ok(job_id)
    }

    /// Name-record-returning `DROP INDEX` auto-commit primitive (Phase 5 Slice 14c): in **one**
    /// write transaction — a single `WriteGate` acquisition — withdraw the current `(label, prop)`
    /// definition, cancel an in-flight `Building` create job if there is one, and capture the spawned
    /// cleanup job's exact typed [`JobRecord`]; then commit exactly once and return the typed
    /// [`IndexRegistration`] only after that commit succeeds. The DROP analogue of
    /// [`Database::create_index_named`].
    ///
    /// Unlike [`Database::drop_index`] — which returns only the [`IndexJobId`] and leaves the caller to
    /// read the record back through a **separate, fallible** post-commit snapshot — this captures the
    /// record from the registering transaction's own view, removing that two-step commit-then-read
    /// sequence entirely. So a durably-committed drop can never be turned into a failure while building
    /// its response (Principle 4 / ADR-037): there is no post-commit read that could fail (or observe a
    /// terminal row pruned between commit and fetch) after the drop has already landed. Errors
    /// [`StorageError::IndexNotFound`] if there is no current definition.
    ///
    /// V1 DDL is auto-commit only (ADR-060): the post-commit scheduler wake that `apply_drop_index`
    /// flagged fires from inside [`WriteTxn::commit`] at the one authoritative commit boundary, never
    /// before durable commit.
    pub fn drop_index_registered(
        &self,
        label: LabelId,
        prop: PropKeyId,
    ) -> Result<IndexRegistration, StorageError> {
        let w = self.begin_write()?;
        let registration = w.drop_index_registered_impl(label, prop)?;
        // `registration` is captured from the write view above but is NOT visible to any caller until
        // `commit()` returns `Ok`: a failed commit propagates via `?` here and drops it unread, so no
        // job id or record ever escapes a non-durable transaction. The scheduler wake fires from inside
        // `commit()` at the commit boundary — never here, and never before durable commit. Mirrors
        // `create_index_named` exactly.
        w.commit()?;
        Ok(registration)
    }

    /// `DROP INDEX` by name: the drop counterpart of [`Database::create_index_named`]. **One**
    /// write transaction interns or resolves both names, withdraws the definition and captures the
    /// cleanup job's record, so a drop that fails stores neither name. Errors
    /// [`StorageError::IndexNotFound`] if there is no current definition.
    ///
    /// A definition made by id can sit over names never stored; the names a drop then stores count
    /// against the same write limits as the withdrawal.
    pub fn drop_index_named(
        &self,
        label: &str,
        prop: &str,
    ) -> Result<IndexRegistration, StorageError> {
        IndexStatement(self.begin_write()?).drop_index(label, prop)
    }

    /// Run one bounded segment of `job_id`'s backfill (`Create`) or cleanup (`Drop`) work (P3 scope
    /// item 6, ADR-060): claims the `WriteGate`'s reserved maintenance slot, scans up to
    /// `batch_size` more of the job's `label_index`/`prop_index` range, commits, releases the gate.
    /// Always revalidates the job and its generation's `index_catalog` row fresh before acting, so
    /// a call against a job a concurrent `DROP INDEX` or retry has already superseded is a safe
    /// [`SegmentOutcome::NoOp`] rather than resurrected state. This is the segment primitive a
    /// scheduler (a later slice) drives repeatedly; it has no retry/backoff/queueing of its own —
    /// one call is exactly one `WriteGate` turn and one commit (or, for a `NoOp`, no commit at all).
    /// Errors [`StorageError::IndexJobNotFound`] if `job_id` names no durable `index_jobs` row,
    /// [`StorageError::InvalidArgument`] for a zero `batch_size`, [`StorageError::WriteTooLarge`]
    /// if the segment's writes (terminal bookkeeping included) would cross the database's write
    /// limits (the mutation and the byte cap both apply), [`StorageError::Resource`] if the memory
    /// governor cannot hold the list the segment stages (its entries or node ids), and
    /// [`StorageError::Corrupt`] for a stored key of the wrong shape; none of these commits anything.
    pub fn run_index_job_segment(
        &self,
        job_id: IndexJobId,
        batch_size: u64,
    ) -> Result<SegmentOutcome, StorageError> {
        self.run_index_job_segment_inner(job_id, batch_size, None, false)
    }

    /// [`Database::run_index_job_segment`] whose maintenance-slot **wait** is cancellable (Slice 03):
    /// the scheduler passes its tick's token so a segment still queued for the lane when a shutdown or
    /// a pause is asked for is dropped promptly. Once the permit is acquired, cancellation no
    /// longer affects the segment: a commit once begun is not interrupted, and its result is never
    /// reinterpreted as a cancellation or an expiry. A failure before the engine's commit changed
    /// nothing; an error from that commit leaves the outcome unknown. Crate-private: the scheduler
    /// is the only caller.
    pub(crate) fn run_index_job_segment_controlled(
        &self,
        job_id: IndexJobId,
        batch_size: u64,
        cancel: &CancellationToken,
    ) -> Result<SegmentOutcome, StorageError> {
        self.run_index_job_segment_inner(job_id, batch_size, Some(cancel), true)
    }

    fn run_index_job_segment_inner(
        &self,
        job_id: IndexJobId,
        batch_size: u64,
        cancel: Option<&CancellationToken>,
        sized: bool,
    ) -> Result<SegmentOutcome, StorageError> {
        if batch_size == 0 {
            return Err(StorageError::InvalidArgument {
                reason: "a segment must cover at least one entry",
            });
        }
        let w = self.begin_maintenance_write_maybe_controlled(cancel)?;
        // Test-only: if the in-segment barrier is armed, block here — inside a real in-flight segment
        // that already holds the maintenance write permit — until the test releases it (Slice 02
        // review). No-op (single lock check) in the common unarmed case.
        self.core.seg_gate.wait_if_armed();
        let mut budget = if sized {
            SegmentBudget::sized(w.limits)
        } else {
            SegmentBudget::new(w.limits)
        }
        .governed(&self.core.governor)?;
        #[cfg(any(test, feature = "fault-injection"))]
        {
            budget = budget.probed(&self.core.segment_probe);
        }
        // Declared after the budget, so that its pending key is dropped first on an early return.
        let mut resume = Resume::new(&self.core.resume);
        let outcome = run_index_job_segment_txn(
            w.session(),
            job_id.get(),
            batch_size,
            &mut budget,
            &mut resume,
        )?;
        // The staging reservation goes before the writer permit, on every path, so the next writer
        // to take the lane never sees it charged.
        if outcome == SegmentOutcome::NoOp {
            drop(budget);
            w.rollback();
        } else {
            // One value, the key first: even a panicking commit frees it before its reservation.
            let held = (resume, budget);
            w.commit_reporting(move |committed| {
                let held = held; // Captured whole, not field by field.
                let (resume, budget) = held;
                #[cfg(any(test, feature = "fault-injection"))]
                let applied = committed.is_ok();
                resume.settle(committed);
                // Recorded before the writer permit is released, so the log keeps commit order.
                #[cfg(any(test, feature = "fault-injection"))]
                if applied {
                    self.core
                        .segment_log
                        .lock()
                        .unwrap()
                        .record(budget.totals());
                }
                drop(budget);
            })
            // Maintenance reports the cause: what a failed commit left is its own to say.
            .map_err(|failure| failure.error)?;
        }
        Ok(outcome)
    }

    /// The key the generation's next cleanup segment starts after, if one is held.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn resume_position_for_test(
        &self,
        index_id: IndexId,
        generation: Generation,
    ) -> Option<Vec<u8>> {
        self.core.resume.get((index_id.get(), generation.get()))
    }

    /// Holds `key` as the generation's position, whether or not a segment removed it.
    ///
    /// Panics if `key` is not under the generation's prefix: resuming from another generation's
    /// key could finish this one with its entries still stored.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn plant_resume_position_for_test(
        &self,
        index_id: IndexId,
        generation: Generation,
        key: Vec<u8>,
    ) {
        assert!(
            key.starts_with(&k_gen(index_id.get(), generation.get())),
            "a planted position must be a key of its own generation"
        );
        self.core
            .resume
            .advance((index_id.get(), generation.get()), key);
    }

    /// Starts recording, on this thread, up to `capacity` list reservations as `(list, JobStaging
    /// bytes held)`, taken at the boundary after the reservation grew and before the list was
    /// allocated, and discards earlier records. `fail_scan` makes that traversal (1-based, counted
    /// from here) of a segment's list family fail with a corruption error.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn arm_staging_log_for_test(capacity: usize, fail_scan: Option<usize>) {
        segment_budget::arm_observer(capacity, fail_scan);
    }

    /// The reservations recorded since the last call; `None` if never armed or a record was lost.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn take_staging_log_for_test() -> Option<Vec<(&'static str, usize)>> {
        segment_budget::take_staging_log()
    }

    /// The most node ids a backfill segment on this thread has held at once since the last call.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn take_staged_nodes_peak_for_test() -> usize {
        segment_budget::take_staged_nodes_peak()
    }

    /// One segment exactly as the scheduler runs it, for tests that step a job one commit at a time.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn run_sized_index_job_segment_for_test(
        &self,
        job_id: IndexJobId,
        batch_size: u64,
        cancel: &CancellationToken,
    ) -> Result<SegmentOutcome, StorageError> {
        self.run_index_job_segment_controlled(job_id, batch_size, cancel)
    }

    /// Starts recording the accounted `(mutations, bytes)` of each committed maintenance segment,
    /// keeping at most `capacity` of them, and discards anything recorded before.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn arm_segment_log_for_test(&self, capacity: usize) {
        *self.core.segment_log.lock().unwrap() = SegmentLog {
            capacity: Some(capacity),
            ..SegmentLog::default()
        };
    }

    /// Every segment committed since the last call, oldest first; `None` if the log was never
    /// armed or lost a record to its capacity.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn take_segment_log_for_test(&self) -> Option<Vec<(u64, u64)>> {
        let mut log = self.core.segment_log.lock().unwrap();
        let overflowed = std::mem::take(&mut log.overflowed);
        let entries = std::mem::take(&mut log.entries);
        (log.capacity.is_some() && !overflowed).then_some(entries)
    }

    /// Every `IndexJobId` currently driving a `Building` or `Dropping` generation, read from a
    /// fresh snapshot (P3 scope item 6, ADR-060: "reopen resumes BUILDING \[and\] DROPPING ... rows").
    /// No scheduler state is consulted — this is the durable-catalog-scan recovery path itself, so a
    /// lost in-memory notification or a reopen after a crash finds exactly the same due work either
    /// way. `index_catalog` is expected to stay small (one row per live-or-dying generation, bounded
    /// by DDL activity, not graph size), so a full scan here is cheap. The list is counted, then reserved
    /// under `MemoryOwner::JobStaging`, then allocated at exactly that size, and the reservation is
    /// released as the list is returned; a governor too small to hold it is a typed `Resource` refusal,
    /// never a shorter list.
    pub fn due_index_jobs(&self) -> Result<Vec<IndexJobId>, StorageError> {
        let snapshot = self.snapshot_read()?;
        let lease = snapshot.lease();
        // Counted first, then reserved, then allocated at exactly that capacity; the reservation
        // is released when the list passes to the caller.
        let mut count = 0usize;
        for_each_due_job(lease, |_| count += 1)?;
        let bytes = count.saturating_mul(size_of::<IndexJobId>());
        let _staging = self
            .core
            .governor
            .try_reserve(MemoryOwner::JobStaging, bytes)?;
        segment_budget::observe_staging("due jobs", &self.core.governor);
        let mut out = Vec::with_capacity(count);
        for_each_due_job(lease, |job| out.push(job))?;
        Ok(out)
    }

    /// The most catalog rows one discovery batch examines.
    pub(crate) fn due_batch_capacity(&self) -> usize {
        #[cfg(any(test, feature = "fault-injection"))]
        {
            let set = self.core.due_batch_capacity.load(Ordering::Acquire);
            if set != 0 {
                return set;
            }
        }
        DUE_BATCH_JOBS
    }

    /// The scheduler's discovery: the due jobs among the next `capacity` catalog rows from `from` up
    /// to the sweep origin `until` (neither bound need name an existing row), read from one snapshot.
    /// `resume` is set to the last row examined when more rows follow, whether or not any was due,
    /// and even when the reservation is refused. The batch is counted, its exact bytes reserved under
    /// `MemoryOwner::JobStaging`, and only then allocated; the reservation lives as long as the
    /// batch. A refusal is the governor's typed error and allocates nothing.
    pub(crate) fn due_job_batch(
        &self,
        from: Option<Start>,
        until: Option<Start>,
        capacity: usize,
        resume: &mut Option<[u8; 8]>,
        skip: SkipSink<'_>,
    ) -> Result<DueBatch, StorageError> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.core.due_batches.fetch_add(1, Ordering::AcqRel);
        let snapshot = self.snapshot_read()?;
        let lease = snapshot.lease();
        let mut count = 0usize;
        *resume = walk_due_jobs(lease, from, until, capacity, &mut |_| count += 1, skip)?;
        let staged = self
            .core
            .governor
            .try_reserve(MemoryOwner::JobStaging, count * size_of::<IndexJobId>())?;
        segment_budget::observe_staging("due batch", &self.core.governor);
        let mut jobs = Vec::with_capacity(count);
        walk_due_jobs(
            lease,
            from,
            until,
            capacity,
            &mut |job| jobs.push(job),
            skip,
        )?;
        Ok(DueBatch {
            jobs,
            _staged: staged,
        })
    }

    /// Where a sweep resumes to attempt `job` again: its catalog row, from the persisted job record.
    /// `None` if the record is gone.
    pub(crate) fn catalog_start_of_job(
        &self,
        job: IndexJobId,
    ) -> Result<Option<Start>, StorageError> {
        let record = self.snapshot_read()?.index_job(job.get())?;
        Ok(record.map(|r| Start::At(k_gen(r.index_id.get(), r.generation.get()))))
    }

    /// Autonomously retire every bare `Failed` generation (one with no cleanup already driving it)
    /// to `Dropping` with a fresh cleanup job, and return the newly spawned `IndexJobId`s. Without
    /// this, a `Failed` generation's physical keys only get reclaimed if a caller happens to retry
    /// `CREATE INDEX` or run `DROP INDEX` on it later — but ADR-060 says a failed build's partial
    /// keys are "cleaned asynchronously," not "cleaned if someone asks." The background scheduler
    /// calls this every tick so discovery doesn't depend on user action.
    ///
    /// The generations to retire are listed from one snapshot before the write lane is asked for.
    /// They are retired in as many transactions as the write limits
    /// ([`WriteLimits::max_write_mutations`], [`WriteLimits::max_write_bytes`]) ask for, with the
    /// write lane released between them. Each is read again in the transaction that retires it: one
    /// that is no longer `Failed`, or whose job record is gone, is left alone. One that fails after
    /// the listing waits for the next call. With nothing to retire no write transaction is opened,
    /// but once the store can no longer write the call is refused with
    /// [`StorageError::WriteRefused`] before anything is read, whatever there is to retire.
    ///
    /// A generation whose own writes do not fit a limit is left `Failed`, with no job id taken for
    /// it, and the others are still retired. Once the whole list has been gone through, the call
    /// returns [`StorageError::WriteTooLarge`] for the first such generation. It is retired by a
    /// call made after the store is reopened with limits that admit it. While such a generation can
    /// still be listed (it is `Failed` and its job record is present), every scheduler tick whose
    /// reclamation gets as far as it, and that no other failure, pause or shutdown ends, is a
    /// refused tick: the failure count grows, the base wait doubles up to its ceiling (the jitter
    /// added to each wait can make it a quarter longer), and neither the idle count nor the
    /// completed wake is published. The rest of the tick's work, the cleanup jobs just created
    /// included, still runs unless a failure that ends the tick (one that is not a single job's
    /// own), a pause or a shutdown stops it, and a new wake cuts the wait short.
    ///
    /// The lists are held under [`MemoryOwner::JobStaging`]: eight bytes for each listed generation
    /// and four for its new job id. If both do not fit, the call is refused whole with
    /// [`StorageError::Resource`] and writes nothing. That may be temporary: where other work holds
    /// the memory, a later call can succeed at the same ceiling. Lists that do not fit even with
    /// the store otherwise idle need a larger memory ceiling, since no setting bounds how many
    /// failed generations there are, the history bound included. Both lists are kept until the last
    /// transaction, between transactions too, and the bytes for the returned ids are released as the
    /// call returns them.
    ///
    /// The listing reads and decodes every catalog row and each job record a `Failed` row names, so
    /// such a row that cannot be read fails the call before the write lane is asked for. A
    /// generation's definition is read as it is retired, so one that cannot be read fails the call
    /// there. The scheduler's own call leaves an unreadable catalog row, or a generation whose row,
    /// job record or definition cannot be decoded, alone, reports it and goes on with the rest.
    ///
    /// # Errors
    ///
    /// A failure before anything of this call's committed is returned as it is, and nothing
    /// changed, unless the engine's commit failed without proving that nothing was written. A
    /// conflict proves it (the engine turns the commit away while validating it) and counts as a
    /// failure ahead of that commit.
    /// [`StorageError::WriteTooLarge`] for a generation left `Failed` is returned only when nothing
    /// else stopped the call: as it is if nothing committed, and otherwise as
    /// [`StorageError::PartialCompletion`] with the jobs created and [`CommitOutcome::Definite`]. A
    /// later failure ahead of a commit (a refused or cancelled wait for the lane included) is
    /// returned as [`StorageError::PartialCompletion`] with the cleanup jobs the committed
    /// transactions created and [`CommitOutcome::Definite`]. Any other failure **of a commit
    /// itself** (I/O, a full device, stopped writes, corruption) is returned as
    /// [`StorageError::PartialCompletion`] with [`CommitOutcome::Unknown`], not as
    /// [`StorageError::Io`], [`StorageError::Busy`] or the like, which are its cause.
    /// [`StorageError::code`] gives the cause's code, but [`StorageError::Io`],
    /// [`StorageError::NoSpace`], [`StorageError::BackgroundFailure`] and
    /// [`StorageError::WriteStopped`] share one, so a caller that needs the exact failure or the
    /// store's health must look at the cause. The `Reclaimed` list holds the jobs of earlier
    /// commits only: those of the failed transaction are left out, even if its writes landed. On a
    /// store that is still usable, calling again is safe. A cause of [`StorageError::Corrupt`]
    /// that the engine reported means the store cannot be relied on; one from a check Grax makes
    /// on its own rows may concern one record.
    ///
    /// So that the report itself needs no further allocation or reservation, the call also holds
    /// the size of one [`StorageError`] under [`MemoryOwner::JobStaging`] from before the write
    /// lane until it returns; if that does not fit, the call is refused like the lists, with nothing
    /// written. The text of the cause may still be allocated after the commit.
    pub fn reclaim_failed_generations(&self) -> Result<Vec<IndexJobId>, StorageError> {
        self.reclaim_reporting(None)
    }

    /// The public call, with `cancel` on every wait for the write lane.
    fn reclaim_reporting(
        &self,
        cancel: Option<&CancellationToken>,
    ) -> Result<Vec<IndexJobId>, StorageError> {
        // Before the candidates are read, so a failed store answers with the refusal.
        self.core.owner.admit_write()?;
        let mut slot = None;
        match self.reclaim_failed_generations_inner(cancel, Some(&mut slot), None) {
            Ok(ids) => Ok(ids.map_or_else(Vec::new, |ids| ids.items)),
            Err(stop) => {
                // The list stays whole, so its bytes are released only with or after its buffer.
                let confirmed = stop.ids.as_ref().is_some_and(|ids| !ids.items.is_empty());
                Err(reported(stop.failure, slot, confirmed, move || {
                    let ids = stop.ids.map_or_else(Vec::new, |ids| ids.items);
                    MaintenanceProgress::Reclaimed(ids)
                }))
            }
        }
    }

    /// [`Database::reclaim_failed_generations`] whose maintenance-lane waits are cancellable; see
    /// [`Database::run_index_job_segment_controlled`]. Crate-private (scheduler only): the ids come
    /// with the reservation they are held under, to be kept until they are consumed. A failure is
    /// the raw cause, after earlier commits too.
    pub(crate) fn reclaim_failed_generations_controlled(
        &self,
        cancel: &CancellationToken,
        skip: SkipSink<'_>,
    ) -> Result<Option<StagedList<IndexJobId>>, StorageError> {
        self.reclaim_failed_generations_inner(Some(cancel), None, skip)
            .map_err(|stop| stop.failure.error)
    }

    /// Retires what one capture listed, one maintenance transaction for each chunk the write limits
    /// allow, and returns the ids of the cleanup jobs created. The lane is free between chunks.
    fn reclaim_failed_generations_inner(
        &self,
        cancel: Option<&CancellationToken>,
        report: Option<&mut Option<ReportSlot>>,
        skip: SkipSink<'_>,
    ) -> Result<Option<StagedList<IndexJobId>>, ReclaimStop> {
        let unstarted = |error: StorageError| ReclaimStop {
            ids: None,
            failure: error.into(),
        };
        let Some(mut scope) = self.capture_reclaim_scope(skip).map_err(unstarted)? else {
            return Ok(None);
        };
        if let Some(slot) = report {
            *slot = Some(report_slot(&self.core.governor).map_err(unstarted)?);
        }
        #[cfg(any(test, feature = "fault-injection"))]
        let mut chunks = 0;
        loop {
            #[cfg(any(test, feature = "fault-injection"))]
            self.run_gap_hook(&self.core.reclaim_gap_hook, chunks);
            // A refused or cancelled wait drops the frontier here, with no permit held.
            let w = match self.begin_maintenance_write_maybe_controlled(cancel) {
                Ok(w) => w,
                Err(error) => {
                    return Err(ReclaimStop {
                        ids: Some(scope.ids),
                        failure: error.into(),
                    })
                }
            };
            match Self::run_reclaim_admitted_phase(w, scope, skip)? {
                ReclaimStep::More(rest) => scope = rest,
                ReclaimStep::Done(ids) => return Ok(Some(ids)),
            }
            #[cfg(any(test, feature = "fault-injection"))]
            {
                chunks += 1;
            }
        }
    }

    /// The generations reclamation may retire, read from one snapshot, with room for the ids of
    /// their cleanup jobs. `None` if there is none.
    fn capture_reclaim_scope(
        &self,
        skip: SkipSink<'_>,
    ) -> Result<Option<ReclaimScope>, StorageError> {
        let snapshot = self.snapshot_read()?;
        if !any_catalog_row_in_state(snapshot.lease(), IndexState::Failed, skip)? {
            return Ok(None);
        }
        let mut count = 0usize;
        for_each_reclaimable(&snapshot, skip, |_| count += 1)?;
        if count == 0 {
            return Ok(None);
        }
        let mut frontier = staged_list(&self.core.governor, "reclaim frontier", count)?;
        let ids = staged_list(&self.core.governor, "reclaimed ids", count)?;
        for_each_reclaimable(&snapshot, skip, |generation| {
            frontier.items.push(generation)
        })?;
        Ok(Some(ReclaimScope {
            frontier,
            next: 0,
            ids,
            skipped: None,
        }))
    }

    /// One chunk of reclamation, under the maintenance permit: listed generations are read again
    /// and retired if they still may be, up to what fits the write limits, then one commit, or a
    /// rollback (with no `commit_seq` advance) if none was. The frontier is handed back if more of
    /// it is left, and otherwise freed while the permit is still held. The ids of this chunk are
    /// kept only if its commit succeeds. When the list is finished, a kept refusal is returned.
    fn run_reclaim_admitted_phase(
        w: WriteTxn<'_>,
        scope: ReclaimScope,
        skip: SkipSink<'_>,
    ) -> Result<ReclaimStep, ReclaimStop> {
        let ReclaimScope {
            frontier,
            mut next,
            mut ids,
            mut skipped,
        } = scope;
        let confirmed = ids.items.len();
        #[cfg(any(test, feature = "fault-injection"))]
        segment_budget::claim_write_end(w.identity());
        let chunk = retire_listed_generations(
            &w,
            &frontier.items,
            &mut next,
            &mut ids.items,
            &mut skipped,
            skip,
        );
        #[cfg(any(test, feature = "fault-injection"))]
        w.core.park_maintenance_commit();
        let failure = match chunk {
            Err(error) => {
                drop(frontier);
                error.into()
            }
            Ok(()) if ids.items.len() == confirmed => {
                drop(frontier);
                w.rollback();
                return finished_reclaim(ids, skipped);
            }
            Ok(()) => {
                let more = next < frontier.items.len();
                match w.commit_reporting(move |committed| {
                    (committed.is_ok() && more).then_some(frontier)
                }) {
                    Ok(Some(frontier)) => {
                        return Ok(ReclaimStep::More(ReclaimScope {
                            frontier,
                            next,
                            ids,
                            skipped,
                        }))
                    }
                    Ok(None) => return finished_reclaim(ids, skipped),
                    Err(failure) => failure,
                }
            }
        };
        ids.items.truncate(confirmed);
        Err(ReclaimStop {
            ids: Some(ids),
            failure,
        })
    }

    /// Delete the oldest excess **terminal** `index_jobs` rows once there are more than
    /// [`WriteLimits::max_index_job_history`] of them, and return how many were removed (P3 scope
    /// item 6, ADR-060: "Terminal rows are bounded by `max_index_job_history`; active jobs are
    /// never pruned"). `IndexJobId` allocation order is chronological order, so "oldest" is just
    /// "lowest id among the terminal ones" — no separate timestamp is needed. `Building`/`Dropping`
    /// rows are excluded from the count entirely and never removed, however old they are relative to
    /// newer terminal rows (an active job id is never "in the way" of this bound).
    ///
    /// A terminal row that a `Failed` generation's catalog row names is never removed, because
    /// [`Database::reclaim_failed_generations`] needs it. It still counts toward the bound, so the
    /// next oldest rows are removed in its place, and the history stays above the bound while such
    /// rows outnumber it.
    ///
    /// The rows go in chunks, each its own transaction and as large as
    /// [`WriteLimits::max_write_mutations`] and [`WriteLimits::max_write_bytes`] admit at one
    /// mutation and four bytes a row, and the write lane is released between them. Each chunk counts
    /// the history and reads the catalog again, so nothing is deleted below the bound and a row that
    /// has become protected stays; rows that became deletable after the call listed its candidates
    /// wait for the next call. The result counts the rows this call deleted. Under limits that admit
    /// not even one deletion, the first deletion a call attempts refuses it with
    /// [`StorageError::WriteTooLarge`], nothing deleted; a call that finds nothing to delete still
    /// returns `Ok(0)`, unless the store can no longer write, when it is refused with
    /// [`StorageError::WriteRefused`] before anything is read.
    /// A cheap read-only pre-check skips opening a write transaction on a tick where the bound
    /// already holds, which is the common case once a database is caught up.
    ///
    /// This call fails on a row it has to read and cannot. The scheduler's own call instead leaves
    /// a job record that cannot be decoded, or a terminal one under a damaged key, as it is, counts
    /// neither toward the bound, reports it and prunes the rest; while a catalog row cannot be
    /// decoded, so that any record may be one it names, it deletes nothing.
    ///
    /// The candidates for deletion are listed before the write lane is first asked for, under
    /// [`MemoryOwner::JobStaging`]: four bytes for each, held whole until the call's last chunk,
    /// between chunks too, plus, only while the list is built, four for every `Failed` catalog row
    /// with a job id, rows naming the same or a missing job included. A list that does not fit is
    /// refused whole with [`StorageError::Resource`] and nothing is deleted. That may be temporary:
    /// where other work holds the memory, a later call can succeed. To get past a list that does
    /// not fit even with the store otherwise idle, raise the memory ceiling, or reopen with a
    /// history bound high enough that only part of the backlog is above it and lower the bound in
    /// steps across reopens. A step works only if both of its moments fit: first the references
    /// plus one id, four bytes each, while the list is built; then, with the references freed, the
    /// four bytes of one id plus the report described below (the size of one [`StorageError`], 48
    /// bytes on a 64-bit build today).
    ///
    /// # Errors
    ///
    /// A failure before anything was deleted is returned as it is, and nothing changed, unless the
    /// engine's commit failed without proving that nothing was written. A conflict proves it (the
    /// engine turns the commit away while validating it) and counts as a failure ahead of that
    /// commit. Once a chunk has committed, a failure before a
    /// later chunk's engine commit (a refused or cancelled wait for the lane, a read error) is
    /// [`StorageError::PartialCompletion`] with [`CommitOutcome::Definite`] and `Pruned` counting
    /// the rows of the committed chunks; those stay deleted. Any other error from the engine's
    /// commit, on any chunk, is that wrapper with [`CommitOutcome::Unknown`], and `Pruned` counts
    /// the earlier chunks alone, which may be none. [`StorageError::code`] gives the cause's code,
    /// but [`StorageError::Io`], [`StorageError::NoSpace`], [`StorageError::BackgroundFailure`] and
    /// [`StorageError::WriteStopped`] share one, so a caller that needs the exact failure or the
    /// store's health must look at the cause. On a store that is still usable, calling again is
    /// safe. The report's bytes are held beside the list of jobs to delete.
    pub fn prune_index_job_history(&self) -> Result<u64, StorageError> {
        self.prune_reporting(None)
    }

    /// The public call, with `cancel` on every wait for the write lane.
    fn prune_reporting(&self, cancel: Option<&CancellationToken>) -> Result<u64, StorageError> {
        // Before the candidates are read, as for reclamation.
        self.core.owner.admit_write()?;
        let mut slot = None;
        self.prune_in_chunks(cancel, Some(&mut slot), None)
            .map_err(|stop| {
                reported(stop.failure, slot, stop.pruned > 0, || {
                    MaintenanceProgress::Pruned(stop.pruned)
                })
            })
    }

    /// [`Database::prune_index_job_history`] whose maintenance-lane wait is cancellable (Slice 03);
    /// see [`Database::run_index_job_segment_controlled`]. Crate-private (scheduler only).
    pub(crate) fn prune_index_job_history_controlled(
        &self,
        cancel: &CancellationToken,
        skip: SkipSink<'_>,
    ) -> Result<u64, StorageError> {
        self.prune_in_chunks(Some(cancel), None, skip)
            .map_err(|stop| stop.failure.error)
    }

    /// Deletes what one capture listed, one maintenance transaction for each chunk the write limits
    /// allow, and returns how many records this call deleted. The lane is free between chunks.
    fn prune_in_chunks(
        &self,
        cancel: Option<&CancellationToken>,
        report: Option<&mut Option<ReportSlot>>,
        skip: SkipSink<'_>,
    ) -> Result<u64, PruneStop> {
        let mut pruned = 0;
        let stopped = |pruned| move |failure| PruneStop { pruned, failure };
        let cap = self.core.limits.max_index_job_history;
        let captured = self.capture_prune_scope(cap, skip);
        let Some(scope) = captured.map_err(|e| stopped(pruned)(e.into()))? else {
            return Ok(pruned);
        };
        if let Some(slot) = report {
            let reserved = report_slot(&self.core.governor);
            *slot = Some(reserved.map_err(|e| stopped(pruned)(e.into()))?);
        }
        let mut remaining = Some(scope);
        #[cfg(any(test, feature = "fault-injection"))]
        let mut chunks = 0;
        while let Some(scope) = remaining.take() {
            #[cfg(any(test, feature = "fault-injection"))]
            self.run_gap_hook(&self.core.prune_gap_hook, chunks);
            // A refused or cancelled wait drops the list here, with no permit held.
            let w = self.begin_maintenance_write_maybe_controlled(cancel);
            let w = w.map_err(|e| stopped(pruned)(e.into()))?;
            let (deleted, rest) =
                Self::run_prune_admitted_phase(w, cap, scope, skip).map_err(stopped(pruned))?;
            pruned += deleted;
            remaining = rest;
            #[cfg(any(test, feature = "fault-injection"))]
            {
                chunks += 1;
            }
        }
        Ok(pruned)
    }

    /// Runs the armed hook if it was armed for this point, taking it first.
    #[cfg(any(test, feature = "fault-injection"))]
    fn run_gap_hook(&self, armed: &Mutex<Option<(u64, GapHook)>>, chunks: u64) {
        let hook = armed.lock().unwrap().take_if(|(at, _)| *at == chunks);
        if let Some((_, hook)) = hook {
            hook(self);
        }
    }

    /// The ids pruning may delete, ascending, read from one snapshot: the oldest terminal jobs that
    /// no `Failed` catalog row names, no more of them than the bound is exceeded by. `None` if there
    /// is nothing to delete, or a row that may name one cannot be read.
    fn capture_prune_scope(
        &self,
        cap: u32,
        skip: SkipSink<'_>,
    ) -> Result<Option<StagedList<u32>>, StorageError> {
        let snapshot = self.snapshot_read()?;
        let lease = snapshot.lease();
        let terminal = terminal_index_job_count(lease, skip)?;
        if terminal <= u64::from(cap) {
            return Ok(None);
        }
        let excess = usize::try_from(terminal - u64::from(cap)).unwrap_or(usize::MAX);
        let mut named = 0usize;
        if !for_each_reference(lease, skip, |_| named += 1)? {
            return Ok(None);
        }
        let references = match named {
            0 => None,
            _ => {
                let mut list = staged_list(&self.core.governor, "prune references", named)?;
                if !for_each_reference(lease, skip, |id| list.items.push(id))? {
                    return Ok(None);
                }
                list.items.sort_unstable();
                Some(list)
            }
        };
        let protected: &[u32] = references.as_ref().map_or(&[], |list| &list.items);
        let mut unprotected = 0usize;
        for_each_terminal_job(lease, skip, |id| {
            unprotected += usize::from(protected.binary_search(&id).is_err());
        })?;
        let take = excess.min(unprotected);
        if take == 0 {
            return Ok(None);
        }
        let mut scope = staged_list(&self.core.governor, "prune scope", take)?;
        for_each_terminal_job(lease, skip, |id| {
            if scope.items.len() < take && protected.binary_search(&id).is_err() {
                scope.items.push(id);
            }
        })?;
        Ok(Some(scope))
    }

    /// One chunk of pruning, under the maintenance permit: it deletes what of `scope` is still
    /// deletable and fits the write limits, then commits, or rolls back (with no `commit_seq`
    /// advance) if nothing was. It returns the number deleted and, if more of the list can still be
    /// deleted, the list. Otherwise the list is freed while the permit is still held. Kept apart so
    /// a test can run a chunk against a scope that has gone stale.
    fn run_prune_admitted_phase(
        w: WriteTxn<'_>,
        cap: u32,
        mut scope: StagedList<u32>,
        skip: SkipSink<'_>,
    ) -> Result<(u64, Option<StagedList<u32>>), CommitError> {
        #[cfg(any(test, feature = "fault-injection"))]
        segment_budget::claim_write_end(w.identity());
        let chunk = delete_captured_jobs(&w, cap, &mut scope.items, skip);
        #[cfg(any(test, feature = "fault-injection"))]
        w.core.park_maintenance_commit();
        match chunk {
            Err(error) => {
                drop(scope);
                Err(error.into())
            }
            Ok((0, _)) => {
                drop(scope);
                w.rollback();
                Ok((0, None))
            }
            Ok((deleted, more)) => {
                let rest = w.commit_reporting(move |committed| {
                    (committed.is_ok() && more).then_some(scope)
                })?;
                Ok((deleted, rest))
            }
        }
    }

    /// The one-active-service claim of this open database. Every clone of this handle returns the
    /// same claim, so every service built over this database competes for one slot. Opening the
    /// database again gives a new claim. A guard holds only the claim's state: it may outlive the
    /// database and never refuses a close.
    pub fn serving_claim(&self) -> &ActiveServiceClaim {
        &self.core.serving_claim
    }

    /// The database's shared, engine-wide memory governor (ADR-058/070). This is the **single**
    /// budget every consumer must charge against — the store cache and dictionaries already reserve
    /// their fixed floors here at open, and query/write execution reserves its transient structures
    /// here too, so the configured `total_ceiling` is a real ceiling across storage *and* execution.
    /// The embedded facade and (later) the server share this one governor rather than creating their
    /// own; [`crate::scheduler::IndexScheduler`] also reserves a small `MemoryOwner::JobStaging`
    /// budget here.
    pub fn governor(&self) -> &MemoryGovernor {
        &self.core.governor
    }

    /// The pressure thresholds this database was created or opened with, validated at that time.
    pub fn pressure_thresholds(&self) -> crate::PressureThresholds {
        self.core.thresholds
    }

    /// What the engine reports about its own memory: the shared block cache and the write-buffer
    /// manager (which overlap, since the manager's reservations are charged to the cache), the cache
    /// capacity each family sees, the three memtable sizes and the table-reader memory. Each figure
    /// that can fail does so on its own, and what the engine does not expose is reported as such.
    pub fn engine_memory(&self) -> Result<crate::EngineMemory, StorageError> {
        self.core.owner.engine_memory()
    }

    /// **Test seam** (memory-budget proofs): [`Database::engine_memory`] with one engine reading
    /// replaced: the property `property` of the family `family` answers `answer`.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn engine_memory_overriding_for_test(
        &self,
        family: &str,
        property: &str,
        answer: Result<u64, String>,
    ) -> Result<crate::EngineMemory, StorageError> {
        self.core
            .owner
            .engine_memory_overriding_for_test(family, property, answer)
    }

    /// The first memory-accounting observation: the governor's ceiling and use beside
    /// [`Database::engine_memory`], and the recorded native-overhead readings (a recorded
    /// measurement, not a sample of this database; no floor is established and nothing is reserved
    /// or validated against it). Rows are read one after another, not at one instant.
    pub fn memory_accounting(&self) -> Result<crate::MemoryAccounting, StorageError> {
        Ok(self.accounting_from(self.core.owner.engine_memory()?))
    }

    /// [`Database::memory_accounting`] with one engine property's answer replaced, assembled by the
    /// same path: the property `property` of the family `family` answers `answer`.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn memory_accounting_overriding_for_test(
        &self,
        family: &str,
        property: &str,
        answer: Result<u64, String>,
    ) -> Result<crate::MemoryAccounting, StorageError> {
        Ok(self.accounting_from(
            self.core
                .owner
                .engine_memory_overriding_for_test(family, property, answer)?,
        ))
    }

    /// Classifies [`Database::memory_accounting`] against this database's pressure thresholds.
    /// Stateless: every call recomputes, so the state clears as soon as the accounted state no
    /// longer raises a signal. A figure that could not be read is listed in `unverified`, never
    /// counted as clear. See [`crate::MemoryPressure`] for what the result does not show.
    pub fn memory_pressure(&self) -> Result<crate::MemoryPressure, StorageError> {
        Ok(self.classify_pressure(&self.memory_accounting()?))
    }

    /// [`Database::memory_pressure`] of an accounting already read.
    pub fn classify_pressure(&self, accounting: &crate::MemoryAccounting) -> crate::MemoryPressure {
        crate::pressure::classify(&self.core.thresholds, accounting)
    }

    /// [`Database::memory_pressure`] with one engine property's answer replaced, as
    /// [`Database::memory_accounting_overriding_for_test`] does.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn memory_pressure_overriding_for_test(
        &self,
        family: &str,
        property: &str,
        answer: Result<u64, String>,
    ) -> Result<crate::MemoryPressure, StorageError> {
        Ok(crate::pressure::classify(
            &self.core.thresholds,
            &self.memory_accounting_overriding_for_test(family, property, answer)?,
        ))
    }

    /// One observation of this database for a conformance check: a single [`Database::memory_accounting`], the
    /// pressure classified from that same accounting and this database's thresholds, and the
    /// governor figures from that accounting. A failed accounting is kept as a failed observation,
    /// with the governor read directly, and never counts as within bounds. `resident` is the
    /// caller's reading, normally [`crate::resident_size`]: a byte count for the measuring process's
    /// own PID, whose origin the library cannot verify when the caller supplies it. It never
    /// affects the classification.
    pub fn conformance_sample(
        &self,
        label: impl Into<String>,
        resident: crate::ResidentSize,
    ) -> crate::ConformanceSample {
        let thresholds = self.core.thresholds;
        match self.memory_accounting() {
            Ok(accounting) => {
                let pressure = crate::pressure::classify(&thresholds, &accounting);
                crate::ConformanceSample::live(
                    label.into(),
                    accounting,
                    pressure,
                    thresholds,
                    resident,
                )
            }
            Err(error) => crate::ConformanceSample::failed(
                label.into(),
                error,
                crate::GovernorFigures {
                    ceiling: self.core.governor.cap(),
                    in_use: self.core.governor.in_use(),
                },
                thresholds,
                resident,
            ),
        }
    }

    fn accounting_from(&self, engine: crate::EngineMemory) -> crate::MemoryAccounting {
        let classes =
            crate::memory_accounting::build_classes(&crate::memory_accounting::ClassInputs {
                engine: &engine,
                write_lane_bytes: self.write_lane_bytes(),
                foreground_in_use: self.core.governor.in_use_by(MemoryOwner::WriteOverlay),
                max_open_read_txns: self.max_open_read_txns(),
                open_reads: self.open_read_txn_count(),
                query_in_use: self.core.governor.in_use_by(MemoryOwner::Query),
            });
        crate::MemoryAccounting {
            governor_ceiling: self.core.governor.cap(),
            governor_in_use: self.core.governor.in_use(),
            engine,
            native_overhead: crate::NativeOverheadEvidence::recorded(),
            classes,
        }
    }

    /// The fixed store-budget reservation in bytes (ADR-070; the block cache and write buffers share it) — the actual `MemoryOwner::StoreCache`
    /// reservation held for the database lifetime, read straight off the live [`Reservation`], **not**
    /// a re-derived constant nor `governor().in_use()`. One of the two fixed memory floors the ADR-070
    /// concurrency-covering guard (Phase 5 Slice 09b) budgets against; kept DISTINCT from
    /// [`Database::fixed_floor_bytes`] (the two are separate ADR-070 terms and must not be summed).
    pub fn block_cache_bytes(&self) -> usize {
        self.core._cache_reservation.bytes()
    }

    /// The non-`store_cache` fixed memory floor in bytes — the dictionary read cache's actual
    /// `MemoryOwner::Dictionaries` reservation budget (ADR-041/070). **Excludes** `store_cache` (that is
    /// [`Database::block_cache_bytes`]); reservation-backed, never a re-derived constant.
    pub fn fixed_floor_bytes(&self) -> usize {
        self.core.dict.budget_bytes()
    }

    /// The write lane in bytes: the configured `WriteLimits::max_write_bytes`, which a foreground
    /// write transaction may reserve from the governor while it grows. Open validated that the
    /// figure fits a memory size and, with the two fixed floors, within the total ceiling, so the
    /// conversion cannot saturate for a database that opened; kept DISTINCT from
    /// [`Database::block_cache_bytes`] and [`Database::fixed_floor_bytes`] (separate terms of the
    /// startup budget).
    pub fn write_lane_bytes(&self) -> usize {
        usize::try_from(self.core.limits.max_write_bytes).unwrap_or(usize::MAX)
    }

    /// The configured bound on concurrently-open read snapshots (`WriteLimits::max_open_read_txns`),
    /// as set at open — the *cap*, not the live count ([`Database::open_read_txn_count`]). The startup
    /// read-concurrency guard (Phase 5 Slice 09b) validates `max_read_concurrency` against this.
    pub fn max_open_read_txns(&self) -> u64 {
        self.core.limits.max_open_read_txns
    }

    /// Auto-commit set a node property (`Null` ≡ remove, ADR-069).
    pub fn set_node_prop(
        &self,
        node: NodeId,
        key: PropKeyId,
        value: Value,
    ) -> Result<(), StorageError> {
        let w = self.begin_write()?;
        w.set_node_prop(node, key, value)?;
        w.commit()?;
        Ok(())
    }

    /// Auto-commit remove a node property.
    pub fn remove_node_prop(&self, node: NodeId, key: PropKeyId) -> Result<(), StorageError> {
        let w = self.begin_write()?;
        w.remove_node_prop(node, key)?;
        w.commit()?;
        Ok(())
    }

    /// Auto-commit set an edge property (`Null` ≡ remove).
    pub fn set_edge_prop(
        &self,
        edge: EdgeId,
        key: PropKeyId,
        value: Value,
    ) -> Result<(), StorageError> {
        let w = self.begin_write()?;
        w.set_edge_prop(edge, key, value)?;
        w.commit()?;
        Ok(())
    }

    /// Auto-commit remove an edge property.
    pub fn remove_edge_prop(&self, edge: EdgeId, key: PropKeyId) -> Result<(), StorageError> {
        let w = self.begin_write()?;
        w.remove_edge_prop(edge, key)?;
        w.commit()?;
        Ok(())
    }

    // ---- reads ------------------------------------------------------------------------------

    /// Read a node record as a hydrated snapshot (lineage-stamped). Opens its **own** read txn (a
    /// fresh snapshot); for hydration consistent with an in-flight walk, read through the walk's
    /// a caller-held explicit product instead. Shares the single decode site.
    pub fn node(&self, id: NodeId) -> Result<Option<NodeSnapshot>, StorageError> {
        self.snapshot_read()?.node(id, self.core.uuid)
    }

    /// Read an edge record as a hydrated snapshot (fresh snapshot; see [`Database::node`]).
    pub fn edge(&self, id: EdgeId) -> Result<Option<EdgeSnapshot>, StorageError> {
        self.snapshot_read()?.edge(id, self.core.uuid)
    }

    /// Out-neighbors of a node from the B adjacency (no per-neighbor edge fetch). Returns
    /// `(edge, neighbor, type)` through the explicit snapshot product.
    pub fn out_neighbors(
        &self,
        node: NodeId,
    ) -> Result<Vec<(EdgeId, NodeId, RelTypeId)>, StorageError> {
        Ok(
            crate::snapshot_out_raw(self.snapshot_read()?.lease(), node.get(), None)?
                .into_iter()
                .map(|(edge, other, ty)| (EdgeId(edge), NodeId(other), RelTypeId(ty)))
                .collect(),
        )
    }

    /// `O(1)` degree via the maintained counter (dir: 0 = outgoing, 1 = incoming).
    pub fn degree(&self, node: NodeId, dir: u8, ty: RelTypeId) -> Result<u64, StorageError> {
        TopologyReadProduct::degree(&self.snapshot_read()?, node.get(), dir, Some(ty.get()))
    }

    // ---- graph statistics for planning (ADR-062) -------------------------------------------

    /// Exact live node count.
    pub fn node_count(&self) -> Result<u64, StorageError> {
        self.snapshot_read()?.node_count()
    }

    /// Exact live edge count.
    pub fn edge_count(&self) -> Result<u64, StorageError> {
        self.snapshot_read()?.edge_count()
    }

    /// Exact live cardinality of nodes carrying `label`. Auto-commit convenience: opens one fresh
    /// [`crate::SnapshotRead`] for this single call — see [`crate::GraphStats`]/[`crate::StoreGraphStats`]
    /// (P4 slice 8) for a version scoped to a caller-held view across several stat reads.
    pub fn label_cardinality(&self, label: LabelId) -> Result<u64, StorageError> {
        self.snapshot_read()?.label_cardinality(label)
    }

    /// Exact live edge count of relationship type `ty` (see [`Database::label_cardinality`]'s doc).
    pub fn reltype_count(&self, ty: RelTypeId) -> Result<u64, StorageError> {
        self.snapshot_read()?.reltype_count(ty)
    }

    /// Exact degree-sum for `ty` in either direction — every edge of that type contributes
    /// exactly one to some node's out-degree and exactly one to some node's in-degree (self-loops
    /// included), so this **is** [`Database::reltype_count`]; no separate table is maintained.
    pub fn degree_sum(&self, ty: RelTypeId) -> Result<u64, StorageError> {
        self.reltype_count(ty)
    }

    /// Average degree, derived on read (never stored): `0.0` when there are no live nodes.
    /// `ty = None` averages total edges over nodes; `Some(ty)` averages that type's edges. Reads
    /// both the node count and the edge/reltype count through **one** [`crate::SnapshotRead`] (not two
    /// independent fresh reads, which could straddle a concurrent commit and divide numbers that
    /// never coexisted in any real snapshot) — the rule [`crate::StoreGraphStats`] keeps too.
    pub fn avg_degree(&self, ty: Option<RelTypeId>) -> Result<f64, StorageError> {
        self.snapshot_read()?.avg_degree(ty)
    }

    /// An upper bound on the current maximum node degree (scan-cost proxy: out+in adjacency-entry
    /// count, self-loop counted twice). Only ever raised on insert, **stale-high** after deletes by
    /// design — recomputed by P7's `ANALYZE` (ADR-062).
    pub fn max_degree_upper_bound(&self) -> Result<u64, StorageError> {
        self.snapshot_read()?.max_degree_upper_bound()
    }
}

/// The shared, reference-counted **snapshot pin**. Holds the *one* `max_open_read_txns`
/// registration and an `Arc<DatabaseInner>` (keeping the backend, path lock, UUID, caches,
/// governor, and registry alive). A [`SnapshotLease`] and every snapshot-backed cursor derived from
/// it share one `Arc<SnapshotPin>`; the registration is released, exactly once, when the **last**
/// holder gives its share up. A selected traversal gives its share up at its own terminal result
/// (exhaustion or its first engine or range error) or when it drops, whichever comes first; a public
/// cursor wrapper finishes its traversal when it is exhausted or returns its first error. This is
/// runtime ownership, not a compile-time borrow: `std::mem::forget`-ing a cursor while its
/// underlying traversal is unfinished also forgets its `Arc<SnapshotPin>` share, so the slot stays
/// occupied permanently (fail **closed**), and the leaked selected range still pins the same
/// snapshot.
pub(crate) struct SnapshotPin {
    owner: Arc<DatabaseInner>,
    reg_id: u64,
}

impl Drop for SnapshotPin {
    fn drop(&mut self) {
        // Runs only when the final lease/cursor share of this pin drops. By then every holder has
        // already released its own selected-engine resource (the lease's read transaction and each
        // cursor's range) *before* dropping its pin share (see their `Drop`s), so the snapshot is
        // fully unpinned before the slot is reported free.
        self.owner.txn_registry.unregister(self.reg_id);
    }
}

/// An owned, counted read snapshot (durability.md §5). Holds a selected owned snapshot carrying the
/// selected read transaction and a share of the `SnapshotPin` retention token that carries the one
/// registry slot + `DatabaseInner`/path ownership. Because the pin is shared with any cursor derived
/// from this view, the snapshot's registry slot stays occupied for as long as the lease **or** any
/// such cursor whose traversal has neither finished nor been dropped lives, even after every
/// [`Database`] clone is dropped. Reads through the lease see one `commit_seq` and one logical
/// state; the engine's physical-size figures (`SnapshotDiagnostics`) are read from the live engine
/// and are outside that claim. The selected snapshot's own `Drop` releases its read transaction
/// **first**, then drops the pin share (unregistering iff it was the last), never relying on
/// struct-field destructor order.
///
/// **Compile-time guard — no raw-transaction escape.** There is no public way to extract the
/// selected snapshot's transaction (no `Deref`, and `SnapshotLease` exposes only the neutral
/// `PointRead`/`SnapshotTraversal`/`SnapshotDiagnostics` operations), so a caller cannot obtain an
/// Arc-backed table/range that would survive the lease:
///
/// ```compile_fail
/// use grax_storage::Database;
/// let db = Database::create("/tmp/grax-slice01-cf-escape.graxdb").unwrap();
/// let view = db.snapshot_read().unwrap();
/// let _lease = view.lease(); // ERROR: `lease` is private — no raw-transaction escape hatch
/// ```
///
/// **Compile-time guard — cursors are opaque.** A snapshot cursor cannot be destructured to extract
/// its `'static` selected-engine range (which would keep the snapshot pinned without carrying a pin
/// share):
///
/// ```compile_fail
/// use grax_storage::{Database, NodeCursor, TraversalScanProduct};
/// let db = Database::create("/tmp/grax-slice01-cf-extract.graxdb").unwrap();
/// let view = db.snapshot_read().unwrap();
/// let cursor = view.all_nodes_cursor(None).unwrap();
/// let NodeCursor { inner } = cursor; // ERROR: field `inner` of `NodeCursor` is private
/// let _ = inner;
/// ```
pub struct SnapshotLease {
    snapshot: SelectedSnapshot<Arc<SnapshotPin>>,
    commit_seq: u64,
}

impl SnapshotLease {
    /// The `commit_seq` visible at the moment this snapshot was opened.
    pub fn commit_seq(&self) -> u64 {
        self.commit_seq
    }
}

impl SnapshotLease {
    /// Another lease of the same snapshot and the same one registry slot.
    pub(crate) fn fork(&self) -> Self {
        Self {
            snapshot: self.snapshot.fork(),
            commit_seq: self.commit_seq,
        }
    }

    /// Seeks over `family` up to `end` at this snapshot; drop it before the lease.
    pub(crate) fn key_probe(
        &self,
        family: CfId,
        end: TraversalBound<'_>,
    ) -> Result<crate::kv::KeyProbe, StorageError> {
        self.snapshot.key_probe(family, end)
    }

    /// A node record, through `run` when it can serve it.
    pub(crate) fn inspect_ascending<T>(
        &self,
        run: &AscendingReads,
        key: LogicalValue<'_>,
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        run.inspect(&self.snapshot, key, inspect)
    }

    /// The keys from `start` to `end` of `family`, for one source of an expansion.
    pub(crate) fn traverse_shared(
        &self,
        share: &SharedIterator,
        family: CfId,
        start: &[u8],
        end: &[u8],
    ) -> Result<<Self as SnapshotTraversal>::Cursor, StorageError> {
        self.snapshot.traverse_shared(share, family, start, end)
    }
}

impl PointRead for SnapshotLease {
    type Guard = <SelectedSnapshot<Arc<SnapshotPin>> as PointRead>::Guard;

    fn point_get(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
    ) -> Result<Option<Self::Guard>, StorageError> {
        self.snapshot.point_get(family, key)
    }

    fn check_readable(&self) -> Result<(), StorageError> {
        self.snapshot.check_readable()
    }

    fn inspect_point<T>(
        &self,
        family: CfId,
        key: LogicalValue<'_>,
        inspect: impl FnOnce(Option<&[u8]>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        self.snapshot.inspect_point(family, key, inspect)
    }
}

impl SnapshotTraversal for SnapshotLease {
    type Cursor = <SelectedSnapshot<Arc<SnapshotPin>> as SnapshotTraversal>::Cursor;

    fn traverse(
        &self,
        family: CfId,
        bounds: TraversalBounds<'_>,
    ) -> Result<Self::Cursor, StorageError> {
        self.snapshot.traverse(family, bounds)
    }

    fn entry_count(&self, family: CfId) -> Result<u64, StorageError> {
        self.snapshot.entry_count(family)
    }
}

impl SnapshotDiagnostics for SnapshotLease {
    fn family_stored_bytes(&self, family: CfId) -> Result<u64, StorageError> {
        self.snapshot.family_stored_bytes(family)
    }
}

/// RAII cleanup for a provisional read-slot reservation. If the lease it belongs to is not completed
/// (an error or panic between reserving the slot and constructing the [`SnapshotLease`]), `Drop`
/// releases the slot exactly once; once the lease owns the slot, the guard is disarmed.
struct ReadSlotGuard<'a> {
    registry: &'a TxnRegistry,
    reg_id: u64,
    committed: bool,
}

impl ReadSlotGuard<'_> {
    fn disarm(mut self) {
        self.committed = true;
    }

    /// Consuming, infallible transfer of this reservation's slot ownership into a shared
    /// [`SnapshotPin`] -- the one completed-lease path immediately wraps a disarmed guard's slot this
    /// way instead of disarming and separately constructing the pin.
    fn into_pin(self, owner: Arc<DatabaseInner>) -> Arc<SnapshotPin> {
        let reg_id = self.reg_id;
        self.disarm();
        Arc::new(SnapshotPin { owner, reg_id })
    }
}

impl Drop for ReadSlotGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.registry.unregister(self.reg_id);
        }
    }
}

/// An explicit, registered read transaction (durability.md §5/§6; phase-1 item 6). Owns its
/// [`SnapshotLease`] (and therefore an `Arc<DatabaseInner>`), so it no longer borrows the
/// [`Database`] and is `Send + 'static`. `close`/`Drop` are idempotent: they drop the
/// snapshot's own share and leave no usable snapshot behind. The read transaction is released and
/// the slot unregistered when the last retained share goes: this one, unless an unfinished cursor
/// derived from the snapshot still holds another, in which case that cursor's terminal event or
/// drop releases them.
pub struct ReadTxn {
    /// `Some` while open; `None` after `close` (a closed handle exposes no usable snapshot).
    snapshot: Option<SnapshotRead>,
    commit_seq: u64,
}

impl ReadTxn {
    /// The `commit_seq` visible at the moment this snapshot was opened (retained across `close`).
    pub fn commit_seq(&self) -> u64 {
        self.commit_seq
    }

    /// The underlying explicit snapshot product while open; `None` once closed.
    pub fn snapshot(&self) -> Option<&SnapshotRead> {
        self.snapshot.as_ref()
    }

    /// Idempotently close: drop the snapshot's own share and leave no usable view behind. The read
    /// transaction is released and then the slot unregistered (in that order) only when the last
    /// retained share goes, which may be a derived cursor's terminal event or drop rather than this
    /// call; an unfinished derived cursor keeps both until then. A second call is a no-op — no underflow, double-unregister, or panic.
    pub fn close(&mut self) {
        self.snapshot = None;
    }
}

impl Drop for ReadTxn {
    fn drop(&mut self) {
        // Drop this handle's own share; the last retained share releases the lease.
        self.snapshot = None;
    }
}

impl crate::Storage for Database {
    fn database_id(&self) -> DatabaseId {
        self.database_id()
    }
    fn node(&self, id: NodeId) -> Result<Option<NodeSnapshot>, StorageError> {
        self.node(id)
    }
    fn edge(&self, id: EdgeId) -> Result<Option<EdgeSnapshot>, StorageError> {
        self.edge(id)
    }
}

// ---- meta / counter helpers ----------------------------------------------------------------

pub(crate) fn codec_error(error: CodecError) -> StorageError {
    StorageError::Codec(format!("{error:?}"))
}

/// Allocate the next `u32` dictionary id via the neutral write-session seam: read the current
/// counter (defaulting to `0` when absent), check the `u32` bound (ADR-052), then write the
/// incremented counter back through `blind_put`. Distinct from [`ddl_alloc_u32`] only in that this
/// one is specific to the three interning functions below and returns no `WriteCost`.
fn intern_alloc_id(
    session: &SelectedWriteSession<'_>,
    meta_key: &'static str,
) -> Result<u32, StorageError> {
    let cur = crate::read::meta_u64(session, meta_key)?;
    if cur > u32::MAX as u64 {
        return Err(StorageError::CounterOverflow(meta_key));
    }
    let next = cur
        .checked_add(1)
        .ok_or(StorageError::CounterOverflow(meta_key))?;
    let encoded = Codec::U64
        .encode(LogicalValue::U64(next))
        .map_err(codec_error)?;
    session.blind_put(
        CfId::Meta,
        LogicalValue::Utf8(meta_key),
        LogicalValue::Bytes(encoded.as_bytes()),
    )?;
    Ok(cur as u32)
}

/// Neutral counterpart of raw `alloc_u32` (Phase R Slice 5 sub-slice 5c Story 1): same
/// default-zero-on-absent read, same checked `u32::MAX` bound (ADR-052), same `CounterOverflow`
/// key, same one-mutation/eight-byte `WriteCost` -- over the selected write session's `PointRead`
/// plus `blind_put`. Distinct from [`intern_alloc_id`] (which is
/// scoped to the three dictionary-interning functions and returns no `WriteCost`): this one serves
/// the standalone `WriteTxn::next_index_id`/`next_index_job_id` methods (Story 1),
/// `apply_create_index`'s own internal calls to the same two counters (Story 4),
/// `apply_drop_index`'s own internal call to the job-id counter for its cleanup-job allocation
/// (Story 6), and `apply_reclaim_failed_generation`'s own internal call to the same job-id counter
/// for its own cleanup-job allocation (Phase R Slice 5 sub-slice 5e Story 1).
fn ddl_alloc_u32(
    session: &SelectedWriteSession<'_>,
    meta_key: &'static str,
) -> Result<(u32, WriteCost), StorageError> {
    let cur = crate::read::meta_u64(session, meta_key)?;
    if cur > u32::MAX as u64 {
        return Err(StorageError::CounterOverflow(meta_key));
    }
    let next = cur
        .checked_add(1)
        .ok_or(StorageError::CounterOverflow(meta_key))?;
    let encoded = Codec::U64
        .encode(LogicalValue::U64(next))
        .map_err(codec_error)?;
    session.blind_put(
        CfId::Meta,
        LogicalValue::Utf8(meta_key),
        LogicalValue::Bytes(encoded.as_bytes()),
    )?;
    let mut cost = WriteCost::default();
    cost.add(1, 8);
    Ok((cur as u32, cost))
}

/// Neutral counterpart of raw `alloc_generation` (Phase R Slice 5 sub-slice 5c Story 2): same
/// per-index default-zero-on-absent read, same checked `u32` increment, same `"next_generation"`
/// `CounterOverflow` key, same one-mutation/eight-byte `WriteCost` -- over the selected write
/// session's `PointRead` plus `blind_put` for `CfId::IndexNextGeneration`. Serves the standalone `WriteTxn::next_generation` method and,
/// since Story 4, `apply_create_index`'s own internal per-index generation allocation too.
fn ddl_alloc_generation(
    session: &SelectedWriteSession<'_>,
    index_id: u32,
) -> Result<(u32, WriteCost), StorageError> {
    let cur = crate::read::read_u32_optional(
        session,
        CfId::IndexNextGeneration,
        LogicalValue::U32(index_id),
    )?
    .unwrap_or(0);
    let next = cur
        .checked_add(1)
        .ok_or(StorageError::CounterOverflow("next_generation"))?;
    session.blind_put(
        CfId::IndexNextGeneration,
        LogicalValue::U32(index_id),
        LogicalValue::U32(next),
    )?;
    let mut cost = WriteCost::default();
    cost.add(1, 8);
    Ok((cur, cost))
}

/// Neutral counterparts of the raw `apply_set_index_definition`/`apply_set_index_catalog`/
/// `apply_set_index_job` row setters (Phase R Slice 5 sub-slice 5c Story 3): identical key
/// construction and value encoding, over `blind_put`. Serve the
/// three standalone `WriteTxn::set_index_definition`/`set_index_catalog`/`set_index_job` methods
/// (Story 3), `apply_create_index`'s own internal row writes (Story 4), `apply_drop_index`'s own
/// internal calls to `ddl_set_index_catalog`/`ddl_set_index_job` (Story 6 -- `DROP` never writes a
/// new definition row, so it has no analogous call to `ddl_set_index_definition`), and
/// `apply_reclaim_failed_generation`'s own internal calls to `ddl_set_index_catalog`/
/// `ddl_set_index_job` for the same reason (Phase R Slice 5 sub-slice 5e Story 1).
fn ddl_set_index_definition(
    session: &SelectedWriteSession<'_>,
    label: u32,
    prop: u32,
    index_id: u32,
    generation: u32,
) -> Result<WriteCost, StorageError> {
    let key = k_index_def(label, prop);
    let val = k_gen(index_id, generation);
    session.blind_put(
        CfId::IndexByDefinition,
        LogicalValue::Bytes(&key),
        LogicalValue::Bytes(&val),
    )?;
    let mut cost = WriteCost::default();
    cost.add(1, 16);
    Ok(cost)
}

/// Neutral counterpart of raw `apply_remove_index_definition`: identical key construction, over
/// `WriteSession::blind_delete`. Serves `apply_drop_index`'s own definition withdrawal and
/// `apply_reclaim_failed_generation`'s own still-mapped-only withdrawal (Phase R Slice 5 sub-slice
/// 5e Story 1).
fn ddl_remove_index_definition(
    session: &SelectedWriteSession<'_>,
    label: u32,
    prop: u32,
) -> Result<WriteCost, StorageError> {
    let key = k_index_def(label, prop);
    session.blind_delete(CfId::IndexByDefinition, LogicalValue::Bytes(&key))?;
    let mut cost = WriteCost::default();
    cost.add(1, 8);
    Ok(cost)
}

/// Neutral counterpart of raw `remove_index_job` (Phase R Slice 5 sub-slice 5e Story 2): identical
/// key construction, over `WriteSession::blind_delete`. Serves
/// job-history pruning only. Unlike the DDL row setters and removers above, it returns no cost:
/// pruning charges each deletion, one mutation and the four key bytes, before it makes it.
fn ddl_remove_index_job(
    session: &SelectedWriteSession<'_>,
    job_id: u32,
) -> Result<(), StorageError> {
    session.blind_delete(CfId::IndexJobs, LogicalValue::U32(job_id))
}

fn ddl_set_index_catalog(
    session: &SelectedWriteSession<'_>,
    index_id: u32,
    generation: u32,
    row: &CatalogRow,
) -> Result<WriteCost, StorageError> {
    let key = k_gen(index_id, generation);
    let encoded = encode(row)?;
    session.blind_put(
        CfId::IndexCatalog,
        LogicalValue::Bytes(&key),
        LogicalValue::Bytes(&encoded),
    )?;
    let mut cost = WriteCost::default();
    cost.add(1, 8 + encoded.len() as u64);
    Ok(cost)
}

fn ddl_set_index_job(
    session: &SelectedWriteSession<'_>,
    job_id: u32,
    record: &JobRecord,
) -> Result<WriteCost, StorageError> {
    let encoded = encode(record)?;
    session.blind_put(
        CfId::IndexJobs,
        LogicalValue::U32(job_id),
        LogicalValue::Bytes(&encoded),
    )?;
    let mut cost = WriteCost::default();
    cost.add(1, 4 + encoded.len() as u64);
    Ok(cost)
}

/// Read one `JobRecord` back through the same selected write session (Phase R Slice 5 sub-slice
/// 5c Story 5), used by `create_index_named_impl`'s and `drop_index_registered_impl`'s (Story 7)
/// same-transaction typed readback of the job each one just registered, by `apply_drop_index`
/// (Story 6) to look up an **earlier**, already-committed transaction's in-flight Building create
/// job before cancelling it -- not a same-transaction read in that case -- and, the same way, by
/// `apply_reclaim_failed_generation` to look up the earlier, already-committed create job driving
/// the Failed generation it is retiring (Phase R Slice 5 sub-slice 5e Story 1). Delegates to the
/// same free function `LocalRead::index_job` itself calls (`crate::read::read_record`),
/// deliberately skipping `LocalRead`'s `check_ingest_policy` guard in every case: DDL's auto-commit
/// boundary never overlaps a bulk-ingest interval, regardless of which transaction produced the
/// row being read, so the guard is redundant here whether the row was written earlier in this same
/// transaction or committed by an earlier one.
fn ddl_read_registered_job(
    session: &SelectedWriteSession<'_>,
    job_id: u32,
) -> Result<Option<JobRecord>, StorageError> {
    crate::read::read_record(session, CfId::IndexJobs, LogicalValue::U32(job_id))
}

/// Intern `name` in the dictionary identified by `(fwd, rev, meta_key)`: return the existing id if
/// present, else allocate one and write both directions. Parameterized by `CfId` (a runtime value)
/// rather than duplicated per kind, because `CfId` is exactly the kind of value the neutral seam is
/// designed to thread through at runtime.
fn intern_neutral(
    session: &SelectedWriteSession<'_>,
    fwd: CfId,
    rev: CfId,
    meta_key: &'static str,
    name: &str,
) -> Result<(u32, WriteCost), StorageError> {
    if let Some(id) = crate::read::read_u32_optional(session, fwd, LogicalValue::Utf8(name))? {
        return Ok((id, WriteCost::default())); // already durable: no new mutation
    }
    let id = intern_alloc_id(session, meta_key)?;
    let mut cost = WriteCost::default();
    session.blind_put(fwd, LogicalValue::Utf8(name), LogicalValue::U32(id))?;
    cost.add(1, name.len() as u64 + 4);
    session.blind_put(rev, LogicalValue::U32(id), LogicalValue::Utf8(name))?;
    cost.add(1, name.len() as u64 + 4);
    Ok((id, cost))
}

/// Resolve the target of a create. A path that is itself a symlink the resolver cannot follow (a
/// loop) is an existing target, so it gets the same typed refusal as one that resolves; any other
/// resolution failure is reported unchanged.
pub(crate) fn resolve_for_create(path: &Path) -> Result<DatabaseTarget, StorageError> {
    SelectedDatabaseLifecycle::resolve_target(path).map_err(
        |error| match std::fs::symlink_metadata(path) {
            Ok(metadata) if metadata.file_type().is_symlink() => refuse_unresolved_target(
                SelectedDatabaseLifecycle::ENGINE,
                Some(DatabaseTargetKind::Other),
            ),
            _ => error,
        },
    )
}

/// Initialize a freshly created, empty database: open every family once (auto-creating it) and
/// write the 14 fresh metadata values in one Immediate transaction, committed exactly once with
/// `commit_seq == 0` (`WriteSession::commit`'s own read-then-increment semantics would otherwise
/// turn a freshly written `0` into `1`). Shared by `create_with_config` and
/// `create_with_fault_plan_for_test` so the two constructors cannot drift.
fn initialize_fresh_database(
    owner: &SelectedDatabaseOwner,
    uuid: DatabaseId,
) -> Result<(), StorageError> {
    let session = SelectedInitializationSession::begin(owner)?;
    for family in CfId::ALL {
        session.initialize_family(family)?;
    }
    write_fresh_meta(&session, uuid, 0, &BulkCounters::default())?;
    session.commit()
}

/// Check, on the snapshot an open already holds, that the stored schema version and engine name
/// are the ones this build writes. This is the reading counterpart of [`write_fresh_meta`].
///
/// Both values are always read, so a rejection reports both facts. A missing schema is reported as
/// `None` (and as `found: 0`); a stored schema that is not 8 bytes stays a corruption error. The
/// function only reads, never opens another store, and repairs nothing.
fn validate_metadata_identity(
    reader: &impl PointRead,
    target_kind: Option<DatabaseTargetKind>,
) -> Result<(), StorageError> {
    let schema = crate::read::meta_u64_optional(reader, M_SCHEMA_VERSION)?;
    let engine = crate::read::meta_present(reader, M_STORAGE_ENGINE, |bytes| {
        Ok(RecordedEngine::from_present(bytes))
    })?
    .unwrap_or(RecordedEngine::NotRecorded);
    let intended = IntendedIdentity {
        engine: SelectedDatabaseLifecycle::ENGINE,
        schema: SCHEMA_VERSION as u64,
    };
    if schema == Some(intended.schema) && engine == RecordedEngine::Recorded(intended.engine) {
        return Ok(());
    }
    Err(StorageError::migration_required(CompatibilityMismatch {
        intended,
        detected: DetectedIdentity {
            target_kind,
            engine,
            schema,
            layout: LayoutFinding::NotInspected,
        },
    }))
}

/// Write the `meta` scalars of a new database: schema version, UUID, the selected engine's name,
/// `commit_seq` and the counters.
pub(crate) fn write_fresh_meta(
    session: &impl InitializationSession,
    uuid: DatabaseId,
    commit_seq: u64,
    counters: &BulkCounters,
) -> Result<(), StorageError> {
    let put = |name: &str, value: &[u8]| {
        session.logical_put(
            CfId::Meta,
            LogicalValue::Utf8(name),
            LogicalValue::Bytes(value),
        )
    };
    put(M_SCHEMA_VERSION, &(SCHEMA_VERSION as u64).to_be_bytes())?;
    put(M_UUID, &uuid.0.to_be_bytes())?;
    let engine = SelectedDatabaseLifecycle::ENGINE.persisted_name();
    put(M_STORAGE_ENGINE, engine.as_bytes())?;
    for (name, value) in [
        (M_COMMIT_SEQ, commit_seq),
        (M_NEXT_NODE, counters.next_node),
        (M_NEXT_EDGE, counters.next_edge),
        (M_NEXT_LABEL, counters.next_label),
        (M_NEXT_RELTYPE, counters.next_reltype),
        (M_NEXT_PROPKEY, counters.next_propkey),
        (M_NEXT_INDEX, counters.next_index),
        (M_NEXT_INDEX_JOB, counters.next_index_job),
        (M_NODE_COUNT, counters.node_count),
        (M_EDGE_COUNT, counters.edge_count),
        (M_EDGES_CREATED, counters.edges_created),
    ] {
        put(name, &value.to_be_bytes())?;
    }
    Ok(())
}

// ---- ownership ------------------------------------------------------------------------------

/// Strip `Value::Null` entries so a stored `PropMap` never contains null (ADR-069, defense-in-depth
/// at the storage boundary; `SET p = null` is equivalent to `REMOVE p`).
fn strip_nulls(mut props: PropMap) -> PropMap {
    props.retain(|_, v| !v.is_null());
    props
}

/// A random 128-bit lineage id from the OS CSPRNG (ADR-043 treats it as a collision-free identity).
pub(crate) fn random_u128() -> Result<u128, StorageError> {
    let mut buf = [0u8; 16];
    getrandom::getrandom(&mut buf).map_err(|e| StorageError::Io(format!("OS RNG: {e}")))?;
    Ok(u128::from_be_bytes(buf))
}

// ---- batch-scoped ingest (P3 slice 5, P1-origin ingest optimization) ------------------------

// Every family `Batch::create_node`/`Batch::create_edge` (and their property-index maintenance)
// can touch is opened once per `WriteTxn::ingest`, rather than once per operation. The concrete
// typed-table bundle is sealed behind `SelectedMutationBatch`; these helpers depend only on
// `MutationBatch`.

fn batch_read_u64(
    tables: &impl MutationBatch,
    family: CfId,
    key: LogicalValue<'_>,
) -> Result<u64, StorageError> {
    tables
        .point_get(family, key)?
        .map(
            |guard| match Codec::U64.decode(guard.as_bytes()).map_err(codec_error)? {
                DecodedValue::U64(value) => Ok(value),
                _ => unreachable!("u64 codec returned another logical kind"),
            },
        )
        .transpose()
        .map(|value| value.unwrap_or(0))
}

fn batch_write_u64(
    tables: &mut impl MutationBatch,
    family: CfId,
    key: LogicalValue<'_>,
    value: u64,
) -> Result<(), StorageError> {
    tables.blind_put(family, key, LogicalValue::U64(value))
}

fn batch_alloc_meta(
    tables: &mut impl MutationBatch,
    key: &'static str,
) -> Result<u64, StorageError> {
    let cur = batch_read_u64(tables, CfId::Meta, LogicalValue::Utf8(key))?;
    let next = cur
        .checked_add(1)
        .ok_or(StorageError::CounterOverflow(key))?;
    let encoded = next.to_be_bytes();
    tables.blind_put(
        CfId::Meta,
        LogicalValue::Utf8(key),
        LogicalValue::Bytes(&encoded),
    )?;
    Ok(cur)
}

fn batch_counter_inc_meta(
    tables: &mut impl MutationBatch,
    key: &'static str,
) -> Result<u64, StorageError> {
    let cur = batch_read_u64(tables, CfId::Meta, LogicalValue::Utf8(key))?;
    let next = cur
        .checked_add(1)
        .ok_or(StorageError::CounterOverflow(key))?;
    let encoded = next.to_be_bytes();
    tables.blind_put(
        CfId::Meta,
        LogicalValue::Utf8(key),
        LogicalValue::Bytes(&encoded),
    )?;
    Ok(next)
}

fn batch_stat_inc_u32(
    tables: &mut impl MutationBatch,
    family: CfId,
    key: u32,
) -> Result<(), StorageError> {
    let cur = batch_read_u64(tables, family, LogicalValue::U32(key))?;
    let next = cur
        .checked_add(1)
        .ok_or(StorageError::CounterOverflow("stat_count"))?;
    batch_write_u64(tables, family, LogicalValue::U32(key), next)
}

fn batch_stat_inc_gen(
    tables: &mut impl MutationBatch,
    family: CfId,
    key: [u8; 8],
) -> Result<(), StorageError> {
    let cur = batch_read_u64(tables, family, LogicalValue::Bytes(&key))?;
    let next = cur
        .checked_add(1)
        .ok_or(StorageError::CounterOverflow(INDEX_COUNT_STAT))?;
    batch_write_u64(tables, family, LogicalValue::Bytes(&key), next)
}

fn batch_self_loop_inc(
    tables: &mut impl MutationBatch,
    node: u64,
    ty: u32,
) -> Result<(), StorageError> {
    let key = k_node_ty(node, ty);
    let cur = batch_read_u64(tables, CfId::SelfLoopDegree, LogicalValue::Bytes(&key))?;
    let next = cur
        .checked_add(1)
        .ok_or(StorageError::CounterOverflow("self_loop_degree"))?;
    batch_write_u64(
        tables,
        CfId::SelfLoopDegree,
        LogicalValue::Bytes(&key),
        next,
    )
}

/// Saturating per-key decrement over a `u64`-valued family, removing the key entirely once it hits
/// 0 (never leaves a ghost zero-valued row for `Degree`/`SelfLoopDegree`/`StatReltypeCount`/
/// `StatLabelCount`, the four families this helper serves).
fn batch_dec_saturating_or_remove(
    tables: &mut impl MutationBatch,
    family: CfId,
    key: LogicalValue<'_>,
) -> Result<(), StorageError> {
    let cur = batch_read_u64(tables, family, key)?;
    let next = cur.saturating_sub(1);
    if next == 0 {
        tables.blind_delete(family, key)
    } else {
        batch_write_u64(tables, family, key, next)
    }
}

/// Decrement `degree[(node, dir, ty)]`, saturating and removing at 0 (Phase R Slice 5 sub-slice 5b
/// Story 3 — the neutral inverse of [`batch_apply_create_edge`]'s degree bump).
fn batch_dec_degree(
    tables: &mut impl MutationBatch,
    node: u64,
    dir: u8,
    ty: u32,
) -> Result<(), StorageError> {
    let key = k_degree(node, dir, ty);
    batch_dec_saturating_or_remove(tables, CfId::Degree, LogicalValue::Bytes(&key))
}

/// Decrement `self_loop_degree[(node, ty)]`, saturating and removing at 0.
fn batch_self_loop_dec(
    tables: &mut impl MutationBatch,
    node: u64,
    ty: u32,
) -> Result<(), StorageError> {
    let key = k_node_ty(node, ty);
    batch_dec_saturating_or_remove(tables, CfId::SelfLoopDegree, LogicalValue::Bytes(&key))
}

/// Decrement a `u32`-keyed stat counter table, saturating and removing at 0 (generic over `family`
/// so it serves both `StatReltypeCount` and `StatLabelCount`).
fn batch_stat_dec_u32(
    tables: &mut impl MutationBatch,
    family: CfId,
    key: u32,
) -> Result<(), StorageError> {
    batch_dec_saturating_or_remove(tables, family, LogicalValue::U32(key))
}

/// Decrement a plain `Meta` scalar counter, saturating at 0 -- never removed (unlike the
/// per-key stat tables above, a meta counter is expected to always exist; `read::meta_u64`
/// already treats an absent key as `0`, so writing a literal `0` here is equivalent in every
/// observable way, and avoids introducing a "sometimes absent" meta key no other code path
/// expects).
fn batch_counter_dec_meta(
    tables: &mut impl MutationBatch,
    key: &'static str,
) -> Result<(), StorageError> {
    let cur = batch_read_u64(tables, CfId::Meta, LogicalValue::Utf8(key))?;
    let encoded = cur.saturating_sub(1).to_be_bytes();
    tables.blind_put(
        CfId::Meta,
        LogicalValue::Utf8(key),
        LogicalValue::Bytes(&encoded),
    )
}

/// Conservative fixed byte estimate charged to `MemoryOwner::WriteOverlay` per *new distinct key*
/// added to any `EdgeCounterAccumulator` map (never per update to an existing key, since that only
/// bumps an already-reserved `u64` in place). `BTreeMap` node overhead is real but not exactly
/// predictable from the outside; this over-estimates deliberately so the governed reservation fails
/// closed before actual RSS would exceed it, never the reverse.
const ACCUM_ENTRY_OVERHEAD_BYTES: usize = 64;

/// Batch-local, in-memory accumulator for the per-edge scalar counters that `EdgeCounterMode::Immediate`
/// otherwise touches with an independent `get`+`insert` per edge even when many edges within
/// one [`WriteTxn::ingest`] batch share the same key — a fixed [`RelTypeId`] across the whole
/// dataset, or a hub node's repeated `DEGREE` touches. Flushed exactly once, at
/// the end of `ingest()`, into the real tables via one `get`+`insert` per *distinct* key touched:
/// identical final bytes and identical checked-overflow condition to N sequential per-edge
/// increments (unsigned addition's overflow depends only on the true summed value, never on
/// grouping/order), just fewer actual B-tree operations. `BTreeMap` (not `HashMap`) so the flush
/// itself iterates in ascending on-disk key order (`tables.rs`'s big-endian layout) — a sequential
/// sweep per batch, not a random one — with no separate sort step needed.
///
/// Deliberately narrow in scope: does **not** defer `EDGES`/`OUT_ADJ`/`IN_ADJ`/`OUT_PAIR`/
/// `M_NEXT_EDGE`/`M_EDGE_COUNT`/`M_EDGES_CREATED`/`SELF_LOOP_DEGREE` — those stay exactly as immediate as before. Only
/// `DEGREE` and `STAT_RELTYPE_COUNT` are coalesced — the counter families with real same-key reuse within a
/// realistic batch; the rest have no such reuse to exploit and coalescing them would only add risk.
#[derive(Default)]
struct EdgeCounterAccumulator {
    /// `k_degree(node, dir, ty) -> delta`.
    degree: BTreeMap<[u8; 13], u64>,
    /// `RelTypeId -> delta`.
    reltype_count: BTreeMap<u32, u64>,
    /// Governed memory backing the two maps above (`MemoryOwner::WriteOverlay`); grown by
    /// [`ACCUM_ENTRY_OVERHEAD_BYTES`] on every genuinely new key, released when [`Self::flush`]
    /// clears the maps (or when the whole accumulator drops without ever flushing).
    reservation: Option<Reservation>,
    /// Set only at the very end of [`Self::flush`], after every table write it makes has already
    /// succeeded — deliberately NOT at entry (see `flush`'s own doc comment for why: setting it
    /// early would let a panic partway through `flush` escape `Drop` unpoisoned). `Batch`'s `Drop`
    /// impl treats `flushed == false` as "this flush never *fully* completed" and poisons on that
    /// basis — covering both "`flush` was never reached at all" (the `ingest` closure unwound
    /// first) and "`flush` was reached but did not finish" (an error or panic partway through).
    flushed: bool,
}

impl EdgeCounterAccumulator {
    /// Charge one new distinct key's worth of governed memory, growing the existing reservation or
    /// creating it on the very first key. This accumulator's own local state stays consistent
    /// either way: a refusal here happens before this key is ever inserted into the map, so nothing
    /// needs to be undone and the accumulator remains flushable. That said, a refusal here is
    /// **not** an ordinary, non-poisoning error for the enclosing operation: edge creation records
    /// the resulting `StorageError::Resource` as `PoisonReason::PartialWrite`,
    /// because by the time this is called this edge's structural writes have already landed in the
    /// uncommitted write transaction (see [`Batch`]'s own doc comment).
    fn charge_new_key(&mut self, governor: &MemoryGovernor) -> Result<(), StorageError> {
        match &mut self.reservation {
            Some(r) => r.try_grow(ACCUM_ENTRY_OVERHEAD_BYTES)?,
            None => {
                self.reservation = Some(
                    governor.try_reserve(MemoryOwner::WriteOverlay, ACCUM_ENTRY_OVERHEAD_BYTES)?,
                );
            }
        }
        Ok(())
    }

    fn bump_degree(
        &mut self,
        governor: &MemoryGovernor,
        node: u64,
        dir: u8,
        ty: u32,
    ) -> Result<(), StorageError> {
        let key = k_degree(node, dir, ty);
        if !self.degree.contains_key(&key) {
            self.charge_new_key(governor)?;
        }
        let entry = self.degree.entry(key).or_insert(0);
        *entry = entry
            .checked_add(1)
            .ok_or(StorageError::CounterOverflow("degree"))?;
        Ok(())
    }

    fn bump_reltype_count(
        &mut self,
        governor: &MemoryGovernor,
        ty: u32,
    ) -> Result<(), StorageError> {
        if !self.reltype_count.contains_key(&ty) {
            self.charge_new_key(governor)?;
        }
        let entry = self.reltype_count.entry(ty).or_insert(0);
        *entry = entry
            .checked_add(1)
            .ok_or(StorageError::CounterOverflow("stat_count"))?;
        Ok(())
    }

    /// Flush every accumulated delta into the real tables, one `get`+`insert` per distinct key, in
    /// ascending key order. Called unconditionally at the end of `ingest()` regardless of whether
    /// the closure returned `Ok` or an ordinary `Err` — today's `ingest()` does not roll back on an
    /// ordinary closure error (only specific poisoning errors do), so whatever prefix of edges
    /// already landed in the uncommitted write transaction needs its counters to land too, or a
    /// caller that commits that prefix anyway would get a database whose counters silently disagree
    /// with its adjacency data.
    ///
    /// `self.flushed` is set only at the very end, after every table write below has succeeded —
    /// deliberately NOT at entry. `Batch`'s `Drop` impl treats `flushed == false` as "this flush
    /// never (fully) completed" and poisons on that basis; setting the flag early would let a panic
    /// from a table operation partway through this function (a real, if rare, possibility — backend
    /// I/O, not just this function's own `checked_add`s) escape past `Drop` unpoisoned, leaving a
    /// caller that catches the panic and retains the transaction able to commit a partial flush.
    fn flush(&mut self, tables: &mut impl MutationBatch) -> Result<(), StorageError> {
        for (key, delta) in self.degree.iter() {
            let cur = batch_read_u64(tables, CfId::Degree, LogicalValue::Bytes(key))?;
            let next = cur
                .checked_add(*delta)
                .ok_or(StorageError::CounterOverflow("degree"))?;
            batch_write_u64(tables, CfId::Degree, LogicalValue::Bytes(key), next)?;
        }
        for (ty, delta) in self.reltype_count.iter() {
            let cur = batch_read_u64(tables, CfId::StatReltypeCount, LogicalValue::U32(*ty))?;
            let next = cur
                .checked_add(*delta)
                .ok_or(StorageError::CounterOverflow("stat_count"))?;
            batch_write_u64(tables, CfId::StatReltypeCount, LogicalValue::U32(*ty), next)?;
        }
        self.degree.clear();
        self.reltype_count.clear();
        self.reservation = None;
        self.flushed = true;
        Ok(())
    }
}

/// A batch-scoped bulk-ingest handle (P3 scope: the P1-origin `WriteTxn::ingest` optimization).
/// Obtained from [`WriteTxn::ingest`]; exposes `create_node`/`create_edge` that route through the
/// same shared structural implementations (`batch_apply_create_node`/`batch_apply_create_edge`,
/// Phase R Slice 5 sub-slice 5b Stories 1-2) as `WriteTxn`'s own single-op methods, over one shared
/// borrowing mutation batch instead of re-opening tables per call. The one deliberate difference is
/// `EdgeCounterMode`: `WriteTxn::create_edge` writes `DEGREE`/`STAT_RELTYPE_COUNT` immediately,
/// per-edge, checking `current_txn_local_value.checked_add(1)` -- the value this transaction's own
/// mutation batch currently reads back, which may already reflect this same transaction's own
/// earlier uncommitted writes, not necessarily the durably-committed value. `Batch::create_edge`
/// instead coalesces them into `counters` (an `EdgeCounterAccumulator`) with **three** distinct
/// failure sites, not one, only the last of which is deferred: (1)
/// `EdgeCounterAccumulator::charge_new_key`'s governor `try_grow`/`try_reserve` can refuse
/// immediately, per edge, on the first touch of a new key; (2)
/// `EdgeCounterAccumulator::bump_degree`/`bump_reltype_count` check
/// `in_memory_delta.checked_add(1)` immediately, per edge, inside this same `create_edge` call.
/// Both come after the edge id is allocated, so both are recorded as
/// `PoisonReason::PartialWrite`. (3) Separately,
/// [`EdgeCounterAccumulator::flush`] checks
/// `current_txn_local_value.checked_add(accumulated_delta)` once, at the end of the whole
/// `WriteTxn::ingest` call, recorded as `PoisonReason::PartialWrite` with the flush's error, or
/// with the earlier one if the transaction was already rollback-only -- only *this* third check is
/// genuinely deferred, discovered after every edge's structural writes in the batch have already
/// landed in the uncommitted write transaction (see `WriteTxn::ingest`'s own doc comment). `Batch`
/// remains a purely additive path for callers doing many creates in one transaction
/// (`grax-testkit::datasets`, ingest-heavy tests); it does not replace or remove `WriteTxn`'s own
/// single-op methods.
///
/// `create_edge` defers `DEGREE`/`STAT_RELTYPE_COUNT` into `counters`
/// (an [`EdgeCounterAccumulator`]) rather than writing them through immediately — see that type's
/// doc comment. `WriteTxn::ingest` flushes it unconditionally before returning; this struct's own
/// `Drop` is the backstop for the one path that can skip that flush — the closure panicking and the
/// panic being caught above `ingest()` while the same `WriteTxn` is retained and reused.
pub struct Batch<'b, 'db> {
    tables: SelectedMutationBatch<'b>,
    txn: &'b WriteTxn<'db>,
    counters: EdgeCounterAccumulator,
}

impl Drop for Batch<'_, '_> {
    fn drop(&mut self) {
        if !self.counters.flushed {
            poison_incomplete_counters(
                &self.txn.poisoned,
                PoisonReason::CounterFlushFailed(
                    "ingest closure unwound before its deferred counters were flushed",
                ),
            );
        }
    }
}

/// RAII guard for [`WriteTxn::ingest`]'s active-bulk-ingest interval. Acquiring it
/// marks the interval active from *before* the borrowing batch is even attempted — covering the
/// acquisition attempt itself, not only a successfully-opened batch — through the guard's own
/// drop. A failed acquisition, an ordinary closure error, or an unwind through the whole `ingest`
/// call all clear the flag exactly once, on every terminal path, via this one `Drop` impl, with no
/// second cleanup mechanism to keep in sync.
struct IngestGuard<'a> {
    flag: &'a std::cell::Cell<bool>,
}

impl<'a> IngestGuard<'a> {
    fn acquire(flag: &'a std::cell::Cell<bool>) -> Self {
        flag.set(true);
        Self { flag }
    }
}

impl Drop for IngestGuard<'_> {
    fn drop(&mut self) {
        self.flag.set(false);
    }
}

impl Batch<'_, '_> {
    pub fn create_node(
        &mut self,
        labels: Vec<LabelId>,
        props: PropMap,
    ) -> Result<NodeId, StorageError> {
        self.txn.check_not_poisoned()?;
        let txn = self.txn;
        let id = txn.all_or_nothing(|| {
            txn.charge_or_poison_val(batch_apply_create_node(&mut self.tables, &labels, props))
        })?;
        self.txn.touch_topology(id);
        for l in &labels {
            self.txn.touch_label(*l);
        }
        Ok(id)
    }

    pub fn create_edge(
        &mut self,
        src: NodeId,
        dst: NodeId,
        ty: RelTypeId,
        props: PropMap,
    ) -> Result<EdgeId, StorageError> {
        self.txn.check_not_poisoned()?;
        let mut mode = EdgeCounterMode::Deferred(&mut self.counters, self.txn.governor);
        let created = self.txn.all_or_nothing(|| {
            batch_apply_create_edge(&mut self.tables, &mut mode, src, dst, ty, props)
        });
        let (id, cost) = match created {
            Ok(ok) => ok,
            // Refused before anything is staged for this edge: ordinary and retryable.
            Err(e @ StorageError::MissingEndpoint(_)) => return Err(e),
            // A failure after a staged row has already made the transaction rollback-only.
            // These two arms also cover the allocator's own overflow, which a bulk ingest treats
            // as rollback-only too.
            Err(StorageError::CounterOverflow(name)) => {
                self.txn
                    .poisoned
                    .borrow_mut()
                    .get_or_insert(PoisonReason::CounterFlushFailed(name));
                return Err(StorageError::CounterOverflow(name));
            }
            Err(StorageError::Resource(limit)) => {
                self.txn
                    .poisoned
                    .borrow_mut()
                    .get_or_insert(PoisonReason::CounterResourceFailed(limit.clone()));
                return Err(StorageError::Resource(limit));
            }
            Err(e) => return Err(e),
        };
        self.txn.charge(cost)?;
        self.txn.touch_topology(src);
        self.txn.touch_topology(dst);
        Ok(id)
    }
}

/// Leaves gaps in the edge ids, so that a test can rebuild the survivors of deletions under the
/// ids they had. In no default or product build.
#[cfg(feature = "edge-id-skip")]
mod edge_id_skip {
    use super::*;

    /// Moves the next edge id forward to `next`, so that no later edge gets a lower one.
    fn batch_skip(tables: &mut impl MutationBatch, next: u64) -> Result<WriteCost, StorageError> {
        if next < batch_read_u64(tables, CfId::Meta, LogicalValue::Utf8(M_NEXT_EDGE))? {
            return Err(StorageError::InvalidArgument {
                reason: "the next edge id only moves forward",
            });
        }
        tables.blind_put(
            CfId::Meta,
            LogicalValue::Utf8(M_NEXT_EDGE),
            LogicalValue::Bytes(&next.to_be_bytes()),
        )?;
        let mut cost = WriteCost::default();
        cost.add(1, 8);
        Ok(cost)
    }

    impl WriteTxn<'_> {
        pub fn skip_edge_ids_to(&self, next: u64) -> Result<(), StorageError> {
            self.check_not_poisoned()?;
            let cost = batch_skip(&mut self.batch_core()?, next)?;
            self.charge(cost)
        }
    }

    impl Batch<'_, '_> {
        pub fn skip_edge_ids_to(&mut self, next: u64) -> Result<(), StorageError> {
            self.txn.check_not_poisoned()?;
            let cost = batch_skip(&mut self.tables, next)?;
            self.txn.charge(cost)
        }
    }
}

// ---- explicit write transaction -----------------------------------------------------------

/// The write lane held for one index statement: nothing else can be written through it, so the
/// statement commits alone. Dropping it releases the lane and stores nothing.
pub struct IndexStatement<'db>(WriteTxn<'db>);

impl IndexStatement<'_> {
    /// The store as the statement finds it.
    pub fn view(&self) -> LocalRead<'_> {
        self.0.local_read()
    }

    /// [`Database::create_index_named`], in this transaction, which it commits.
    pub fn create(self, label: &str, prop: &str) -> Result<IndexRegistration, StorageError> {
        let registration = self.0.create_index_named_impl(label, prop)?;
        // Not visible to any caller until `commit()` returns `Ok`: a failed commit drops it unread.
        // The scheduler wake fires from inside `commit()`, never before the durable commit.
        self.0.commit()?;
        Ok(registration)
    }

    /// [`Database::drop_index_named`], in this transaction, which it commits.
    pub fn drop_index(self, label: &str, prop: &str) -> Result<IndexRegistration, StorageError> {
        let label_id = self.0.intern_label(label)?;
        let prop_id = self.0.intern_propkey(prop)?;
        let registration = self.0.drop_index_registered_impl(label_id, prop_id)?;
        self.0.commit()?;
        Ok(registration)
    }
}

/// The names a transaction interned, each with its id and its place in the order of first
/// interning.
type NameOverlay = HashMap<(DictKind, String), (u32, usize)>;

/// An explicit multi-statement write transaction (ADR-065). Holds the `WriteGate` permit and the
/// selected write session; reads via [`WriteTxn::local_read`] observe uncommitted same-txn writes.
/// Dropping without `commit` aborts.
pub struct WriteTxn<'db> {
    session: Option<SelectedWriteSession<'db>>,
    /// Governed memory (`MemoryOwner::WriteOverlay`) behind this transaction's logical byte charge,
    /// grown by `charge`. Declared before `_permit` so that even without `Drop`'s explicit release
    /// it is freed before the write lane is handed to the next writer.
    pending: std::cell::RefCell<Option<Reservation>>,
    _permit: crate::gate::WritePermit,
    dict: &'db DictCache,
    governor: &'db MemoryGovernor,
    limits: WriteLimits,
    effects_sink: &'db dyn EffectsSink,
    /// Names/ids interned in this txn, merged into the shared cache only after a successful
    /// commit (ADR-041) — never mutated on rollback/abort.
    overlay: std::cell::RefCell<NameOverlay>,
    /// Cumulative logical mutation/byte counts, checked against `limits` on every mutating call.
    mutation_count: std::cell::Cell<u64>,
    byte_count: std::cell::Cell<u64>,
    /// Set once a cap is crossed, a governed growth is refused, a counter flush fails or a write
    /// fails partway; the txn is rollback-only from then on (durability.md §5).
    poisoned: std::cell::RefCell<Option<PoisonReason>>,
    /// Set by [`IngestGuard::acquire`] for the exact duration of one [`WriteTxn::ingest`] call
    /// (the borrowing-batch acquisition attempt itself, through the unconditional deferred-counter
    /// flush, through batch teardown), cleared by the guard's `Drop` on every terminal path
    /// including a failed acquisition and unwind. Interval-scoped, unlike `poisoned` above —
    /// distinct state on purpose: a nested/blocked bulk-ingest attempt must be typed
    /// and retryable once the interval ends, never a permanent rollback-only failure.
    ingest_active: std::cell::Cell<bool>,
    /// Accumulated post-commit effects (ADR-036/048/061), delivered to `effects_sink` only after
    /// a successful commit — never mutated on rollback/abort.
    effects: std::cell::RefCell<CommitEffectsAccum>,
    registry: &'db TxnRegistry,
    reg_id: u64,
    /// The shared core, for publishing a post-commit index-scheduler wake (Slice 02).
    core: &'db DatabaseInner,
    /// Set (via `charge`) when a mutation created index-scheduler work; if still set at a successful
    /// `commit()`, a post-commit wake is published (never on rollback/abort).
    wake_on_commit: std::cell::Cell<bool>,
    /// Control context (Slice 03): the cancellation token / deadline this write was begun under, if
    /// any. Re-checked **once** in `commit()` immediately before durable commit begins (the pre-commit
    /// boundary, ADR-037/049). `None`/`None` for the uncancelled embedded/maintenance paths — an inert
    /// context that never rejects a commit. An owned `CancellationToken` clone (cheap `Arc`).
    cancel: Option<CancellationToken>,
    deadline: Option<Deadline>,
}

impl<'db> WriteTxn<'db> {
    /// The transaction's own selected write session (Phase R Slice 5 sub-slice 5d Story 7): the
    /// neutral session itself, not a raw transaction accessor.
    fn session(&self) -> &SelectedWriteSession<'_> {
        self.session.as_ref().expect("write txn already finished")
    }

    /// The transaction's neutral mutation-batch handle, freshly borrowed from the selected write
    /// session for one lexically-scoped call (Phase R Slice 5 sub-slice 5b Story 1). Mirrors the
    /// exact `self.session.as_ref().expect(...).mutation_batch()?` access `WriteTxn::ingest`
    /// already uses for `Batch` -- a named accessor now that ordinary single-op mutations need the
    /// same borrow, not a new capability.
    fn batch(&self) -> Result<SelectedMutationBatch<'_>, StorageError> {
        self.session
            .as_ref()
            .expect("write txn already finished")
            .mutation_batch()
    }

    /// The narrower `mutation_batch_core_only()` counterpart of [`Self::batch`] (Phase R Slice 5
    /// sub-slice 5b Story 2): for ordinary single-op mutations that structurally never touch
    /// `LabelIndex`/`StatLabelCount` or any index-catalog/prop-index/index-job family --
    /// `WriteTxn::create_edge`, `delete_edge`, `set_edge_prop`, and `remove_edge_prop` -- skipping
    /// those eight `open_table` calls avoids paying bulk ingestion's "open everything up front"
    /// cost on every single edge operation. `alloc_ops::allocation_per_operation_gates` verifies
    /// this keeps edge *creation* within its allocation-per-edge gate's tolerance of the
    /// pre-neutral-seam raw path (that gate exercises `create_edge` only, both ordinary and via
    /// bulk `ingest`); edge deletion shares the same nine-family core batch width by construction
    /// but has no separate allocation-gate measurement of its own. Edge-property mutation's own
    /// pre-neutral-seam raw path opened only `EDGES`, so `batch_core()` is not full parity there,
    /// only the narrower of the two available batch widths.
    fn batch_core(&self) -> Result<SelectedMutationBatch<'_>, StorageError> {
        self.session
            .as_ref()
            .expect("write txn already finished")
            .mutation_batch_core_only()
    }

    /// Runs one write that stages more than one row, under a [`WriteGuard`].
    fn all_or_nothing<T>(
        &self,
        write: impl FnOnce() -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let guard = WriteGuard::arm(&self.poisoned, self.session());
        let result = write();
        guard.finish(result)
    }

    /// Fail fast if a prior mutation already poisoned the txn (rollback-only from then on).
    fn check_not_poisoned(&self) -> Result<(), StorageError> {
        if let Some(reason) = self.poisoned.borrow().clone() {
            return Err(reason.into_error());
        }
        Ok(())
    }

    /// Refuse with the typed [`StorageError::BulkIngestActive`] while this transaction's active
    /// bulk-ingest interval is open. Distinct from `check_not_poisoned` above (which
    /// already covers every poison reason, including the ones
    /// [`crate::read::LocalRead::check_ingest_policy`] specifically matches on) — dictionary
    /// interning already calls `check_not_poisoned`, so the only piece it was missing is this one.
    /// The edge deletes are refused too: they would lower counters the batch has yet to write.
    fn check_ingest_active(&self) -> Result<(), StorageError> {
        if self.ingest_active.get() {
            return Err(StorageError::BulkIngestActive);
        }
        Ok(())
    }

    /// Charge a mutation's deterministic logical cost. Crossing either cap (or overflowing the
    /// cumulative counters) poisons the txn (rollback-only) and returns `WriteTooLarge`; the
    /// counters are left at their pre-charge values on failure (the crossing operation's own
    /// writes already landed in the uncommitted write transaction, but `commit()` will refuse —
    /// durability.md §5). Once the caps pass, the byte cost grows the governed reservation behind
    /// this transaction; a refusal there poisons with `WriteMemoryRefused` and returns the typed
    /// resource error, counters unchanged. The caps are checked first, so `WriteTooLarge` always
    /// wins over a governor refusal.
    fn charge(&self, cost: WriteCost) -> Result<(), StorageError> {
        let (new_mutations, new_bytes) = check_write_caps(
            &self.limits,
            self.mutation_count.get(),
            self.byte_count.get(),
            cost,
        )
        .map_err(|reason| self.poison_write_too_large(reason))?;
        if let Err(limit) = self.grow_pending(cost.bytes) {
            *self.poisoned.borrow_mut() = Some(PoisonReason::WriteMemoryRefused(limit.clone()));
            return Err(StorageError::Resource(limit));
        }
        self.mutation_count.set(new_mutations);
        self.byte_count.set(new_bytes);
        // Remember (until commit) if this write created index-scheduler work (Slice 02). `charge` is
        // the single funnel every successfully-applied cost flows through (incl. `charge_or_poison*`
        // and the batch path), so this catches CREATE/DROP INDEX and Building->Failed transitions.
        if cost.scheduler_work {
            self.wake_on_commit.set(true);
        }
        Ok(())
    }

    /// Poison the txn as `WriteTooLarge` (rollback-only) and return that error.
    fn poison_write_too_large(&self, reason: String) -> StorageError {
        *self.poisoned.borrow_mut() = Some(PoisonReason::WriteTooLarge(reason.clone()));
        StorageError::WriteTooLarge { reason }
    }

    /// Grow the governed reservation behind this transaction's byte charge by `bytes`. Reports only;
    /// the caller poisons. A `bytes` that does not fit `usize` is refused as a request of
    /// `usize::MAX` ("at least"): an opened database always holds a positive reservation, so such a
    /// request can never fit, even under a `usize::MAX` cap.
    fn grow_pending(&self, bytes: u64) -> Result<(), grax_core::ResourceLimit> {
        if bytes == 0 {
            return Ok(());
        }
        let n = usize::try_from(bytes).map_err(|_| grax_core::ResourceLimit {
            owner: MemoryOwner::WriteOverlay,
            requested: usize::MAX,
            in_use: self.governor.in_use(),
            cap: self.governor.cap(),
        })?;
        let mut pending = self.pending.borrow_mut();
        match pending.as_mut() {
            Some(held) => held.try_grow(n),
            None => {
                *pending = Some(self.governor.try_reserve(MemoryOwner::WriteOverlay, n)?);
                Ok(())
            }
        }
    }

    /// Charge a mutation's cost on success. An error passes through without poisoning here; the
    /// [`WriteGuard`] around the write does that if a row was staged, so a refusal that came
    /// first, e.g. `MissingNode` or an unencodable value, stays retryable in the same txn.
    fn charge_or_poison(
        &self,
        result: Result<WriteCost, StorageError>,
    ) -> Result<(), StorageError> {
        self.charge_or_poison_val(result.map(|cost| ((), cost)))
    }

    /// [`WriteTxn::charge_or_poison`] for an `apply_*` that also returns a value (e.g. a fresh
    /// `NodeId`).
    fn charge_or_poison_val<T>(
        &self,
        result: Result<(T, WriteCost), StorageError>,
    ) -> Result<T, StorageError> {
        let (val, cost) = result?;
        self.charge(cost)?;
        Ok(val)
    }

    fn touch_topology(&self, node: NodeId) {
        self.effects.borrow_mut().topology_keys.push(node);
    }
    fn touch_label(&self, label: LabelId) {
        self.effects.borrow_mut().label_ids.push(label);
    }

    /// Borrow the explicit transaction-local read product (read-your-own-writes).
    ///
    /// Every operation on the returned handle refuses with the typed
    /// [`StorageError::BulkIngestActive`] for the exact duration of this transaction's active
    /// [`WriteTxn::ingest`] interval — checked at each operation's call time, so a
    /// handle obtained before `ingest()` starts is covered exactly the same as one obtained during
    /// it, including from inside an `ingest` closure's own captured `self`
    /// (e.g. `txn.ingest(|b| { txn.local_read()...; b.create_edge(...) })` — legal Rust, since
    /// `ingest` only borrows `&self`, so the closure can hold another `&WriteTxn` to the same
    /// transaction). This is a deliberate, documented product policy — a strengthening over the
    /// prior behavior of relying on whichever table happened to already be open inside
    /// `ingest`'s borrowing batch — not an incidental table-open conflict. Called normally, after
    /// `ingest` has returned, this has no caveat.
    ///
    /// Separately: once this transaction is poisoned by a failed counter flush, by `Batch`'s own
    /// incomplete-flush backstop, or by a write that failed after staging a row, a
    /// refused or overflowing coalesced counter bump included
    /// ([`PoisonReason::CounterFlushFailed`] / [`PoisonReason::CounterResourceFailed`] /
    /// [`PoisonReason::PartialWrite`]) — every
    /// operation on the returned handle instead refuses with that exact poison error
    /// ([`PoisonReason::into_error`]), permanently, for the rest of this transaction's life. The
    /// cleared active interval must never be read as "safe to read this transaction's
    /// structurally-written-but-counter-incomplete state." Every *other* poison reason
    /// (`WriteTooLarge`, `WriteMemoryRefused`) is unrelated to counter integrity
    /// and does not block reads here. See
    /// `local_read_every_operation_matrix_rejects_during_active_ingest_regardless_of_construction_time`
    /// / `ingest_captured_read_view_during_batch_fails_with_typed_policy_not_silently_stale` /
    /// `local_read_rejects_torn_edge_view_after_caught_unwind_leaves_counters_incomplete` /
    /// `local_read_rejects_torn_edge_view_after_mid_create_edge_counter_poisoning`
    /// (`tests/ingest_batch.rs`) for the exact, tested boundary.
    pub fn local_read(&self) -> LocalRead<'_> {
        LocalRead::new(
            self.session().local_read(),
            &self.ingest_active,
            &self.poisoned,
        )
    }

    /// Run `f` against a [`Batch`] that opens every table it needs **once**, shared across every
    /// `create_node`/`create_edge` call `f` makes — the batch-scoped bulk-ingest path (P1-origin
    /// optimization, landed in P3 alongside `prop_index`'s own new table). Node/edge records and
    /// adjacency (`OUT_ADJ`/`IN_ADJ`/`OUT_PAIR`) are applied immediately.
    /// `DEGREE`/`STAT_RELTYPE_COUNT` are instead coalesced into an [`EdgeCounterAccumulator`]
    /// and flushed once, right before this
    /// call returns — see `local_read`'s own doc comment for the one thing that changes as a result
    /// (a `local_read()` reached from inside this closure's own captured `WriteTxn` fails loudly
    /// rather than silently seeing stale counters; [`WriteTxn::local_read`] called normally, after
    /// `ingest` returns, is unaffected — ADR-065 needs no extension there). `Batch::create_node`/
    /// `create_edge` route through the same shared structural implementations as `WriteTxn`'s own
    /// single-op methods (Phase R Slice 5 sub-slice 5b Stories 1-2 -- see [`Batch`]'s own doc
    /// comment for the one deliberate difference, immediate vs. deferred edge-counter writes and
    /// the poisoning classification that follows from it); this is an additive path for callers
    /// doing many creates in one transaction, not a replacement for the single-op methods.
    ///
    /// The batch charge and the accumulator's 64 bytes per new distinct key share one governed
    /// class (`MemoryOwner::WriteOverlay`) and one cap, so either can be the one the governor
    /// refuses. A refused growth of the batch charge leaves the stored refusal and readable state
    /// of an ordinary poisoned transaction only when the deferred-counter flush succeeds.
    ///
    /// The error that first makes the transaction rollback-only is kept: a flush that then fails
    /// returns it, not its own, and blocks reads.
    pub fn ingest<F, T>(&self, f: F) -> Result<T, StorageError>
    where
        F: FnOnce(&mut Batch<'_, 'db>) -> Result<T, StorageError>,
    {
        // Checked before `check_not_poisoned()` so a stuck-`true` flag is never masked by an
        // unrelated poison: on every path that exists today (poisoned but not actively ingesting)
        // this flag is `false`, so the check below passes through immediately and the poison check
        // fires exactly as before.
        if self.ingest_active.get() {
            return Err(StorageError::BulkIngestActive);
        }
        self.check_not_poisoned()?;
        // Acquired before the borrowing batch is even attempted, so the active interval genuinely
        // covers the acquisition attempt itself, not only a successfully-opened batch: if
        // `mutation_batch()` below fails, this guard's `Drop` clears the flag via the early `?`
        // return, so a failed acquisition can never leak a stuck interval.
        let _ingest_guard = IngestGuard::acquire(&self.ingest_active);
        let tables = self
            .session
            .as_ref()
            .expect("write txn already finished")
            .mutation_batch()?;
        let mut batch = Batch {
            tables,
            txn: self,
            counters: EdgeCounterAccumulator::default(),
        };
        let result = f(&mut batch);
        // Always flush the deferred counters, regardless of `result`: an ordinary (non-poisoning)
        // closure error today leaves every edge created before it inside the uncommitted write
        // transaction, and the caller may still choose to commit that prefix — its counters must
        // land too, or the committed prefix would silently disagree with what per-edge application
        // would have produced. `EdgeCounterAccumulator::flush`'s own doc comment covers why this is
        // safe here.
        let flush_result = batch.counters.flush(&mut batch.tables);
        if let Err(flush_err) = &flush_result {
            poison_incomplete_counters(
                &self.poisoned,
                PoisonReason::PartialWrite(Box::new(flush_err.clone())),
            );
        }
        // End the complete selected table/cursor borrowing boundary before the caller can re-enter
        // this transaction for a read, commit, explicit rollback, or drop rollback.
        drop(batch);
        match flush_result {
            Ok(()) => result,
            // The reason recorded first, which `commit` will give too.
            Err(_) => self.check_not_poisoned().and(result),
        }
    }

    /// A [`Catalog`](crate::Catalog) reading through this write transaction's own-view (so a
    /// same-txn lookup observes an interning done earlier in this txn), with the shared
    /// dictionary cache as a fast path.
    ///
    /// This is the write view: the cache is acceptable for it, but it is not a snapshot-faithful
    /// source, and a lookup may return this transaction's own uncommitted interning. A caller that
    /// needs one coherent state reads through [`RefCatalog`](crate::RefCatalog) over
    /// [`WriteTxn::local_read`] or a held read product.
    pub fn catalog(&self) -> StoreCatalog<'db, '_> {
        StoreCatalog::from_local(self.dict, self.local_read())
    }

    /// The id of `name` without a read of the store: from the shared cache, or from this
    /// transaction's own earlier call.
    fn known_id(&self, kind: DictKind, name: &str) -> Option<u32> {
        self.dict.get_id(kind, name).or_else(|| {
            let overlay = self.overlay.borrow();
            overlay.get(&(kind, name.to_owned())).map(|&(id, _)| id)
        })
    }

    /// Holds `name` for publication after the commit. Only for a name `known_id` does not know.
    fn record_name(&self, kind: DictKind, name: &str, id: u32) {
        let mut overlay = self.overlay.borrow_mut();
        let at = overlay.len();
        overlay.insert((kind, name.to_owned()), (id, at));
    }

    /// Intern a label name, allocating a fresh `LabelId` if unseen (cache fast path; falls back to
    /// / writes the durable dictionary tables; recorded in the overlay for post-commit publish).
    /// A new interning is charged against the write caps like any other mutation (governs the
    /// overlay's growth too — a txn interning without bound is capped by `max_write_mutations`).
    pub fn intern_label(&self, name: &str) -> Result<LabelId, StorageError> {
        self.check_ingest_active()?;
        self.check_not_poisoned()?;
        if let Some(id) = self.known_id(DictKind::Label, name) {
            return Ok(LabelId(id));
        }
        let session = self.session.as_ref().expect("write txn already finished");
        let (id, cost) = self.all_or_nothing(|| {
            intern_neutral(session, CfId::LabelFwd, CfId::LabelRev, M_NEXT_LABEL, name)
        })?;
        self.charge(cost)?;
        self.record_name(DictKind::Label, name, id);
        Ok(LabelId(id))
    }
    /// Intern a relationship-type name (same contract as [`WriteTxn::intern_label`]).
    pub fn intern_reltype(&self, name: &str) -> Result<RelTypeId, StorageError> {
        self.check_ingest_active()?;
        self.check_not_poisoned()?;
        if let Some(id) = self.known_id(DictKind::RelType, name) {
            return Ok(RelTypeId(id));
        }
        let session = self.session.as_ref().expect("write txn already finished");
        let (id, cost) = self.all_or_nothing(|| {
            intern_neutral(
                session,
                CfId::ReltypeFwd,
                CfId::ReltypeRev,
                M_NEXT_RELTYPE,
                name,
            )
        })?;
        self.charge(cost)?;
        self.record_name(DictKind::RelType, name, id);
        Ok(RelTypeId(id))
    }
    /// Intern a property-key name (same contract as [`WriteTxn::intern_label`]).
    pub fn intern_propkey(&self, name: &str) -> Result<PropKeyId, StorageError> {
        self.check_ingest_active()?;
        self.check_not_poisoned()?;
        if let Some(id) = self.known_id(DictKind::PropKey, name) {
            return Ok(PropKeyId(id));
        }
        let session = self.session.as_ref().expect("write txn already finished");
        let (id, cost) = self.all_or_nothing(|| {
            intern_neutral(
                session,
                CfId::PropkeyFwd,
                CfId::PropkeyRev,
                M_NEXT_PROPKEY,
                name,
            )
        })?;
        self.charge(cost)?;
        self.record_name(DictKind::PropKey, name, id);
        Ok(PropKeyId(id))
    }

    pub fn create_node(
        &self,
        labels: Vec<LabelId>,
        props: PropMap,
    ) -> Result<NodeId, StorageError> {
        self.check_not_poisoned()?;
        let mut tables = self.batch()?;
        let id = self.all_or_nothing(|| {
            self.charge_or_poison_val(batch_apply_create_node(&mut tables, &labels, props))
        })?;
        self.touch_topology(id);
        for l in &labels {
            self.touch_label(*l);
        }
        Ok(id)
    }
    pub fn create_edge(
        &self,
        src: NodeId,
        dst: NodeId,
        ty: RelTypeId,
        props: PropMap,
    ) -> Result<EdgeId, StorageError> {
        self.check_not_poisoned()?;
        let mut tables = self.batch_core()?;
        let mut mode = EdgeCounterMode::Immediate;
        let (id, cost) = self.all_or_nothing(|| {
            batch_apply_create_edge(&mut tables, &mut mode, src, dst, ty, props)
        })?;
        self.charge(cost)?;
        self.touch_topology(src);
        self.touch_topology(dst);
        Ok(id)
    }
    pub fn delete_edge(&self, edge: EdgeId) -> Result<(), StorageError> {
        self.check_ingest_active()?;
        self.check_not_poisoned()?;
        let mut tables = self.batch_core()?;
        let endpoints = batch_read_edge_rec(&tables, edge)?.map(|r| (r.src, r.dst));
        let cost = self.all_or_nothing(|| batch_apply_delete_edge(&mut tables, edge))?;
        self.charge(cost)?;
        if let Some((src, dst)) = endpoints {
            self.touch_topology(src);
            self.touch_topology(dst);
        }
        Ok(())
    }
    pub fn delete_node(&self, node: NodeId) -> Result<(), StorageError> {
        self.check_not_poisoned()?;
        let mut tables = self.batch()?;
        let labels = read_node_rec_neutral(&tables, node)?.map(|r| r.labels);
        let cost = self.all_or_nothing(|| batch_apply_delete_node(&mut tables, node))?;
        self.charge(cost)?;
        self.touch_topology(node);
        for l in labels.into_iter().flatten() {
            self.touch_label(l);
        }
        Ok(())
    }
    /// Detach-delete: preflighted against `max_detach_relationships` (distinct incident edges,
    /// self-loop counted once) **before** any mutation, using a governor-reserved staging buffer
    /// (`MemoryOwner::DetachStaging`) so an oversized scan surfaces as a resource error rather than
    /// an unbounded `Vec` — durability.md §5.
    pub fn detach_delete(&self, node: NodeId) -> Result<(), StorageError> {
        self.check_ingest_active()?;
        self.check_not_poisoned()?;
        let mut tables = self.batch()?;
        let cost = self.all_or_nothing(|| {
            batch_apply_detach_delete(
                &mut tables,
                node,
                self.governor,
                self.limits.max_detach_relationships,
            )
        })?;
        self.charge(cost)?;
        // Coarse (stub) effects: the node itself, not every former neighbor — P7 designs the
        // precise contract against its real cache structure.
        self.touch_topology(node);
        Ok(())
    }
    pub fn add_label(&self, node: NodeId, label: LabelId) -> Result<(), StorageError> {
        self.check_not_poisoned()?;
        let mut tables = self.batch()?;
        self.all_or_nothing(|| {
            self.charge_or_poison(batch_apply_set_label(&mut tables, node, label, true))
        })?;
        self.touch_label(label);
        Ok(())
    }
    pub fn remove_label(&self, node: NodeId, label: LabelId) -> Result<(), StorageError> {
        self.check_not_poisoned()?;
        let mut tables = self.batch()?;
        self.all_or_nothing(|| {
            self.charge_or_poison(batch_apply_set_label(&mut tables, node, label, false))
        })?;
        self.touch_label(label);
        Ok(())
    }

    /// Allocate a fresh `IndexId` (checked, `u32`-bounded like `LabelId`/`PropKeyId`, ADR-060).
    pub fn next_index_id(&self) -> Result<IndexId, StorageError> {
        self.check_not_poisoned()?;
        let session = self.session.as_ref().expect("write txn already finished");
        let (id, cost) = ddl_alloc_u32(session, M_NEXT_INDEX)?;
        self.charge(cost)?;
        Ok(IndexId(id))
    }

    /// Allocate the next `Generation` for `index_id` — a per-index counter, so a retry after
    /// `Failed`/`Dropping` never collides with another index's own generation history (ADR-060).
    pub fn next_generation(&self, index_id: IndexId) -> Result<Generation, StorageError> {
        self.check_not_poisoned()?;
        let session = self.session.as_ref().expect("write txn already finished");
        let (generation, cost) = ddl_alloc_generation(session, index_id.get())?;
        self.charge(cost)?;
        Ok(Generation(generation))
    }

    /// Register `(label, prop)`'s one current logical index definition (P3 scope item 6): the raw
    /// `index_by_definition` write. Enforcing DDL's higher-level rules (no duplicate create against
    /// `Building`/`Online`, generation withdrawal on drop) is a later slice's concern.
    pub fn set_index_definition(
        &self,
        label: LabelId,
        prop: PropKeyId,
        index_id: IndexId,
        generation: Generation,
    ) -> Result<(), StorageError> {
        self.check_not_poisoned()?;
        let session = self.session.as_ref().expect("write txn already finished");
        let cost = ddl_set_index_definition(
            session,
            label.get(),
            prop.get(),
            index_id.get(),
            generation.get(),
        )?;
        self.charge(cost)?;
        Ok(())
    }

    /// Set (create or overwrite) the durable `index_catalog` row for one `(IndexId, Generation)`.
    pub fn set_index_catalog(
        &self,
        index_id: IndexId,
        generation: Generation,
        row: &CatalogRow,
    ) -> Result<(), StorageError> {
        self.check_not_poisoned()?;
        // The row may reopen the generation to writes, which would add entries a cleanup's
        // position is already past.
        self.core.resume.clear((index_id.get(), generation.get()));
        let session = self.session.as_ref().expect("write txn already finished");
        let cost = ddl_set_index_catalog(session, index_id.get(), generation.get(), row)?;
        self.charge(cost)?;
        Ok(())
    }

    /// Allocate a fresh `IndexJobId` (checked, `u32`-bounded like `IndexId`, ADR-060).
    pub fn next_index_job_id(&self) -> Result<IndexJobId, StorageError> {
        self.check_not_poisoned()?;
        let session = self.session.as_ref().expect("write txn already finished");
        let (id, cost) = ddl_alloc_u32(session, M_NEXT_INDEX_JOB)?;
        self.charge(cost)?;
        Ok(IndexJobId(id))
    }

    /// Set (create or overwrite) the durable `index_jobs` row for one `IndexJobId`. The raw table
    /// write: it checks no status transition and prunes nothing. The bound on finished rows is
    /// applied by [`Database::prune_index_job_history`].
    pub fn set_index_job(
        &self,
        job_id: IndexJobId,
        record: &JobRecord,
    ) -> Result<(), StorageError> {
        self.check_not_poisoned()?;
        let session = self.session.as_ref().expect("write txn already finished");
        let cost = ddl_set_index_job(session, job_id.get(), record)?;
        self.charge(cost)?;
        Ok(())
    }

    /// `CREATE INDEX`'s atomic registration. Not `pub`: v1 DDL is auto-commit only
    /// (ADR-060) — [`Database::create_index`] is the real entry point; this exists so that logic
    /// still goes through the same `charge`/poison machinery every other mutation does.
    fn create_index_impl(
        &self,
        label: LabelId,
        prop: PropKeyId,
    ) -> Result<IndexJobId, StorageError> {
        self.check_not_poisoned()?;
        let session = self.session.as_ref().expect("write txn already finished");
        let job_id = self.all_or_nothing(|| {
            self.charge_or_poison_val(apply_create_index(
                session,
                &self.core.resume,
                label.get(),
                prop.get(),
            ))
        })?;
        Ok(IndexJobId(job_id))
    }

    /// `CREATE INDEX`'s name-aware atomic registration (Phase 5 Slice 04a). Interns or resolves the
    /// label and property-key names against **this** transaction's own view (read-your-own-writes,
    /// ADR-065) via the shared [`WriteTxn::intern_label`]/[`WriteTxn::intern_propkey`] machinery — so
    /// write caps, dictionary overlay, checked id allocation, and cache fallback stay centralized —
    /// then runs the shared [`WriteTxn::create_index_impl`] transition (no ADR-060 state rules
    /// duplicated) and reads the just-written [`JobRecord`] back through the same selected write
    /// session (Phase R Slice 5 sub-slice 5c Story 5), via the narrow neutral
    /// [`ddl_read_registered_job`] rather than the general guarded `LocalRead`. A
    /// just-registered job row that is somehow absent is [`StorageError::Corrupt`], never a normal
    /// `None` or a panic: `apply_create_index` wrote it earlier in this very transaction, so its
    /// absence is durable-state corruption. Not `pub` — see [`WriteTxn::create_index_impl`].
    fn create_index_named_impl(
        &self,
        label: &str,
        prop: &str,
    ) -> Result<IndexRegistration, StorageError> {
        let label_id = self.intern_label(label)?;
        let prop_id = self.intern_propkey(prop)?;
        let job_id = self.create_index_impl(label_id, prop_id)?;
        let session = self.session.as_ref().expect("write txn already finished");
        let record = ddl_read_registered_job(session, job_id.get())?.ok_or_else(|| {
            StorageError::Corrupt(format!(
                "index job {job_id:?} missing from its own registering write transaction"
            ))
        })?;
        Ok(IndexRegistration { job_id, record })
    }

    /// **Test seam** (process-abort proofs): registers an index on named label and property key
    /// inside this still-open transaction without committing, so a test can hold a DDL change
    /// staged. Gated like the other fault-injection seams.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn create_index_named_for_test(
        &self,
        label: &str,
        prop: &str,
    ) -> Result<IndexRegistration, StorageError> {
        self.create_index_named_impl(label, prop)
    }

    /// `DROP INDEX`'s atomic withdrawal. Not `pub` — see [`WriteTxn::create_index_impl`].
    fn drop_index_impl(&self, label: LabelId, prop: PropKeyId) -> Result<IndexJobId, StorageError> {
        self.check_not_poisoned()?;
        let session = self.session.as_ref().expect("write txn already finished");
        let (job_id, cost) =
            self.all_or_nothing(|| apply_drop_index(session, label.get(), prop.get()))?;
        self.charge(cost)?;
        Ok(IndexJobId(job_id))
    }

    /// `DROP INDEX`'s atomic withdrawal that ALSO captures the spawned cleanup job's typed
    /// [`JobRecord`] from **this** transaction's own write view, before commit — the DROP analogue of
    /// [`WriteTxn::create_index_named_impl`] (Phase 5 Slice 14c). Runs the shared
    /// [`WriteTxn::drop_index_impl`] transition (no ADR-060 state rules duplicated), then reads the
    /// just-written cleanup job row back through the same selected write session (Phase R Slice 5
    /// sub-slice 5c Story 7), via the narrow neutral [`ddl_read_registered_job`] rather than the
    /// general guarded `LocalRead`. A just-registered job row that is somehow absent is
    /// [`StorageError::Corrupt`], never a normal `None`: `apply_drop_index` wrote it earlier in this
    /// very transaction, so its absence is durable-state corruption — exactly as
    /// `create_index_named_impl` treats a missing CREATE job. Not `pub` — see
    /// [`WriteTxn::create_index_impl`].
    fn drop_index_registered_impl(
        &self,
        label: LabelId,
        prop: PropKeyId,
    ) -> Result<IndexRegistration, StorageError> {
        let job_id = self.drop_index_impl(label, prop)?;
        let session = self.session.as_ref().expect("write txn already finished");
        let record = ddl_read_registered_job(session, job_id.get())?.ok_or_else(|| {
            StorageError::Corrupt(format!(
                "index job {job_id:?} missing from its own registering write transaction"
            ))
        })?;
        Ok(IndexRegistration { job_id, record })
    }

    /// Insert one `prop_index` entry: `node` carries `order_key` in this `(IndexId, Generation)`.
    /// The table write both the Coordinator's per-mutation diffing (a later slice) and this
    /// slice's direct tests share — maintains the exact entry/distinct-value stats alongside it.
    pub fn prop_index_insert(
        &self,
        index_id: IndexId,
        generation: Generation,
        order_key: &[u8],
        node: NodeId,
    ) -> Result<(), StorageError> {
        self.check_not_poisoned()?;
        // Cleared before the write, which can fail after it: the entry may sort behind a
        // cleanup's position.
        self.core.resume.clear((index_id.get(), generation.get()));
        let mut tables = self.batch()?;
        let cost = self.all_or_nothing(|| {
            batch_apply_prop_index_insert(
                &mut tables,
                index_id.get(),
                generation.get(),
                order_key,
                node.get(),
            )
        })?;
        self.charge(cost)?;
        Ok(())
    }

    /// Remove one `prop_index` entry (symmetric with [`WriteTxn::prop_index_insert`]).
    pub fn prop_index_remove(
        &self,
        index_id: IndexId,
        generation: Generation,
        order_key: &[u8],
        node: NodeId,
    ) -> Result<(), StorageError> {
        self.check_not_poisoned()?;
        let mut tables = self.batch()?;
        let cost = self.all_or_nothing(|| {
            batch_apply_prop_index_remove(
                &mut tables,
                index_id.get(),
                generation.get(),
                order_key,
                node.get(),
                Removal::Write,
            )
        })?;
        self.charge(cost)?;
        Ok(())
    }

    pub fn set_node_prop(
        &self,
        node: NodeId,
        key: PropKeyId,
        value: Value,
    ) -> Result<(), StorageError> {
        self.check_not_poisoned()?;
        let mut tables = self.batch()?;
        self.all_or_nothing(|| {
            self.charge_or_poison(batch_apply_node_prop(&mut tables, node, key, Some(value)))
        })
    }
    pub fn remove_node_prop(&self, node: NodeId, key: PropKeyId) -> Result<(), StorageError> {
        self.check_not_poisoned()?;
        let mut tables = self.batch()?;
        self.all_or_nothing(|| {
            self.charge_or_poison(batch_apply_node_prop(&mut tables, node, key, None))
        })
    }
    pub fn set_edge_prop(
        &self,
        edge: EdgeId,
        key: PropKeyId,
        value: Value,
    ) -> Result<(), StorageError> {
        self.check_not_poisoned()?;
        let mut tables = self.batch_core()?;
        let cost = batch_apply_edge_prop(&mut tables, edge, key, Some(value))?;
        self.charge(cost)
    }
    pub fn remove_edge_prop(&self, edge: EdgeId, key: PropKeyId) -> Result<(), StorageError> {
        self.check_not_poisoned()?;
        let mut tables = self.batch_core()?;
        let cost = batch_apply_edge_prop(&mut tables, edge, key, None)?;
        self.charge(cost)
    }

    /// Commit the transaction, invoking `on_commit_entry` exactly once after the existing
    /// poison/cancel/deadline checks pass and immediately before consuming the selected write
    /// session (Phase 5 Slice 20.3-Q19). The callback is called only on the path to a real
    /// durable commit; any rejection before commit entry returns without invoking it. After the
    /// callback returns, the existing commit/fsync/post-commit body runs unchanged.
    ///
    /// `commit()` is a source-compatible no-op-callback wrapper over this method.
    #[doc(hidden)]
    pub fn commit_with_entry(self, on_commit_entry: impl FnOnce()) -> Result<u64, StorageError> {
        self.commit_with_fallible_entry(|| {
            on_commit_entry();
            Ok(())
        })
    }

    /// [`WriteTxn::commit_with_entry`] whose callback may **refuse** commit entry (S3a-c Story 8).
    ///
    /// The callback still runs exactly once, in the same position: after the poison/cancel/deadline
    /// checks below and immediately before the selected write session is taken. Returning `Err`
    /// aborts *before* that session is taken, so `self` still owns it and its `Drop` rolls back —
    /// no mutation lands and the error is returned verbatim.
    ///
    /// This exists so a caller with its own terminal-arbitration state can make "no cause has won"
    /// and "no cause can now win" true in one atomic step at the only truthful commit-entry boundary
    /// (ADR-037/ADR-049). The once-only cancel/deadline check does NOT move and is never repeated:
    /// once the selected session's `commit()` begins, its result is final as regards cancellation
    /// and expiry: it is never reinterpreted as either. Certainty has a later boundary, the engine's
    /// own commit, which is the last step of that call: a failure ahead of it, inside the session or
    /// before it, changed nothing, and an error from it leaves it unknown whether the writes are
    /// durable and is returned as [`StorageError::CommitUnknown`]. A conflict the engine reports
    /// from validating the commit wrote nothing and is [`StorageError::Busy`].
    #[doc(hidden)]
    pub fn commit_with_fallible_entry(
        mut self,
        on_commit_entry: impl FnOnce() -> Result<(), StorageError>,
    ) -> Result<u64, StorageError> {
        self.commit_inner(on_commit_entry)
            .map_err(CommitError::into_public)
    }

    fn commit_inner(
        &mut self,
        on_commit_entry: impl FnOnce() -> Result<(), StorageError>,
    ) -> Result<u64, CommitError> {
        if let Some(reason) = self.poisoned.borrow().clone() {
            return Err(reason.into_error().into());
        }
        // Slice 03 pre-commit cancellation boundary (ADR-037/049): check the control context ONCE,
        // immediately before taking the underlying transaction and starting the durable commit. If
        // cancelled or expired here, return the typed error without starting durable commit —
        // `self` drops, aborting the uncommitted write transaction, so no mutation lands. Past this
        // point the durable commit is never re-checked or interrupted, and its result is never
        // reinterpreted as `Cancelled`/`DeadlineExceeded`. A failure before the engine's commit
        // changed nothing; an error from that commit leaves the outcome unknown.
        if self.cancel.as_ref().is_some_and(|t| t.is_cancelled()) {
            return Err(StorageError::Cancelled.into());
        }
        if self.deadline.is_some_and(|d| d.is_expired()) {
            return Err(StorageError::DeadlineExceeded.into());
        }
        // Q19: notify the caller that commit entry is reached — the only truthful edge-4 boundary.
        // A refusal here returns before the txn is taken, so the drop below aborts it.
        on_commit_entry()?;
        let seq = self
            .session
            .take()
            .expect("write txn already finished")
            .commit()?;
        // Best-effort dictionary publication, strictly after the durable commit and strictly before
        // the single post-commit wake (ADR-041/048). `DictCache::publish` never returns an error and
        // never lets a panic escape (Slice 04c: a budget skip is a no-op; a poisoned shard or the
        // crate-only test fault seam is caught, the affected entry invalidated, and its budget rolled
        // back) — so a skipped or catchably-failed publish leaves the cache safely behind durable
        // state and can never suppress the wake below or deny the caller its committed result.
        // Promised: names publish in the order the transaction first interned them.
        let overlay = self.overlay.borrow();
        let mut names: Vec<_> = overlay.iter().collect();
        names.sort_unstable_by_key(|(_, &(_, at))| at);
        for ((kind, name), &(id, _)) in names {
            self.dict.publish(*kind, name, id);
        }
        let accum = self.effects.borrow();
        {
            // The permit is still held, so a write from the sink on this thread would never be
            // granted.
            let _barred = self.core.gate.bar_current_thread();
            self.effects_sink.consume(CommitEffects {
                commit_seq: seq,
                topology_keys: accum.topology_keys.clone(),
                label_ids: accum.label_ids.clone(),
            });
        }
        // Strictly after a successful commit (Slice 02): if this txn created index-scheduler work
        // (a CREATE/DROP INDEX registration or a Building->Failed transition), publish a post-commit
        // wake. This is the one authoritative DDL/mutation commit boundary, so every write path —
        // auto-commit, explicit `WriteTxn`, and future query/session DDL — inherits it. A
        // rollback/abort never reaches here, so it never wakes.
        if self.wake_on_commit.get() {
            self.core.publish_scheduler_wake();
        }
        Ok(seq)
    }

    /// Snapshot of this txn's cumulative logical mutation/byte counters (`charge`'s running totals),
    /// as of right now.
    ///
    /// Lets a caller detect "did the call I just made charge anything," without any static
    /// statement-shape classifier, by comparing two `mutation_progress()` reads taken immediately
    /// before and after one `execute_write` call. A changed reading means writes landed. An
    /// unchanged one does **not** mean nothing was staged: a refused charge and a write that
    /// failed partway both leave the counters unmoved. A caller coalescing several independent
    /// statements into one shared transaction may therefore treat a failure as isolated only when
    /// the delta is zero **and** [`Self::is_poisoned`] is false, without `grax-storage` needing to
    /// know anything about multiple callers sharing one commit.
    #[doc(hidden)]
    pub fn mutation_progress(&self) -> (u64, u64) {
        (self.mutation_count.get(), self.byte_count.get())
    }

    /// Whether this txn has used `1/divisor` of either write limit. A caller that joins independent
    /// statements in one txn uses it to stop before their sum reaches a limit that each would fit.
    #[doc(hidden)]
    pub fn used_fraction_of_limits(&self, divisor: u64) -> bool {
        let (mutations, bytes) = self.mutation_progress();
        let limits = self.core.limits;
        mutations >= limits.max_write_mutations / divisor
            || bytes >= limits.max_write_bytes / divisor
    }

    /// Is this txn poisoned (rollback-only) right now? (write-coalescing Story 2 code review round
    /// 1, finding 3.) `mutation_progress()` alone is NOT a sufficient poisoning signal:
    /// `charge`'s `WriteTooLarge` path deliberately poisons WITHOUT updating `mutation_count`/
    /// `byte_count` (`charge`'s own doc: "the counters are left at their pre-charge values on
    /// failure") — so a member whose first operation crosses a cap shows a **zero**
    /// `mutation_progress` delta despite the shared transaction now being unconditionally
    /// rollback-only. A caller classifying a member's failure as safely-isolated (population b)
    /// purely from a zero mutation-progress delta would silently misclassify this case as ordinary
    /// when it is actually poisoning-grade (population c) — this accessor closes that gap. Check
    /// both: an ordinary failure is safe to isolate only when its mutation-progress delta is zero
    /// **and** the txn is not poisoned. A refused governed growth poisons the same way, and so does
    /// a write that failed partway, which charges nothing.
    #[doc(hidden)]
    pub fn is_poisoned(&self) -> bool {
        self.poisoned.borrow().is_some()
    }

    /// Advance `commit_seq` by one and fsync (`Immediate`). Returns the new `commit_seq`. Refuses
    /// before consuming the selected session if an earlier failure made the transaction
    /// rollback-only, so commit never preserves an earlier prefix (durability.md §5). The error is
    /// that failure's: `WriteTooLarge`, the typed resource error of a refused governed growth, a
    /// counter error, or the original error of a write that failed partway. The
    /// transaction's governed reservation is released when it ends, before the write lane is handed
    /// on. After a successful commit, and while the `WriteGate` permit is still held, interned
    /// names are published and accumulated [`CommitEffects`] are delivered. Both are
    /// best-effort/infallible and cannot turn the `Ok` into an `Err` (ADR-036/041/048). A failure ahead of the engine's
    /// commit changed nothing; an error from that commit leaves it unknown whether the writes are
    /// durable and is returned as [`StorageError::CommitUnknown`], unless the engine reports it from
    /// validating the commit, which writes nothing.
    pub fn commit(mut self) -> Result<u64, StorageError> {
        self.commit_inner(|| Ok(()))
            .map_err(CommitError::into_public)
    }

    #[cfg(any(test, feature = "fault-injection"))]
    fn identity(&self) -> segment_budget::TxnIdentity {
        (std::ptr::from_ref(self.registry) as usize, self.reg_id)
    }

    /// [`WriteTxn::commit`], then `after` with how it went, run while this transaction still holds
    /// its write permit. `after` owns what must be freed under that permit and returns
    /// what must outlive it, which the caller gets if the commit succeeded. It is declared after
    /// `self`, so that if the commit panics it is dropped, with what it owns, before this
    /// transaction releases the permit.
    fn commit_reporting<T>(
        mut self,
        after: impl FnOnce(Result<(), CommitOutcome>) -> T,
    ) -> Result<T, CommitError> {
        let result = self.commit_inner(|| Ok(()));
        let kept = after(
            result
                .as_ref()
                .map(|_| ())
                .map_err(|failure| failure.outcome),
        );
        result.map(|_| kept)
    }

    /// Abort the transaction (no changes persist).
    pub fn rollback(mut self) {
        if let Some(session) = self.session.take() {
            session.rollback();
        }
    }
}

impl Drop for WriteTxn<'_> {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            session.rollback();
        }
        // Released after the rollback and before the registration and the lane permit, whatever the
        // field layout: the next writer must never observe this transaction's reservation.
        self.pending.get_mut().take();
        self.registry.unregister(self.reg_id);
        #[cfg(any(test, feature = "fault-injection"))]
        segment_budget::note_write_end(self.identity(), self.governor);
    }
}

// ---- coordinator apply functions (operate on an open write txn; no commit) -----------------

/// The record a new node is stored as: labels sorted and without doubles, no null properties.
pub(crate) fn node_record(labels: &[LabelId], props: PropMap) -> NodeRecord {
    let mut labels = labels.to_vec();
    labels.sort_unstable_by_key(|l| l.get());
    labels.dedup_by_key(|l| l.get());
    NodeRecord {
        labels,
        props: strip_nulls(props),
    }
}

/// The record a new edge is stored as.
pub(crate) fn edge_record(src: NodeId, dst: NodeId, ty: RelTypeId, props: PropMap) -> EdgeRecord {
    EdgeRecord {
        src,
        dst,
        ty,
        props: strip_nulls(props),
    }
}

/// The one shared implementation for node creation, consumed by both ordinary
/// `WriteTxn::create_node` and bulk `Batch::create_node` (Phase R Slice 5 sub-slice 5b Story 1) —
/// same operation order, same cost tally, same maintenance dispatch, over the neutral
/// `MutationBatch` seam. `ingest_matches_unbatched_creation_exactly` (`tests/ingest_batch.rs`) is
/// the standing regression guard that ordinary and bulk creation stay identical.
fn batch_apply_create_node(
    tables: &mut impl MutationBatch,
    labels: &[LabelId],
    props: PropMap,
) -> Result<(NodeId, WriteCost), StorageError> {
    let rec = node_record(labels, props);
    let (labels, props) = (&rec.labels, &rec.props);

    // Before the id is allocated, so that a refused create stages nothing.
    let pairs: Vec<(u32, u32, &Value)> = labels
        .iter()
        .flat_map(|l| props.iter().map(move |(k, v)| (l.get(), k.get(), v)))
        .collect();
    if let Err(mut refusal) = batch_validate_online_encodability(tables, 0, &pairs) {
        // Read only now, so a create that succeeds costs no extra read.
        if let StorageError::IndexEncodingError { node, .. } = &mut refusal {
            let next = batch_read_u64(tables, CfId::Meta, LogicalValue::Utf8(M_NEXT_NODE))?;
            *node = NodeId(next);
        }
        return Err(refusal);
    }

    let mut cost = WriteCost::default();
    let node_id = batch_alloc_meta(tables, M_NEXT_NODE)?;
    cost.add(0, 8); // tallied with the count-bump below, as one logical unit (unchanged total)

    batch_counter_inc_meta(tables, M_NODE_COUNT)?;
    cost.add(1, 8);

    let encoded = encode(&rec)?;
    cost.add(1, 8 + encoded.len() as u64);
    tables.blind_put(
        CfId::Nodes,
        LogicalValue::U64(node_id),
        LogicalValue::Bytes(&encoded),
    )?;

    for l in labels {
        let key = k_label(l.get(), node_id);
        tables.blind_put(
            CfId::LabelIndex,
            LogicalValue::Bytes(&key),
            LogicalValue::Unit,
        )?;
        cost.add(1, 12);
    }
    for l in labels {
        batch_stat_inc_u32(tables, CfId::StatLabelCount, l.get())?;
        cost.add(1, 12);
    }
    for l in labels {
        for (k, v) in props {
            cost.merge(batch_maintain_prop_index_entry(
                tables,
                l.get(),
                k.get(),
                node_id,
                None,
                Some(v),
            )?);
        }
    }
    Ok((NodeId(node_id), cost))
}

/// The one place ordinary and bulk edge creation deliberately diverge: how
/// `batch_apply_create_edge` applies its two coalescible per-edge counters (`Degree`,
/// `StatReltypeCount`). `Immediate` performs one checked `get`+`insert` per counter, per edge --
/// ordinary `WriteTxn::create_edge`'s existing behavior. `Deferred` accumulates into the existing
/// `EdgeCounterAccumulator`, coalescing same-key touches across a whole `WriteTxn::ingest` batch
/// and flushing once at the end -- bulk `Batch::create_edge`'s existing, unchanged behavior
/// (RD-013/ADR-017: not redesigned by this story, only reattached to the shared structural path).
/// Every other operation in `batch_apply_create_edge` -- endpoint validation, next-edge/live-edge
/// counters, the edge record, `OutAdj`/`InAdj`/`OutPair`, and self-loop maintenance -- is
/// unconditional and identical in both modes.
enum EdgeCounterMode<'a> {
    Immediate,
    Deferred(&'a mut EdgeCounterAccumulator, &'a MemoryGovernor),
}

impl EdgeCounterMode<'_> {
    fn bump_degree(
        &mut self,
        tables: &mut impl MutationBatch,
        node: u64,
        dir: u8,
        ty: u32,
    ) -> Result<(), StorageError> {
        match self {
            Self::Immediate => {
                let key = k_degree(node, dir, ty);
                let cur = batch_read_u64(tables, CfId::Degree, LogicalValue::Bytes(&key))?;
                let next = cur
                    .checked_add(1)
                    .ok_or(StorageError::CounterOverflow("degree"))?;
                batch_write_u64(tables, CfId::Degree, LogicalValue::Bytes(&key), next)
            }
            Self::Deferred(acc, governor) => acc.bump_degree(governor, node, dir, ty),
        }
    }

    fn bump_reltype_count(
        &mut self,
        tables: &mut impl MutationBatch,
        ty: u32,
    ) -> Result<(), StorageError> {
        match self {
            Self::Immediate => batch_stat_inc_u32(tables, CfId::StatReltypeCount, ty),
            Self::Deferred(acc, governor) => acc.bump_reltype_count(governor, ty),
        }
    }
}

/// The one shared structural implementation for edge creation, consumed by both ordinary
/// `WriteTxn::create_edge` (`counters: EdgeCounterMode::Immediate`) and bulk `Batch::create_edge`
/// (`counters: EdgeCounterMode::Deferred`) (Phase R Slice 5 sub-slice 5b Story 2). `EDGES`/
/// `OUT_ADJ`/`IN_ADJ`/`OUT_PAIR`/`SELF_LOOP_DEGREE`/`M_NEXT_EDGE`/`M_EDGE_COUNT`/`M_EDGES_CREATED` are immediate,
/// per-edge, in both modes; only `DEGREE`/`STAT_RELTYPE_COUNT` differ per `EdgeCounterMode` — see
/// its own doc comment. `WriteCost` is charged identically in both modes: the same fixed per-op byte
/// widths, at the same call sites, regardless of whether the underlying table write happens now or
/// is deferred to `ingest()`'s flush, so `WriteLimits` refuse an explicit and a bulk creation at
/// the same point.
fn batch_apply_create_edge(
    tables: &mut impl MutationBatch,
    counters: &mut EdgeCounterMode<'_>,
    src: NodeId,
    dst: NodeId,
    ty: RelTypeId,
    props: PropMap,
) -> Result<(EdgeId, WriteCost), StorageError> {
    if tables
        .point_get(CfId::Nodes, LogicalValue::U64(src.get()))?
        .is_none()
    {
        return Err(StorageError::MissingEndpoint(src));
    }
    if tables
        .point_get(CfId::Nodes, LogicalValue::U64(dst.get()))?
        .is_none()
    {
        return Err(StorageError::MissingEndpoint(dst));
    }
    let edge_id = batch_alloc_meta(tables, M_NEXT_EDGE)?;
    let mut cost = WriteCost::default();
    batch_counter_inc_meta(tables, M_EDGE_COUNT)?;
    // The id, the live-edge count and the created count, charged together.
    cost.add(1, 24);

    let encoded = encode(&edge_record(src, dst, ty, props))?;
    cost.add(1, 8 + encoded.len() as u64);
    tables.blind_put(
        CfId::Edges,
        LogicalValue::U64(edge_id),
        LogicalValue::Bytes(&encoded),
    )?;

    let out_key = k_out(src.get(), ty.get(), edge_id);
    tables.blind_put(
        CfId::OutAdj,
        LogicalValue::Bytes(&out_key),
        LogicalValue::U64(dst.get()),
    )?;
    cost.add(1, 20 + 8);
    let in_key = k_out(dst.get(), ty.get(), edge_id);
    tables.blind_put(
        CfId::InAdj,
        LogicalValue::Bytes(&in_key),
        LogicalValue::U64(src.get()),
    )?;
    cost.add(1, 20 + 8);
    let pair_key = k_pair(src.get(), dst.get(), ty.get(), edge_id);
    tables.blind_put(
        CfId::OutPair,
        LogicalValue::Bytes(&pair_key),
        LogicalValue::Unit,
    )?;
    cost.add(1, 28);

    counters.bump_degree(tables, src.get(), 0, ty.get())?;
    cost.add(1, 13 + 8);
    counters.bump_degree(tables, dst.get(), 1, ty.get())?;
    cost.add(1, 13 + 8);

    counters.bump_reltype_count(tables, ty.get())?;
    cost.add(1, 12);

    if src == dst {
        batch_self_loop_inc(tables, src.get(), ty.get())?;
        cost.add(1, 12 + 8);
    }
    #[cfg(test)]
    edge_creation_tests::at_end_of_creation()?;
    batch_counter_inc_meta(tables, M_EDGES_CREATED)?;
    Ok((EdgeId(edge_id), cost))
}

/// Read one edge record through the neutral batch seam (Phase R Slice 5 sub-slice 5b Story 3),
/// mirroring `batch_lookup_index_catalog`/`batch_lookup_index_job`'s existing "point_get -> decode"
/// shape.
fn batch_read_edge_rec(
    tables: &impl MutationBatch,
    edge: EdgeId,
) -> Result<Option<EdgeRecord>, StorageError> {
    let found = tables
        .point_get(CfId::Edges, LogicalValue::U64(edge.get()))?
        .map(|guard| guard.as_bytes().to_vec());
    match found {
        None => Ok(None),
        Some(b) => Ok(Some(decode(&b)?)),
    }
}

/// The neutral inverse of [`batch_apply_create_edge`] — same operation order, same per-op cost
/// tally, the same `src == dst` self-loop decrement (Phase R Slice 5 sub-slice 5b Story 3).
fn batch_apply_delete_edge(
    tables: &mut impl MutationBatch,
    edge: EdgeId,
) -> Result<WriteCost, StorageError> {
    let rec = batch_read_edge_rec(tables, edge)?.ok_or(StorageError::MissingEdge(edge))?;
    let (src, dst, ty) = (rec.src, rec.dst, rec.ty);
    let mut cost = WriteCost::default();
    tables.blind_delete(CfId::Edges, LogicalValue::U64(edge.get()))?;
    cost.add(1, 8);
    let out_key = k_out(src.get(), ty.get(), edge.get());
    tables.blind_delete(CfId::OutAdj, LogicalValue::Bytes(&out_key))?;
    cost.add(1, 20);
    let in_key = k_out(dst.get(), ty.get(), edge.get());
    tables.blind_delete(CfId::InAdj, LogicalValue::Bytes(&in_key))?;
    cost.add(1, 20);
    let pair_key = k_pair(src.get(), dst.get(), ty.get(), edge.get());
    tables.blind_delete(CfId::OutPair, LogicalValue::Bytes(&pair_key))?;
    cost.add(1, 28);
    batch_dec_degree(tables, src.get(), 0, ty.get())?;
    cost.add(1, 13);
    batch_dec_degree(tables, dst.get(), 1, ty.get())?;
    cost.add(1, 13);
    batch_counter_dec_meta(tables, M_EDGE_COUNT)?;
    cost.add(1, 16);
    batch_stat_dec_u32(tables, CfId::StatReltypeCount, ty.get())?;
    cost.add(1, 12);
    if src == dst {
        batch_self_loop_dec(tables, src.get(), ty.get())?;
        cost.add(1, 12 + 8);
    }
    Ok(cost)
}

/// Bounded existence check over `node`'s incident adjacency rows (Phase R Slice 5 sub-slice 5b
/// Story 4): a short-circuiting bounded traversal per family, each cursor dropped before any
/// subsequent mutation.
fn batch_node_has_edges(tables: &impl MutationBatch, node: u64) -> Result<bool, StorageError> {
    let lo = k_out(node, 0, 0);
    let hi = k_out(node, u32::MAX, u64::MAX);
    let bounds = || TraversalBounds {
        start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
        end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
    };
    {
        let mut cursor = tables.traverse(CfId::OutAdj, bounds())?;
        if cursor.next_entry()?.is_some() {
            return Ok(true);
        }
    }
    let mut cursor = tables.traverse(CfId::InAdj, bounds())?;
    Ok(cursor.next_entry()?.is_some())
}

/// The neutral inverse of [`batch_apply_create_node`] — same idempotent/`NodeHasEdges`-preflight
/// contract, same best-effort property-index cleanup loop, same cost tally (Phase R Slice 5
/// sub-slice 5b Story 4).
fn batch_apply_delete_node(
    tables: &mut impl MutationBatch,
    node: NodeId,
) -> Result<WriteCost, StorageError> {
    let rec = match read_node_rec_neutral(tables, node)? {
        None => return Ok(WriteCost::default()), // idempotent
        Some(r) => r,
    };
    if batch_node_has_edges(tables, node.get())? {
        return Err(StorageError::NodeHasEdges(node));
    }
    let mut cost = WriteCost::default();
    // Best-effort cleanup only (`new = None` never fails encodability, even against an `Online`
    // generation) — the reverse of `batch_apply_create_node`'s insert loop.
    for l in &rec.labels {
        for (k, v) in &rec.props {
            cost.merge(batch_maintain_prop_index_entry(
                tables,
                l.get(),
                k.get(),
                node.get(),
                Some(v),
                None,
            )?);
        }
    }
    for l in &rec.labels {
        let key = k_label(l.get(), node.get());
        tables.blind_delete(CfId::LabelIndex, LogicalValue::Bytes(&key))?;
        cost.add(1, 12);
    }
    for l in &rec.labels {
        batch_stat_dec_u32(tables, CfId::StatLabelCount, l.get())?;
        cost.add(1, 12);
    }
    tables.blind_delete(CfId::Nodes, LogicalValue::U64(node.get()))?;
    cost.add(1, 8);
    batch_counter_dec_meta(tables, M_NODE_COUNT)?;
    cost.add(1, 16);
    Ok(cost)
}

fn batch_lookup_index_definition(
    tables: &impl MutationBatch,
    label: u32,
    prop: u32,
) -> Result<Option<(u32, u32)>, StorageError> {
    let key = k_index_def(label, prop);
    let found = tables
        .point_get(CfId::IndexByDefinition, LogicalValue::Bytes(&key))?
        .map(|guard| {
            let bytes: [u8; 8] = guard
                .as_bytes()
                .try_into()
                .map_err(|_| StorageError::Codec("index definition value not 8 bytes".into()))?;
            Ok::<_, StorageError>(split_gen(&bytes))
        })
        .transpose()?;
    Ok(found)
}

fn batch_lookup_index_catalog(
    tables: &impl MutationBatch,
    index_id: u32,
    generation: u32,
) -> Result<Option<CatalogRow>, StorageError> {
    let key = k_gen(index_id, generation);
    let found = tables
        .point_get(CfId::IndexCatalog, LogicalValue::Bytes(&key))?
        .map(|guard| guard.as_bytes().to_vec());
    match found {
        None => Ok(None),
        Some(b) => Ok(Some(decode(&b)?)),
    }
}

fn batch_validate_online_encodability(
    tables: &impl MutationBatch,
    node: u64,
    pairs: &[(u32, u32, &Value)],
) -> Result<(), StorageError> {
    for &(label, prop, value) in pairs {
        let Some((index_id, generation)) = batch_lookup_index_definition(tables, label, prop)?
        else {
            continue;
        };
        let Some(row) = batch_lookup_index_catalog(tables, index_id, generation)? else {
            continue;
        };
        if row.state == IndexState::Online {
            if let Err(e) = order_key::encode(value) {
                return Err(StorageError::IndexEncodingError {
                    label: LabelId(label),
                    prop: PropKeyId(prop),
                    node: NodeId(node),
                    reason: e.to_string(),
                });
            }
        }
    }
    Ok(())
}

fn batch_apply_prop_index_insert(
    tables: &mut impl MutationBatch,
    index_id: u32,
    generation: u32,
    order_key_bytes: &[u8],
    node: u64,
) -> Result<WriteCost, StorageError> {
    let mut cost = WriteCost::default();
    let key = k_prop_index(index_id, generation, order_key_bytes, node);
    let entry_is_new = tables
        .put_with_prior(
            CfId::PropIndex,
            LogicalValue::Bytes(&key),
            LogicalValue::Unit,
        )?
        .is_none();
    cost.add(1, key.len() as u64);
    if !entry_is_new {
        return Ok(cost);
    }
    batch_stat_inc_gen(
        tables,
        CfId::StatIndexEntryCount,
        k_gen(index_id, generation),
    )?;
    cost.add(1, 8);
    let value_key = k_value_count(index_id, generation, order_key_bytes);
    let row = batch_value_row(tables, &value_key)?;
    let is_new_value = matches!(row, ValueRow::Absent);
    let count = match row {
        ValueRow::Absent => 1,
        ValueRow::Count(count) => count
            .checked_add(1)
            .ok_or_else(|| damaged_value_count(index_id, generation))?,
        ValueRow::Damaged => return Err(damaged_value_count(index_id, generation)),
    };
    tables.blind_put(
        CfId::StatIndexValueCount,
        LogicalValue::Bytes(&value_key),
        LogicalValue::U64(count),
    )?;
    // The row's key and value together are as long as the entry's key.
    cost.add(1, key.len() as u64);
    if is_new_value {
        batch_stat_inc_gen(
            tables,
            CfId::StatIndexDistinctCount,
            k_gen(index_id, generation),
        )?;
        cost.add(1, 8);
    }
    Ok(cost)
}

/// What a removal does with a count that is not there or cannot be read.
#[derive(Debug, Clone, Copy)]
enum Removal {
    /// An ordinary write: refuse rather than guess.
    Write,
    /// Cleanup of a generation: take the count as already gone and go on. `value_goes_on` says
    /// that the next entry has this entry's value, so a count of one is too low to be used.
    Cleanup { value_goes_on: bool },
}

fn batch_apply_prop_index_remove(
    tables: &mut impl MutationBatch,
    index_id: u32,
    generation: u32,
    order_key_bytes: &[u8],
    node: u64,
    removal: Removal,
) -> Result<WriteCost, StorageError> {
    let mut cost = WriteCost::default();
    let key = k_prop_index(index_id, generation, order_key_bytes, node);
    let removed = tables
        .delete_with_prior(CfId::PropIndex, LogicalValue::Bytes(&key))?
        .is_some();
    cost.add(1, key.len() as u64);
    if !removed {
        return Ok(cost);
    }
    batch_stat_dec_gen(
        tables,
        CfId::StatIndexEntryCount,
        k_gen(index_id, generation),
    )?;
    cost.add(1, 8);
    let value_key = k_value_count(index_id, generation, order_key_bytes);
    // `None` is a count that could not be used: what is left of its row goes, and the total of
    // different values stays as it is.
    let left = match (batch_value_row(tables, &value_key)?, removal) {
        // Lowering the total here as well would be a change the segment has not priced.
        (
            ValueRow::Count(1),
            Removal::Cleanup {
                value_goes_on: true,
            },
        ) => None,
        (ValueRow::Count(count), _) => Some(count - 1),
        (ValueRow::Absent | ValueRow::Damaged, Removal::Cleanup { .. }) => None,
        (ValueRow::Absent | ValueRow::Damaged, Removal::Write) => {
            return Err(damaged_value_count(index_id, generation));
        }
    };
    match left {
        Some(left @ 1..) => tables.blind_put(
            CfId::StatIndexValueCount,
            LogicalValue::Bytes(&value_key),
            LogicalValue::U64(left),
        )?,
        Some(0) | None => {
            tables.blind_delete(CfId::StatIndexValueCount, LogicalValue::Bytes(&value_key))?
        }
    }
    cost.add(1, key.len() as u64);
    if left == Some(0) {
        batch_stat_dec_gen(
            tables,
            CfId::StatIndexDistinctCount,
            k_gen(index_id, generation),
        )?;
        cost.add(1, 8);
    }
    Ok(cost)
}

fn batch_stat_dec_gen(
    tables: &mut impl MutationBatch,
    family: CfId,
    key: [u8; 8],
) -> Result<(), StorageError> {
    let current = tables
        .point_get(family, LogicalValue::Bytes(&key))?
        .map(
            |guard| match Codec::U64.decode(guard.as_bytes()).map_err(codec_error)? {
                DecodedValue::U64(value) => Ok::<u64, StorageError>(value),
                _ => unreachable!("u64 codec returned another logical kind"),
            },
        )
        .transpose()?
        .unwrap_or(0);
    let next = current.saturating_sub(1);
    if next == 0 {
        tables.blind_delete(family, LogicalValue::Bytes(&key))
    } else {
        tables.blind_put(family, LogicalValue::Bytes(&key), LogicalValue::U64(next))
    }
}

/// The key of a value's entry count: a `prop_index` key without the node.
fn k_value_count(index_id: u32, generation: u32, order_key_bytes: &[u8]) -> Vec<u8> {
    [&k_gen(index_id, generation)[..], order_key_bytes].concat()
}

/// The stored entry count of a value.
enum ValueRow {
    Absent,
    /// Never zero.
    Count(u64),
    /// Not eight bytes, or zero.
    Damaged,
}

/// Read as bytes, not decoded by the adapter: damage found here concerns one value and must not
/// mark the store unusable.
fn batch_value_row(tables: &impl MutationBatch, key: &[u8]) -> Result<ValueRow, StorageError> {
    let Some(guard) = tables.point_get(CfId::StatIndexValueCount, LogicalValue::Bytes(key))? else {
        return Ok(ValueRow::Absent);
    };
    Ok(
        match <[u8; 8]>::try_from(guard.as_bytes()).map(u64::from_be_bytes) {
            Ok(count) if count > 0 => ValueRow::Count(count),
            _ => ValueRow::Damaged,
        },
    )
}

fn damaged_value_count(index_id: u32, generation: u32) -> StorageError {
    StorageError::Corrupt(format!(
        "{DAMAGED_VALUE_COUNT}index {index_id}, generation {generation}"
    ))
}

fn batch_apply_set_index_catalog(
    tables: &mut impl MutationBatch,
    index_id: u32,
    generation: u32,
    row: &CatalogRow,
) -> Result<WriteCost, StorageError> {
    let key = k_gen(index_id, generation);
    let encoded = encode(row)?;
    let mut cost = WriteCost::default();
    cost.add(1, 8 + encoded.len() as u64);
    tables.blind_put(
        CfId::IndexCatalog,
        LogicalValue::Bytes(&key),
        LogicalValue::Bytes(&encoded),
    )?;
    Ok(cost)
}

fn batch_lookup_index_job(
    tables: &impl MutationBatch,
    job_id: u32,
) -> Result<Option<JobRecord>, StorageError> {
    let found = tables
        .point_get(CfId::IndexJobs, LogicalValue::U32(job_id))?
        .map(|guard| guard.as_bytes().to_vec());
    match found {
        None => Ok(None),
        Some(b) => Ok(Some(decode(&b)?)),
    }
}

fn batch_apply_set_index_job(
    tables: &mut impl MutationBatch,
    job_id: u32,
    record: &JobRecord,
) -> Result<WriteCost, StorageError> {
    let encoded = encode(record)?;
    let mut cost = WriteCost::default();
    cost.add(1, 4 + encoded.len() as u64);
    tables.blind_put(
        CfId::IndexJobs,
        LogicalValue::U32(job_id),
        LogicalValue::Bytes(&encoded),
    )?;
    Ok(cost)
}

/// `MutationBatch`-backed sibling of the raw `remove_index_catalog` (Phase R Slice 5 sub-slice 5d
/// Story 6): no equivalent existed before this pass, since ordinary mutation-time index
/// maintenance only ever sets `index_catalog` rows, never removes them -- only drop-segment cleanup
/// does.
fn batch_remove_index_catalog(
    tables: &mut impl MutationBatch,
    index_id: u32,
    generation: u32,
) -> Result<WriteCost, StorageError> {
    tables.blind_delete(
        CfId::IndexCatalog,
        LogicalValue::Bytes(&k_gen(index_id, generation)),
    )?;
    let mut cost = WriteCost::default();
    cost.add(1, 8);
    Ok(cost)
}

/// `MutationBatch`-backed sibling of the raw `remove_index_stats` (Phase R Slice 5 sub-slice 5d
/// Story 6): removes a fully-cleaned-up generation's now-zero [`STAT_INDEX_ENTRY_COUNT`]/
/// [`STAT_INDEX_DISTINCT_COUNT`] rows, same as the raw version.
fn batch_remove_index_stats(
    tables: &mut impl MutationBatch,
    index_id: u32,
    generation: u32,
) -> Result<WriteCost, StorageError> {
    let key = k_gen(index_id, generation);
    tables.blind_delete(CfId::StatIndexEntryCount, LogicalValue::Bytes(&key))?;
    tables.blind_delete(CfId::StatIndexDistinctCount, LogicalValue::Bytes(&key))?;
    let mut cost = WriteCost::default();
    cost.add(2, 16);
    Ok(cost)
}

/// Neutral property-index maintenance for one `(label, prop, node)` cell across an old and/or new
/// value: `Failed`/`Dropping` generations skip entirely; `Online` removes the old entry, inserts
/// the new one, and errors on an unencodable new value; `Building` removes the old entry then
/// either inserts the new one or marks the generation `Failed` (and, on that failure, syncs the
/// driving job's status and schedules reclaim work) without failing the caller's mutation. Called
/// by ordinary node creation/deletion, label mutation, and node-property mutation, plus bulk node
/// creation (`Batch::create_node`, reachable through `WriteTxn::ingest` -- `Batch` exposes no
/// bulk delete/label/property-mutation counterpart), all routed through the shared neutral batch
/// instead of a raw `w`. Edge-property mutation does **not** call this: edges have no property
/// index in this schema.
fn batch_maintain_prop_index_entry(
    tables: &mut impl MutationBatch,
    label: u32,
    prop: u32,
    node: u64,
    old: Option<&Value>,
    new: Option<&Value>,
) -> Result<WriteCost, StorageError> {
    let mut cost = WriteCost::default();
    let Some((index_id, generation)) = batch_lookup_index_definition(tables, label, prop)? else {
        return Ok(cost);
    };
    let Some(row) = batch_lookup_index_catalog(tables, index_id, generation)? else {
        return Ok(cost);
    };
    if matches!(row.state, IndexState::Failed | IndexState::Dropping) {
        return Ok(cost);
    }
    if let Some(old_v) = old {
        if let Ok(enc) = order_key::encode(old_v) {
            cost.merge(batch_apply_prop_index_remove(
                tables,
                index_id,
                generation,
                &enc,
                node,
                Removal::Write,
            )?);
        }
    }
    if let Some(new_v) = new {
        match order_key::encode(new_v) {
            Ok(enc) => cost.merge(batch_apply_prop_index_insert(
                tables, index_id, generation, &enc, node,
            )?),
            Err(e) if row.state == IndexState::Online => {
                return Err(StorageError::IndexEncodingError {
                    label: LabelId(label),
                    prop: PropKeyId(prop),
                    node: NodeId(node),
                    reason: e.to_string(),
                });
            }
            Err(e) => {
                let error = Some(format!("node {node}: {e}"));
                cost.merge(batch_apply_set_index_catalog(
                    tables,
                    index_id,
                    generation,
                    &CatalogRow {
                        state: IndexState::Failed,
                        error: error.clone(),
                        watermark: row.watermark,
                        job_id: row.job_id,
                    },
                )?);
                // Sync the driving create job's status too, so a `Building` job cannot outlive its
                // generation's move to `Failed` unreconciled (this is the only per-mutation path
                // that can fail a generation, and it already writes `index_catalog` here, so this
                // is one extra write on an already-writing path, not a new hot-path cost).
                if let Some(job_id) = row.job_id {
                    if let Some(mut job) = batch_lookup_index_job(tables, job_id.get())? {
                        if job.status == JobStatus::Building {
                            job.status = JobStatus::Failed;
                            job.error = error;
                            cost.merge(batch_apply_set_index_job(tables, job_id.get(), &job)?);
                        }
                    }
                }
                // A `Building` generation moving to `Failed` here always needs a post-commit
                // scheduler wake (Slice 02) to drive async reclaim work, regardless of whether the
                // driving mutation was one ordinary op or part of a bulk `WriteTxn::ingest` batch --
                // both paths route through this same function, so this is not rely-on-the-
                // periodic-scan territory for either.
                cost.scheduler_work = true;
            }
        }
    }
    Ok(cost)
}

/// Read one node record through the neutral point-read seam (Phase R Slice 5 sub-slice 5b Story 4:
/// generalized from the concrete `SelectedWriteSession` this previously required, to `impl
/// PointRead`, so it serves both a write session and a `MutationBatch` -- both already implement
/// `PointRead`).
fn read_node_rec_neutral(
    reader: &impl PointRead,
    node: NodeId,
) -> Result<Option<NodeRecord>, StorageError> {
    let Some(value) = reader.point_get(CfId::Nodes, LogicalValue::U64(node.get()))? else {
        return Ok(None);
    };
    let bytes = match CfId::Nodes
        .descriptor()
        .value
        .decode(value.as_bytes())
        .map_err(codec_error)?
    {
        DecodedValue::Bytes(bytes) => bytes,
        _ => unreachable!("nodes family value codec returned another logical kind"),
    };
    Ok(Some(decode(bytes)?))
}

/// What an index build reads at `node`: the key of its `prop` value, nothing if it has none, or
/// the message that fails the build. That message is short, to fit the room
/// [`create_segment_reserve`] keeps, and holds no decoder text. A read that fails in the engine is
/// returned as the store's error.
fn node_index_key(
    reader: &impl PointRead,
    node: u64,
    prop: PropKeyId,
) -> Result<Result<Option<Vec<u8>>, String>, StorageError> {
    let problem = match read_node_rec_neutral(reader, NodeId(node)) {
        Ok(Some(record)) => match record.props.get(&prop).map(order_key::encode).transpose() {
            Ok(key) => return Ok(Ok(key)),
            Err(error) => error.to_string(),
        },
        Ok(None) => "record is missing".to_owned(),
        // Only a row's own bytes make a `Codec`: the engine's statuses never become one.
        Err(StorageError::Codec(_)) => "record is unreadable".to_owned(),
        Err(error) => return Err(error),
    };
    Ok(Err(format!("node {node}: {problem}")))
}

/// The neutral inverse-composition of Pass 2's deletion helpers (Phase R Slice 5 sub-slice 5b
/// Story 5): identical governed preflight (governor-reserved dedup scan, distinct-edge cap, early
/// stop, self-loop dedup via `HashSet`) over `BorrowingTraversal` instead of raw selected-engine
/// ranges, then applies every incident edge through [`batch_apply_delete_edge`] and the node
/// through [`batch_apply_delete_node`] — no engine-specific range delete, no policy change.
fn batch_apply_detach_delete(
    tables: &mut impl MutationBatch,
    node: NodeId,
    governor: &MemoryGovernor,
    max_detach_relationships: u64,
) -> Result<WriteCost, StorageError> {
    if read_node_rec_neutral(tables, node)?.is_none() {
        return Ok(WriteCost::default());
    }
    // Preflight: an ONLINE-deduped scan of incident edge ids into a governor-reserved set,
    // stopping as soon as the DISTINCT count exceeds the cap. This bounds preflight memory at
    // ~`max_detach_relationships` (not the node's full incident-edge count) while staying exact —
    // a plain HashSet dedups a self-loop's two raw occurrences (out_adj + in_adj) as it goes, so
    // (unlike an early-stop on the *raw*, pre-dedup count) a self-loop-heavy node whose true
    // distinct count is under the cap can never be falsely rejected. All of this happens BEFORE
    // any mutation (durability.md §5); a node with more distinct relationships than the cap
    // surfaces `WriteTooLarge`, and a scan that outgrows the process memory budget surfaces a
    // resource error, neither ever an unbounded `Vec`.
    let mut reservation = governor.try_reserve(MemoryOwner::DetachStaging, 0)?;
    let mut edge_ids: std::collections::HashSet<u64> = std::collections::HashSet::new();
    let lo = k_out(node.get(), 0, 0);
    let hi = k_out(node.get(), u32::MAX, u64::MAX);
    let bounds = || TraversalBounds {
        start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
        end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
    };
    {
        let mut cursor = tables.traverse(CfId::OutAdj, bounds())?;
        while let Some(entry) = cursor.next_entry()? {
            let key: &[u8; 20] = entry
                .key()
                .try_into()
                .map_err(|_| StorageError::Corrupt("out_adj key not 20 bytes".to_owned()))?;
            let (_, e) = split_out(key);
            if edge_ids.insert(e) {
                charge_id_set(&mut reservation, &edge_ids)?;
            }
            if edge_ids.len() as u64 > max_detach_relationships {
                break;
            }
        }
    } // cursor dropped before the next family's scan and before any mutation
    if edge_ids.len() as u64 <= max_detach_relationships {
        let mut cursor = tables.traverse(CfId::InAdj, bounds())?;
        while let Some(entry) = cursor.next_entry()? {
            let key: &[u8; 20] = entry
                .key()
                .try_into()
                .map_err(|_| StorageError::Corrupt("in_adj key not 20 bytes".to_owned()))?;
            let (_, e) = split_out(key);
            if edge_ids.insert(e) {
                charge_id_set(&mut reservation, &edge_ids)?;
            }
            if edge_ids.len() as u64 > max_detach_relationships {
                break;
            }
        }
    } // cursor dropped before any mutation
    if edge_ids.len() as u64 > max_detach_relationships {
        return Err(StorageError::WriteTooLarge {
            reason: format!(
                "detach_delete on node {node}: at least {} distinct incident relationships exceeds max_detach_relationships {max_detach_relationships}",
                edge_ids.len()
            ),
        });
    }
    let mut cost = WriteCost::default();
    for e in edge_ids {
        // A row named this id, so a relationship with no record is damage, not a missing target.
        let deleted = batch_apply_delete_edge(tables, EdgeId(e)).map_err(|error| match error {
            StorageError::MissingEdge(edge) => StorageError::Corrupt(format!(
                "node {node}: a relationship row names relationship {edge}, which has no record"
            )),
            other => other,
        })?;
        cost.merge(deleted);
    }
    drop(reservation); // the loop consumed the set; its table is freed

    // Every relationship the rows named is gone, so a row still there disagrees with the rest of
    // the store: asking for a detach-delete, which the plain delete's refusal does, cannot help.
    let deleted = batch_apply_delete_node(tables, node).map_err(|error| match error {
        StorageError::NodeHasEdges(node) => StorageError::Corrupt(format!(
            "node {node}: a relationship row is left after its relationships were deleted"
        )),
        other => other,
    })?;
    cost.merge(deleted);
    Ok(cost)
}

/// Grows `reservation` to the size of `ids`' table: a power of two of buckets, at most seven eighths
/// of them in use, each an id and a control byte.
fn charge_id_set(
    reservation: &mut Reservation,
    ids: &std::collections::HashSet<u64>,
) -> Result<(), StorageError> {
    let buckets = (ids.capacity() * 8 / 7).next_power_of_two();
    let bytes = buckets * (size_of::<u64>() + 1);
    let more = bytes.saturating_sub(reservation.bytes());
    if more > 0 {
        reservation.try_grow(more)?;
    }
    Ok(())
}

/// The neutral label-mutation implementation (Phase R Slice 5 sub-slice 5b Story 6): idempotent
/// add/remove against the sorted label record, add-time prevalidation before any write, and
/// label-index/label-statistic maintenance, over `MutationBatch` instead of raw selected-engine
/// table access, reusing the already-neutral
/// `batch_validate_online_encodability`/`batch_maintain_prop_index_entry`.
fn batch_apply_set_label(
    tables: &mut impl MutationBatch,
    node: NodeId,
    label: LabelId,
    add: bool,
) -> Result<WriteCost, StorageError> {
    let mut rec = read_node_rec_neutral(tables, node)?.ok_or(StorageError::MissingNode(node))?;
    let changed = if add {
        if rec.labels.contains(&label) {
            false
        } else {
            rec.labels.push(label);
            rec.labels.sort_unstable();
            true
        }
    } else if let Some(pos) = rec.labels.iter().position(|l| *l == label) {
        rec.labels.remove(pos);
        true
    } else {
        false
    };
    let mut cost = WriteCost::default();
    if changed {
        // Adding a label can newly introduce indexed entries for every current property under
        // (label, propkey) definitions — validate before any writes (ADR-030), same discipline as
        // `batch_apply_create_node`. Removing one only deletes entries, which never fails
        // encodability.
        if add {
            let pairs: Vec<(u32, u32, &Value)> = rec
                .props
                .iter()
                .map(|(k, v)| (label.get(), k.get(), v))
                .collect();
            batch_validate_online_encodability(tables, node.get(), &pairs)?;
        }
        let encoded = encode(&rec)?;
        cost.add(1, 8 + encoded.len() as u64);
        tables.blind_put(
            CfId::Nodes,
            LogicalValue::U64(node.get()),
            LogicalValue::Bytes(&encoded),
        )?;
        let label_key = k_label(label.get(), node.get());
        if add {
            tables.blind_put(
                CfId::LabelIndex,
                LogicalValue::Bytes(&label_key),
                LogicalValue::Unit,
            )?;
        } else {
            tables.blind_delete(CfId::LabelIndex, LogicalValue::Bytes(&label_key))?;
        }
        cost.add(1, 12);
        if add {
            batch_stat_inc_u32(tables, CfId::StatLabelCount, label.get())?;
        } else {
            batch_stat_dec_u32(tables, CfId::StatLabelCount, label.get())?;
        }
        cost.add(1, 12);
        for (k, v) in &rec.props {
            let (old, new) = if add {
                (None, Some(v))
            } else {
                (Some(v), None)
            };
            cost.merge(batch_maintain_prop_index_entry(
                tables,
                label.get(),
                k.get(),
                node.get(),
                old,
                new,
            )?);
        }
    }
    Ok(cost)
}

/// Texts of Grax's own checks on one job's rows, shared with [`is_job_error`].
const CATALOG_ROW_MISSING: &str = "index_catalog missing a row for ";
const LABEL_INDEX_KEY_LEN: &str = "label_index key not 12 bytes";
const PROP_INDEX_KEY_SHORT: &str = "property-index key shorter than its fixed parts";
/// A value count of one generation that cannot be used.
const DAMAGED_VALUE_COUNT: &str = "stat_index_value_count is missing or damaged in ";
/// Names the per-generation entry counter, whose overflow is one job's.
const INDEX_COUNT_STAT: &str = "stat_index_count";

/// Whether `error`, from a segment of one index job, concerns only that job's data. Such a segment
/// failed before its commit, and the other jobs can still run. Anything not listed here may say
/// that the store itself cannot be relied on, the engine's own corruption reports included.
pub(crate) fn is_job_error(error: &StorageError) -> bool {
    match error {
        // Every `Codec` a segment can meet comes from a row's bytes or the adapter's own checks:
        // the engine's statuses never become one.
        StorageError::Codec(_) | StorageError::IndexJobNotFound { .. } => true,
        StorageError::Corrupt(text) => {
            text.starts_with(CATALOG_ROW_MISSING)
                || text.starts_with(DAMAGED_VALUE_COUNT)
                || text == LABEL_INDEX_KEY_LEN
                || text == PROP_INDEX_KEY_SHORT
        }
        StorageError::CounterOverflow(counter) => *counter == INDEX_COUNT_STAT,
        _ => false,
    }
}

fn corrupt_catalog_missing(index_id: IndexId, generation: Generation) -> StorageError {
    StorageError::Corrupt(format!(
        "{CATALOG_ROW_MISSING}{index_id:?}/{generation:?} that index_by_definition points at"
    ))
}

/// `CREATE INDEX`'s atomic registration (P3 scope item 6, ADR-060). Allocates a fresh generation
/// and a durable `Building` job, unless the current definition is already `Building`/`Online`
/// (error) or `Failed` (retired to `Dropping` with its own cleanup job first — "retry from FAILED
/// ... registers a new ID/generation," not just a new generation of the same id). A current
/// `Dropping` generation is left untouched: it is already independently being cleaned up (found
/// later by a catalog scan, not through `index_by_definition`, which this call is about to
/// overwrite), so a fresh generation is simply registered alongside it, exactly as if there had
/// been no existing definition at all. Neutral over the selected write session (Phase R Slice 5
/// sub-slice 5c Story 4): every read goes through `crate::read::index_definition`/`index_catalog`
/// (both already generic over `impl PointRead`, so no `IndexJobRead` construction is needed here
/// any more) and every write goes through Pass 1's `ddl_alloc_u32`/`ddl_alloc_generation`/
/// `ddl_set_index_definition`/`ddl_set_index_job`/`ddl_set_index_catalog`.
fn apply_create_index(
    session: &SelectedWriteSession<'_>,
    positions: &ResumePositions,
    label: u32,
    prop: u32,
) -> Result<(u32, WriteCost), StorageError> {
    let mut cost = WriteCost::default();
    if let Some((index_id, generation)) = crate::read::index_definition(session, label, prop)? {
        let row = crate::read::index_catalog(session, index_id.get(), generation.get())?
            .ok_or_else(|| corrupt_catalog_missing(index_id, generation))?;
        match row.state {
            IndexState::Building | IndexState::Online => {
                return Err(StorageError::IndexAlreadyExists {
                    label: LabelId(label),
                    prop: PropKeyId(prop),
                });
            }
            IndexState::Failed => {
                let (cleanup_job_id, c) = ddl_alloc_u32(session, M_NEXT_INDEX_JOB)?;
                cost.merge(c);
                cost.merge(ddl_set_index_job(
                    session,
                    cleanup_job_id,
                    &JobRecord {
                        kind: JobKind::Drop,
                        index_id,
                        generation,
                        label: LabelId(label),
                        prop: PropKeyId(prop),
                        status: JobStatus::Dropping,
                        error: None,
                        // `row.watermark` was Building's NodeId-scan progress -- meaningless to
                        // cleanup, which counts removed entries from zero and needs no persisted
                        // resume point at all (see `CatalogRow::watermark`'s doc comment).
                        progress: None,
                    },
                )?);
                cost.merge(ddl_set_index_catalog(
                    session,
                    index_id.get(),
                    generation.get(),
                    &CatalogRow {
                        state: IndexState::Dropping,
                        error: row.error,
                        watermark: None,
                        job_id: Some(IndexJobId(cleanup_job_id)),
                    },
                )?);
            }
            IndexState::Dropping => {}
        }
    }

    let (new_index_id, c) = ddl_alloc_u32(session, M_NEXT_INDEX)?;
    cost.merge(c);
    let (new_generation, c) = ddl_alloc_generation(session, new_index_id)?;
    cost.merge(c);
    cost.merge(ddl_set_index_definition(
        session,
        label,
        prop,
        new_index_id,
        new_generation,
    )?);
    let (create_job_id, c) = ddl_alloc_u32(session, M_NEXT_INDEX_JOB)?;
    cost.merge(c);
    cost.merge(ddl_set_index_job(
        session,
        create_job_id,
        &JobRecord {
            kind: JobKind::Create,
            index_id: IndexId(new_index_id),
            generation: Generation(new_generation),
            label: LabelId(label),
            prop: PropKeyId(prop),
            status: JobStatus::Building,
            error: None,
            progress: None,
        },
    )?);
    // The raw setters can have put a `Dropping` generation at this identity and cleaned part of it.
    positions.clear((new_index_id, new_generation));
    cost.merge(ddl_set_index_catalog(
        session,
        new_index_id,
        new_generation,
        &CatalogRow {
            state: IndexState::Building,
            error: None,
            watermark: None,
            job_id: Some(IndexJobId(create_job_id)),
        },
    )?);
    // A committed CREATE INDEX registration is new scheduler work (backfill) — wake on commit.
    cost.scheduler_work = true;
    Ok((create_job_id, cost))
}

/// `DROP INDEX`'s atomic withdrawal (P3 scope item 6, ADR-060): removes the logical mapping,
/// cancels an in-flight `Building` create job (if any — a `Failed`/`Online` generation has none to
/// cancel), and spawns a cleanup job while moving the generation to `Dropping`. Neutral over the
/// selected write session (Phase R Slice 5 sub-slice 5c Story 6): every read goes through
/// `crate::read::index_definition`/`index_catalog`/Pass 2's `ddl_read_registered_job`, and every
/// write goes through `ddl_remove_index_definition`/`ddl_alloc_u32`/`ddl_set_index_job`/
/// `ddl_set_index_catalog`.
fn apply_drop_index(
    session: &SelectedWriteSession<'_>,
    label: u32,
    prop: u32,
) -> Result<(u32, WriteCost), StorageError> {
    let mut cost = WriteCost::default();
    let Some((index_id, generation)) = crate::read::index_definition(session, label, prop)? else {
        return Err(StorageError::IndexNotFound {
            label: LabelId(label),
            prop: PropKeyId(prop),
        });
    };
    let row = crate::read::index_catalog(session, index_id.get(), generation.get())?
        .ok_or_else(|| corrupt_catalog_missing(index_id, generation))?;

    cost.merge(ddl_remove_index_definition(session, label, prop)?);

    if row.state == IndexState::Building {
        if let Some(job_id) = row.job_id {
            if let Some(mut job) = ddl_read_registered_job(session, job_id.get())? {
                job.status = JobStatus::Cancelled;
                cost.merge(ddl_set_index_job(session, job_id.get(), &job)?);
            }
        }
    }

    let (cleanup_job_id, c) = ddl_alloc_u32(session, M_NEXT_INDEX_JOB)?;
    cost.merge(c);
    cost.merge(ddl_set_index_job(
        session,
        cleanup_job_id,
        &JobRecord {
            kind: JobKind::Drop,
            index_id,
            generation,
            label: LabelId(label),
            prop: PropKeyId(prop),
            status: JobStatus::Dropping,
            error: None,
            // `row.watermark` was Building's NodeId-scan progress (or unset, for an Online/Failed
            // generation) -- meaningless to cleanup, which counts removed entries from zero and
            // needs no persisted resume point at all (see `CatalogRow::watermark`'s doc comment).
            progress: None,
        },
    )?);
    cost.merge(ddl_set_index_catalog(
        session,
        index_id.get(),
        generation.get(),
        &CatalogRow {
            state: IndexState::Dropping,
            error: row.error,
            watermark: None,
            job_id: Some(IndexJobId(cleanup_job_id)),
        },
    )?);
    // A committed DROP INDEX registration is new scheduler work (cleanup) — wake on commit.
    cost.scheduler_work = true;
    Ok((cleanup_job_id, cost))
}

/// Every durable row of the index definition and job families, read through the one lease `lease`.
fn index_ddl_rows_in(lease: &SnapshotLease) -> Result<IndexDdlRowsForTest, StorageError> {
    let mut definitions = Vec::new();
    let mut cursor = lease.traverse(CfId::IndexByDefinition, TraversalBounds::UNBOUNDED)?;
    while let Some(entry) = cursor.next_entry()? {
        let key: [u8; 8] = entry
            .key()
            .try_into()
            .map_err(|_| StorageError::Codec("index_by_definition key not 8 bytes".to_owned()))?;
        let value: [u8; 8] = entry
            .value()
            .try_into()
            .map_err(|_| StorageError::Codec("index_by_definition value not 8 bytes".to_owned()))?;
        definitions.push((key, value));
    }

    let mut jobs = Vec::new();
    let mut cursor = lease.traverse(CfId::IndexJobs, TraversalBounds::UNBOUNDED)?;
    while let Some(entry) = cursor.next_entry()? {
        let key: [u8; 4] = entry
            .key()
            .try_into()
            .map_err(|_| StorageError::Codec("index_jobs key not 4 bytes".to_owned()))?;
        jobs.push((u32::from_be_bytes(key), entry.value().to_vec()));
    }
    Ok(IndexDdlRowsForTest { definitions, jobs })
}

/// Calls `visit` with the job of every `Building` or `Dropping` generation, read through the one
/// lease `lease`.
fn for_each_due_job(
    lease: &SnapshotLease,
    mut visit: impl FnMut(IndexJobId),
) -> Result<(), StorageError> {
    let mut cursor = lease.traverse(CfId::IndexCatalog, TraversalBounds::UNBOUNDED)?;
    while let Some(entry) = cursor.next_entry()? {
        let row: CatalogRow = decode(entry.value())?;
        if matches!(row.state, IndexState::Building | IndexState::Dropping) {
            row.job_id.into_iter().for_each(&mut visit);
        }
    }
    Ok(())
}

/// The jobs of every due generation read through `lease`, all at once (the unit tests' reference).
#[cfg(test)]
fn due_index_jobs_in(lease: &SnapshotLease) -> Result<Vec<IndexJobId>, StorageError> {
    let mut out = Vec::new();
    for_each_due_job(lease, |job| out.push(job))?;
    Ok(out)
}

/// The most catalog rows one discovery batch examines in production.
const DUE_BATCH_JOBS: usize = 64;

/// One discovery batch. The list is declared before its reservation, so it is freed first.
pub(crate) struct DueBatch {
    pub(crate) jobs: Vec<IndexJobId>,
    _staged: Reservation,
}

/// A position in the catalog's key order. Positions are bounds, not row lookups, so one whose row
/// has been deleted still means "the next key at or after it".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Start {
    /// From this key, included.
    At([u8; 8]),
    /// From the key after this one.
    After([u8; 8]),
}

/// What a maintenance reader left as it is, to go on with the rest.
pub(crate) enum Skipped<'a> {
    /// A catalog row that cannot be read, by its key.
    CatalogRow(&'a [u8]),
    /// A `Failed` generation one of whose own records cannot be decoded.
    Generation(u32, u32),
    /// A generation whose retirement alone is over the write limits.
    OversizedGeneration,
    /// A job record that pruning cannot use, by its key.
    JobRecord(&'a [u8]),
    /// A catalog row that cannot be read and so keeps pruning from deleting anything, by its key.
    HistoryHeld(&'a [u8]),
}

/// Where a reader reports what it passes over. Without one, a failure to read is returned.
pub(crate) type SkipSink<'a> = Option<&'a dyn Fn(Skipped<'_>, &StorageError)>;

fn pass_over(
    skip: SkipSink<'_>,
    what: Skipped<'_>,
    error: StorageError,
) -> Result<(), StorageError> {
    let Some(report) = skip else {
        return Err(error);
    };
    report(what, &error);
    Ok(())
}

/// Calls `visit` with each due job among up to `take` catalog rows at or after `from`, stopping short
/// of the sweep origin `until`, and returns the last key examined if a further row in range follows,
/// whether or not any examined row was due.
fn walk_due_jobs(
    lease: &SnapshotLease,
    from: Option<Start>,
    until: Option<Start>,
    take: usize,
    visit: &mut dyn FnMut(IndexJobId),
    skip: SkipSink<'_>,
) -> Result<Option<[u8; 8]>, StorageError> {
    let start = match &from {
        Some(Start::At(key)) => TraversalBound::Included(LogicalValue::Bytes(key)),
        Some(Start::After(key)) => TraversalBound::Excluded(LogicalValue::Bytes(key)),
        None => TraversalBound::Unbounded,
    };
    let end = match &until {
        Some(Start::At(key)) => TraversalBound::Excluded(LogicalValue::Bytes(key)),
        Some(Start::After(key)) => TraversalBound::Included(LogicalValue::Bytes(key)),
        None => TraversalBound::Unbounded,
    };
    let mut cursor = lease.traverse(CfId::IndexCatalog, TraversalBounds { start, end })?;
    let (mut examined, mut last) = (0usize, None);
    while let Some(entry) = cursor.next_entry()? {
        if examined == take {
            return Ok(last);
        }
        let Ok(key) = <[u8; 8]>::try_from(entry.key()) else {
            // No resume position can name such a key, so it does not count toward the batch.
            let error = StorageError::Corrupt("index_catalog key not 8 bytes".to_owned());
            pass_over(skip, Skipped::CatalogRow(entry.key()), error)?;
            continue;
        };
        examined += 1;
        last = Some(key);
        let row: CatalogRow = match decode(entry.value()) {
            Ok(row) => row,
            Err(error) => {
                pass_over(skip, Skipped::CatalogRow(&key), error)?;
                continue;
            }
        };
        if let (true, Some(job)) = (
            matches!(row.state, IndexState::Building | IndexState::Dropping),
            row.job_id,
        ) {
            visit(job);
        }
    }
    Ok(None)
}

/// Whether any `index_catalog` row currently has `state`. A full-table scan (bounded by DDL
/// activity, not graph size — see [`Database::due_index_jobs`]'s doc comment). Neutral over the
/// snapshot's owned traversal (Phase R Slice 5 sub-slice 5e Story 1) — the selected
/// implementation knows only "fixed 8-byte key, bytes value, ascending range," never `IndexState`
/// or reclamation eligibility.
fn any_catalog_row_in_state(
    snapshot: &SnapshotLease,
    state: IndexState,
    skip: SkipSink<'_>,
) -> Result<bool, StorageError> {
    let mut cursor = snapshot.traverse(CfId::IndexCatalog, TraversalBounds::UNBOUNDED)?;
    while let Some(entry) = cursor.next_entry()? {
        let row: CatalogRow = match decode(entry.value()) {
            Ok(row) => row,
            Err(error) => {
                pass_over(skip, Skipped::CatalogRow(entry.key()), error)?;
                continue;
            }
        };
        if row.state == state {
            return Ok(true);
        }
    }
    Ok(false)
}

/// What a maintenance call returns for `failure`. It is the partial completion, built in the slot
/// the call took before it asked for the write lane, if an earlier commit of the call changed the
/// store (`committed`), or if the failure is from a commit whose outcome is unknown; otherwise, and
/// without a slot, it is the cause as it is.
fn reported(
    failure: CommitError,
    slot: Option<ReportSlot>,
    committed: bool,
    confirmed: impl FnOnce() -> MaintenanceProgress,
) -> StorageError {
    match slot {
        Some(slot) if committed || failure.outcome == CommitOutcome::Unknown => {
            slot.report(confirmed(), failure.outcome, failure.error)
        }
        _ => failure.error,
    }
}

/// Where a pruning call stopped: what its earlier commits deleted, and the failure.
struct PruneStop {
    pruned: u64,
    failure: CommitError,
}

/// What one reclamation call listed before asking for the write lane, and how far it has got.
struct ReclaimScope {
    frontier: StagedList<(u32, u32)>,
    /// The first listed generation not yet dealt with.
    next: usize,
    /// The cleanup jobs created so far, with room for one for each listed generation.
    ids: StagedList<IndexJobId>,
    /// The first refusal of a generation that does not fit the write limits by itself. It is
    /// returned once the whole list has been gone through; any other failure takes its place.
    skipped: Option<StorageError>,
}

/// The end of a list: the jobs created, or the refusal of the first generation skipped.
fn finished_reclaim(
    ids: StagedList<IndexJobId>,
    skipped: Option<StorageError>,
) -> Result<ReclaimStep, ReclaimStop> {
    match skipped {
        None => Ok(ReclaimStep::Done(ids)),
        Some(refused) => Err(ReclaimStop {
            ids: Some(ids),
            failure: refused.into(),
        }),
    }
}

/// What one chunk of reclamation left to do.
enum ReclaimStep {
    More(ReclaimScope),
    Done(StagedList<IndexJobId>),
}

/// Where a reclamation call stopped: the failure, and the cleanup jobs its earlier commits created,
/// with no list if it stopped before it first asked for the lane.
struct ReclaimStop {
    ids: Option<StagedList<IndexJobId>>,
    failure: CommitError,
}

/// Retires listed generations from `next` while their planned writes fit the write limits together.
/// One that does not fit by itself is left as it is, with nothing written and no job id taken, and
/// its refusal is kept in `skipped` if it is the first.
fn retire_listed_generations(
    w: &WriteTxn<'_>,
    frontier: &[(u32, u32)],
    next: &mut usize,
    ids: &mut Vec<IndexJobId>,
    skipped: &mut Option<StorageError>,
    skip: SkipSink<'_>,
) -> Result<(), StorageError> {
    let mut budget = SegmentBudget::new(w.core.limits);
    let confirmed = ids.len();
    while let Some(&(index_id, generation)) = frontier.get(*next) {
        let target = match read_reclaim_target(w.session(), index_id, generation) {
            Ok(Some(target)) => target,
            Ok(None) => {
                *next += 1;
                continue;
            }
            Err(error @ StorageError::Codec(_)) => {
                pass_over(skip, Skipped::Generation(index_id, generation), error)?;
                *next += 1;
                continue;
            }
            Err(error) => return Err(error),
        };
        let plan = plan_reclaim_failed_generation(w.session(), index_id, generation, target)?;
        match budget.charge(plan.cost) {
            Ok(()) => {}
            // Nothing is charged yet, so the refusal is of this generation's own writes.
            Err(refused) if ids.len() == confirmed => {
                // Told now: a later failure takes this refusal's place in the call's result.
                if let Some(report) = skip {
                    report(Skipped::OversizedGeneration, &refused);
                }
                skipped.get_or_insert(refused);
                *next += 1;
                continue;
            }
            // It is planned again in the next chunk's transaction.
            Err(_) => break,
        }
        let job_id = apply_reclaim_failed_generation(w.session(), index_id, generation, plan)?;
        ids.push(IndexJobId(job_id));
        *next += 1;
    }
    Ok(())
}

/// Every `(IndexId, Generation)` whose `Failed` row names a job record that exists.
fn for_each_reclaimable(
    snapshot: &SnapshotRead,
    skip: SkipSink<'_>,
    mut visit: impl FnMut((u32, u32)),
) -> Result<(), StorageError> {
    let mut cursor = snapshot
        .lease()
        .traverse(CfId::IndexCatalog, TraversalBounds::UNBOUNDED)?;
    while let Some(entry) = cursor.next_entry()? {
        let row: CatalogRow = match decode(entry.value()) {
            Ok(row) => row,
            Err(error) => {
                pass_over(skip, Skipped::CatalogRow(entry.key()), error)?;
                continue;
            }
        };
        if row.state != IndexState::Failed {
            continue;
        }
        let Ok(key) = <[u8; 8]>::try_from(entry.key()) else {
            let error = StorageError::Corrupt("index_catalog key is not 8 bytes".to_owned());
            pass_over(skip, Skipped::CatalogRow(entry.key()), error)?;
            continue;
        };
        if let Some(job_id) = reclaim_reference(&row) {
            match snapshot.index_job(job_id.get()) {
                Ok(Some(_)) => visit(split_gen(&key)),
                Ok(None) => {}
                Err(error @ StorageError::Codec(_)) => {
                    let (index_id, generation) = split_gen(&key);
                    pass_over(skip, Skipped::Generation(index_id, generation), error)?;
                }
                Err(error) => return Err(error),
            }
        }
    }
    Ok(())
}

/// The job record a catalog row's reclamation will read. Reclamation takes the target's label and
/// property from that record, so pruning must keep every record this names.
fn reclaim_reference(row: &CatalogRow) -> Option<IndexJobId> {
    if row.state == IndexState::Failed {
        row.job_id
    } else {
        None
    }
}

/// Removes from `ids`, which is sorted ascending, every job a catalog row's reclamation will read.
fn remove_reclaim_references(
    local: &impl BorrowingTraversal,
    skip: SkipSink<'_>,
    ids: &mut Vec<u32>,
) -> Result<bool, StorageError> {
    let mut cursor = local.traverse(CfId::IndexCatalog, TraversalBounds::UNBOUNDED)?;
    while let Some(entry) = cursor.next_entry()? {
        let row: CatalogRow = match decode(entry.value()) {
            Ok(row) => row,
            Err(error) => {
                pass_over(skip, Skipped::HistoryHeld(entry.key()), error)?;
                return Ok(false);
            }
        };
        if let Some(job_id) = reclaim_reference(&row) {
            if let Ok(at) = ids.binary_search(&job_id.get()) {
                ids.remove(at);
            }
        }
    }
    Ok(true)
}

/// Everything one reclamation writes, read and priced before any of it is written.
struct ReclaimPlan {
    /// The `(label, prop)` mapping to withdraw, if it still points at the generation.
    withdraw: Option<(u32, u32)>,
    cleanup_job_id: u32,
    job: JobRecord,
    row: CatalogRow,
    cost: WriteCost,
}

/// The records of one generation that retiring it reads.
struct ReclaimTarget {
    row: CatalogRow,
    old_job: JobRecord,
    /// The definition of its target still points at it.
    still_mapped: bool,
}

/// Reads the generation's own records, or `None` if it is not to be retired.
fn read_reclaim_target(
    session: &SelectedWriteSession<'_>,
    index_id: u32,
    generation: u32,
) -> Result<Option<ReclaimTarget>, StorageError> {
    let Some(row) = crate::read::index_catalog(session, index_id, generation)? else {
        return Ok(None);
    };
    let Some(old_job_id) = reclaim_reference(&row) else {
        return Ok(None);
    };
    let Some(old_job) = ddl_read_registered_job(session, old_job_id.get())? else {
        return Ok(None);
    };
    let (label, prop) = (old_job.label.get(), old_job.prop.get());
    let still_mapped = crate::read::index_definition(session, label, prop)?
        == Some((IndexId(index_id), Generation(generation)));
    Ok(Some(ReclaimTarget {
        row,
        old_job,
        still_mapped,
    }))
}

/// Prices and builds what [`apply_reclaim_failed_generation`] would write.
fn plan_reclaim_failed_generation(
    session: &SelectedWriteSession<'_>,
    index_id: u32,
    generation: u32,
    target: ReclaimTarget,
) -> Result<ReclaimPlan, StorageError> {
    let ReclaimTarget {
        row,
        old_job,
        still_mapped,
    } = target;
    let (label, prop) = (old_job.label.get(), old_job.prop.get());
    let cleanup_job_id = u32::try_from(crate::read::meta_u64(session, M_NEXT_INDEX_JOB)?)
        .map_err(|_| StorageError::CounterOverflow(M_NEXT_INDEX_JOB))?;
    let job = JobRecord {
        kind: JobKind::Drop,
        index_id: IndexId(index_id),
        generation: Generation(generation),
        label: old_job.label,
        prop: old_job.prop,
        status: JobStatus::Dropping,
        error: None,
        progress: None,
    };
    let row = CatalogRow {
        state: IndexState::Dropping,
        error: row.error,
        watermark: None,
        job_id: Some(IndexJobId(cleanup_job_id)),
    };

    // Priced apart from the `ddl_*` helpers, so that applying the plan can check one against the
    // other: the definition key, the counter value, then each record with its key.
    let mut cost = WriteCost::default();
    if still_mapped {
        cost.add(1, 8);
    }
    cost.add(1, 8);
    cost.add(1, 4 + encode(&job)?.len() as u64);
    cost.add(1, 8 + encode(&row)?.len() as u64);

    Ok(ReclaimPlan {
        withdraw: still_mapped.then_some((label, prop)),
        cleanup_job_id,
        job,
        row,
        cost,
    })
}

/// Retire one bare `Failed` generation to `Dropping` with a fresh cleanup job (see
/// [`Database::reclaim_failed_generations`]) — mirrors `apply_create_index`'s `Failed` branch
/// exactly, minus registering a replacement generation, since there is no create request driving
/// this; the scheduler discovered it on its own via a catalog scan. `label`/`prop` come from the
/// original create job's own record (`index_by_definition` may already point somewhere else, or
/// nowhere, by the time this runs — the job record is the one place that target reliably survives,
/// same reasoning as `DROP INDEX`'s withdrawal, see [`JobRecord`]'s doc comment). `plan` must come
/// from [`plan_reclaim_failed_generation`] over this same transaction, for a target that
/// [`read_reclaim_target`] read there: it re-reads the row and gives none if it is no longer
/// `Failed` or has no attributable driving job. Returns the cleanup job's id. Neutral over the
/// selected write session: the two read through
/// `crate::read::index_catalog`/`index_definition` and `ddl_read_registered_job`, and the writes
/// here go through `ddl_remove_index_definition`/`ddl_alloc_u32`/`ddl_set_index_job`/
/// `ddl_set_index_catalog` — the same neutral helpers `apply_create_index`/`apply_drop_index`
/// already established, so this function no longer constructs `IndexJobRead` at all.
fn apply_reclaim_failed_generation(
    session: &SelectedWriteSession<'_>,
    index_id: u32,
    generation: u32,
    plan: ReclaimPlan,
) -> Result<u32, StorageError> {
    let mut cost = WriteCost::default();

    // Withdraw `index_by_definition` for this (label, prop) — exactly as `DROP INDEX` does before
    // moving a generation to `Dropping`. Reclaim is an autonomous drop of a failed index; without
    // this, the mapping would dangle at this generation after cleanup removes its catalog row, and a
    // later `CREATE`/`DROP INDEX` on the same (label, prop) would fault with `corrupt_catalog_missing`.
    // Guarded on the mapping still pointing *here*, so a retry that already remapped (label, prop) to
    // a newer generation is never clobbered.
    if let Some((label, prop)) = plan.withdraw {
        cost.merge(ddl_remove_index_definition(session, label, prop)?);
    }

    let (cleanup_job_id, c) = ddl_alloc_u32(session, M_NEXT_INDEX_JOB)?;
    debug_assert_eq!(cleanup_job_id, plan.cleanup_job_id);
    cost.merge(c);
    cost.merge(ddl_set_index_job(session, cleanup_job_id, &plan.job)?);
    cost.merge(ddl_set_index_catalog(
        session, index_id, generation, &plan.row,
    )?);
    debug_assert_eq!(
        (cost.mutations, cost.bytes),
        (plan.cost.mutations, plan.cost.bytes)
    );
    Ok(cleanup_job_id)
}

/// The number of `index_jobs` rows currently in a terminal [`JobStatus`] (see
/// [`Database::prune_index_job_history`]'s doc comment). Neutral over the snapshot's owned
/// traversal (Phase R Slice 5 sub-slice 5e Story 2) — the selected implementation knows only "u32
/// key, bytes value, ascending range," never `JobStatus` or terminality.
fn terminal_index_job_count(
    snapshot: &SnapshotLease,
    skip: SkipSink<'_>,
) -> Result<u64, StorageError> {
    let mut cursor = snapshot.traverse(CfId::IndexJobs, TraversalBounds::UNBOUNDED)?;
    let mut n = 0u64;
    while let Some(entry) = cursor.next_entry()? {
        // Deleting needs the key, so the scheduler's count leaves out a record without a usable
        // one; the public call counts it and fails when it comes to list it.
        let terminal = match skip {
            Some(_) => terminal_job_id(entry.key(), entry.value(), skip)?.is_some(),
            None => decode::<JobRecord>(entry.value())?.status.is_terminal(),
        };
        n += u64::from(terminal);
    }
    Ok(n)
}

/// Every `IndexJobId` currently in a terminal [`JobStatus`], in ascending order, which is the
/// family's big-endian key order.
fn for_each_terminal_job(
    snapshot: &SnapshotLease,
    skip: SkipSink<'_>,
    mut visit: impl FnMut(u32),
) -> Result<(), StorageError> {
    let mut cursor = snapshot.traverse(CfId::IndexJobs, TraversalBounds::UNBOUNDED)?;
    while let Some(entry) = cursor.next_entry()? {
        if let Some(job_id) = terminal_job_id(entry.key(), entry.value(), skip)? {
            visit(job_id);
        }
    }
    Ok(())
}

/// The id of an `index_jobs` row whose job is terminal.
fn terminal_job_id(
    key: &[u8],
    value: &[u8],
    skip: SkipSink<'_>,
) -> Result<Option<u32>, StorageError> {
    let job: JobRecord = match decode(value) {
        Ok(job) => job,
        Err(error) => {
            pass_over(skip, Skipped::JobRecord(key), error)?;
            return Ok(None);
        }
    };
    if !job.status.is_terminal() {
        return Ok(None);
    }
    let Ok(id) = <[u8; 4]>::try_from(key) else {
        let error = StorageError::Corrupt("index_jobs key is not 4 bytes".to_owned());
        pass_over(skip, Skipped::JobRecord(key), error)?;
        return Ok(None);
    };
    Ok(Some(u32::from_be_bytes(id)))
}

/// Every job a catalog row's reclamation will read, once for each row that names it. `false` if a
/// row could not be read, so that the jobs visited may not be all of them.
fn for_each_reference(
    snapshot: &SnapshotLease,
    skip: SkipSink<'_>,
    mut visit: impl FnMut(u32),
) -> Result<bool, StorageError> {
    let mut cursor = snapshot.traverse(CfId::IndexCatalog, TraversalBounds::UNBOUNDED)?;
    while let Some(entry) = cursor.next_entry()? {
        let row: CatalogRow = match decode(entry.value()) {
            Ok(row) => row,
            Err(error) => {
                pass_over(skip, Skipped::HistoryHeld(entry.key()), error)?;
                return Ok(false);
            }
        };
        if let Some(job_id) = reclaim_reference(&row) {
            visit(job_id.get());
        }
    }
    Ok(true)
}

/// How many `index_jobs` rows are terminal, counted inside a write without listing them.
fn count_terminal_index_jobs(
    local: &impl BorrowingTraversal,
    skip: SkipSink<'_>,
) -> Result<usize, StorageError> {
    let mut cursor = local.traverse(CfId::IndexJobs, TraversalBounds::UNBOUNDED)?;
    let mut count = 0;
    while let Some(entry) = cursor.next_entry()? {
        count += usize::from(terminal_job_id(entry.key(), entry.value(), skip)?.is_some());
    }
    Ok(count)
}

/// Deletes, from the front of the captured list, the jobs that may still go, never more than the
/// bound is now exceeded by nor than the write limits admit. It takes what it examined off the list
/// and returns how many it deleted and whether more may go. The capture is only a list of
/// candidates: each is checked again here. A first deletion the limits refuse is the error.
fn delete_captured_jobs(
    w: &WriteTxn<'_>,
    cap: u32,
    scope: &mut Vec<u32>,
    skip: SkipSink<'_>,
) -> Result<(u64, bool), StorageError> {
    let excess = {
        let batch = w.session().mutation_batch()?;
        let excess = count_terminal_index_jobs(&batch, skip)?.saturating_sub(cap as usize);
        if excess > 0 && !remove_reclaim_references(&batch, skip, scope)? {
            return Ok((0, false));
        }
        excess
    };
    let mut budget = SegmentBudget::new(w.core.limits);
    let (mut examined, mut deleted) = (0, 0);
    for &job_id in scope.iter() {
        if deleted == excess {
            break;
        }
        let job = match ddl_read_registered_job(w.session(), job_id) {
            Ok(job) => job,
            Err(error @ StorageError::Codec(_)) => {
                pass_over(skip, Skipped::JobRecord(&job_id.to_be_bytes()), error)?;
                None
            }
            Err(error) => return Err(error),
        };
        if job.is_some_and(|job| job.status.is_terminal()) {
            let mut cost = WriteCost::default();
            cost.add(1, 4);
            match budget.charge(cost) {
                Ok(()) => {}
                Err(refused) if deleted == 0 => return Err(refused),
                Err(_) => break,
            }
            ddl_remove_index_job(w.session(), job_id)?;
            deleted += 1;
        }
        examined += 1;
    }
    scope.drain(..examined);
    Ok((deleted as u64, !scope.is_empty() && deleted < excess))
}

/// Up to `limit` node ids carrying `label`, `label_index`-ordered, strictly after `start - 1` (i.e.
/// starting at `start`); `true` iff at least one more matching node exists beyond what's returned
/// (so the caller knows whether this segment reached the end of the label's range). Bounded exactly
/// like [`crate::label_seek`]'s underlying range — touches `O(limit)` pages, never `O(|label|)`.
/// Neutral replacement for the former raw `scan_label_from` (Phase R Slice 5 sub-slice 5d Story 2,
/// generalized in Story 4): reads through the already-existing `CfId::LabelIndex` borrowing
/// traversal arm. Generic over `impl BorrowingTraversal` (Story 4) so it works with either a
/// `MutationBatch` (the neutral capability `run_create_segment` holds once its own raw-transaction
/// parameter is removed) or, in principle, any other borrowing-traversal-capable product — this
/// function itself neither knows nor cares which.
fn scan_label_from_neutral(
    local: &impl BorrowingTraversal,
    label: u32,
    start: u64,
    limit: u64,
    budget: &mut SegmentBudget,
) -> Result<(Vec<u64>, bool), StorageError> {
    // Counted first, within what the governor can hold (at least one node), then reserved and
    // allocated at exactly that capacity.
    let limit = limit.min((budget.staging_room() / size_of::<u64>()).max(1) as u64);
    let walk = |limit: u64, visit: &mut dyn FnMut(u64)| -> Result<bool, StorageError> {
        let lo = k_label(label, start);
        let hi = k_label(label, u64::MAX);
        let mut cursor = local.traverse(
            CfId::LabelIndex,
            TraversalBounds {
                start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
                end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
            },
        )?;
        segment_budget::note_list_scan()?;
        let mut taken = 0u64;
        while let Some(entry) = cursor.next_entry()? {
            // Decoded before the limit branch, so the lookahead node that only decides `more` is
            // validated too.
            let node = decode_label_frontier_node(entry)?;
            if taken == limit {
                return Ok(true);
            }
            visit(node);
            taken += 1;
        }
        Ok(false)
    };
    let mut count = 0usize;
    let more = walk(limit, &mut |_| count += 1)?;
    budget.stage("nodes", count * size_of::<u64>())?;
    let mut out = Vec::with_capacity(count);
    walk(count as u64, &mut |node| out.push(node))?;
    Ok((out, more))
}

/// Decode one `LabelIndex` traversal entry's node id from its fixed 12-byte `[label:4][node:8]` key
/// (mirrors [`split_label`], adapted to the lending `TraversalEntry` shape).
fn decode_label_frontier_node(entry: TraversalEntry<'_>) -> Result<u64, StorageError> {
    let key: &[u8; 12] = entry
        .key()
        .try_into()
        .map_err(|_| StorageError::Corrupt(LABEL_INDEX_KEY_LEN.to_owned()))?;
    Ok(split_label(key))
}

/// Up to `limit` full `prop_index` keys under one `(IndexId, Generation)` prefix, plus whether at
/// least one more matching key exists beyond them. The scan starts just after `after`, a key
/// earlier segments removed everything up to, or else at the prefix. Neutral replacement for the
/// former raw `scan_generation_prefix`: reads through the existing `CfId::PropIndex` borrowing traversal arm, generic over `impl
/// BorrowingTraversal` (mirroring `scan_label_from_neutral`'s own generalization). The scan ends
/// before the prefix's successor, so the engine does not walk removed entries of what follows; only
/// the all-`0xFF` prefix has no successor and is left unbounded. The `starts_with` check stays as a
/// guard.
fn scan_generation_prefix_neutral(
    local: &impl BorrowingTraversal,
    index_id: u32,
    generation: u32,
    limit: u64,
    byte_room: u64,
    budget: &mut SegmentBudget,
    after: Option<&[u8]>,
) -> Result<DropList, StorageError> {
    let prefix = k_gen(index_id, generation);
    let start = match after {
        Some(key) => TraversalBound::Excluded(LogicalValue::Bytes(key)),
        None => TraversalBound::Included(LogicalValue::Bytes(&prefix)),
    };
    let past_prefix = order_key::successor(&prefix);
    let end = past_prefix
        .as_deref()
        .map_or(TraversalBound::Unbounded, |key| {
            TraversalBound::Excluded(LogicalValue::Bytes(key))
        });
    let walk = |take: &mut dyn FnMut(&[u8]) -> bool| -> Result<bool, StorageError> {
        let mut cursor = local.traverse(CfId::PropIndex, TraversalBounds { start, end })?;
        segment_budget::note_list_scan()?;
        while let Some(entry) = cursor.next_entry()? {
            let key = entry.key();
            if !key.starts_with(&prefix) {
                break;
            }
            // Before the limit branch, so the lookahead key that only decides `more` is checked too.
            checked_prop_index_parts(key)?;
            if !take(key) {
                return Ok(true);
            }
        }
        Ok(false)
    };
    // Counted first: the keys that fit the limit, the byte room and the governor (the first key is
    // always taken, so a segment always makes progress and is charged exactly). The list and every
    // key are then reserved at once, before anything is allocated.
    let (mut count, mut spent, mut staged) = (0u64, 0u64, 0usize);
    let room = budget.staging_room();
    let more = walk(&mut |key| {
        // The least a removal can cost; the caller prices the keys exactly and cuts back.
        let cost = 2 * key.len() as u64 + PROP_INDEX_ENTRY_MIN_FIXED_BYTES;
        let held = size_of::<Vec<u8>>() + key.len();
        let fits = count == 0
            || (spent.saturating_add(cost) <= byte_room && staged.saturating_add(held) <= room);
        if count < limit && fits {
            (count, spent, staged) = (count + 1, spent + cost, staged + held);
            true
        } else {
            false
        }
    })?;
    budget.stage("keys", staged)?;
    let mut out: Vec<Vec<u8>> = Vec::with_capacity(count as usize);
    let mut value_goes_on = false;
    walk(&mut |key| {
        let more = (out.len() as u64) < count;
        if more {
            out.push(key.to_vec());
        } else {
            value_goes_on = out.last().is_some_and(|last| same_value(last, key));
        }
        more
    })?;
    Ok(DropList {
        keys: out,
        more,
        value_goes_on,
        staged,
    })
}

/// A cleanup segment's list: the keys it removes, whether the generation has entries past them, and
/// the `JobStaging` bytes reserved for the list.
struct DropList {
    keys: Vec<Vec<u8>>,
    more: bool,
    /// The first key after the list has the value of the last one in it.
    value_goes_on: bool,
    staged: usize,
}

/// The keys a cleanup segment removes, from just after `after` or from the generation's prefix:
/// those a scan can stage, cut back to what the caps can pay for.
fn list_drop_segment(
    tables: &impl BorrowingTraversal,
    row: &CatalogRow,
    job: &JobRecord,
    batch_size: u64,
    budget: &mut SegmentBudget,
    after: Option<&[u8]>,
) -> Result<DropList, StorageError> {
    // The scan looks as far as the least a removal can cost allows; the keys are then priced
    // exactly and cut back to what fits. Every remaining key goes in one segment with the closing
    // writes when that fits, otherwise as many as fit beside the progress rows.
    let (recording, finishing) = drop_segment_routes(row, job)?;
    let mut least = recording;
    least.bytes = least.bytes.min(finishing.bytes);
    let (scan_entries, scan_room) = budget.plan_for(batch_size, least, 3);
    let mut list = scan_generation_prefix_neutral(
        tables,
        job.index_id.get(),
        job.generation.get(),
        scan_entries,
        scan_room,
        budget,
        after,
    )?;
    let base = row.watermark.unwrap_or(0);
    let all_then_finish = !list.more && !list.keys.is_empty() && {
        let mut whole = for_each_prefix_cost(&list.keys, list.keys.len(), |_, _, _| true)?;
        whole.merge(drop_terminal_cost(job, base + list.keys.len() as u64)?);
        budget.finalization_fits(whole)
    };
    if !all_then_finish {
        let keep = affordable_prefix(&list.keys, batch_size, recording, budget)?;
        if keep < list.keys.len() {
            list.value_goes_on = same_value(&list.keys[keep - 1], &list.keys[keep]);
            list.keys.truncate(keep);
            list.more = true;
        }
    }
    Ok(list)
}

/// Whether the generation has a live entry from its prefix up to and including `position`.
fn any_entry_through(
    tables: &impl BorrowingTraversal,
    index_id: u32,
    generation: u32,
    position: &[u8],
) -> Result<bool, StorageError> {
    let prefix = k_gen(index_id, generation);
    let mut cursor = tables.traverse(
        CfId::PropIndex,
        TraversalBounds {
            start: TraversalBound::Included(LogicalValue::Bytes(&prefix)),
            end: TraversalBound::Included(LogicalValue::Bytes(position)),
        },
    )?;
    Ok(cursor.next_entry()?.is_some())
}

/// Outcome of one bounded backfill/cleanup segment ([`Database::run_index_job_segment`], P3 scope
/// item 6, ADR-060).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentOutcome {
    /// This segment's commit made progress but the job isn't done — call again.
    Progressed,
    /// This segment's commit moved the generation/job to a terminal state (`Online`/`Failed` for a
    /// create job, `Removed` for a drop job).
    Completed,
    /// The job (or the generation it names) was already outside the state this segment type acts
    /// on before this segment started — e.g. a queued create step for a job a concurrent `DROP
    /// INDEX` already cancelled. Nothing was written; the caller should stop calling for this job
    /// (`phase3_gate::stale_job_step_noop`).
    NoOp,
}

/// One bounded segment of `job_id`'s work, dispatched by [`JobRecord::kind`]. Always re-reads the
/// job (`.index_job`) and its generation's `index_catalog` row
/// (`create_segment_active_row`/`drop_segment_active_row`, through `view`) fresh and revalidates
/// their state before touching anything — the only way a queued continuation can safely run behind
/// other writes it didn't see coming (a `DROP INDEX`, a retry, or another segment) without
/// resurrecting stale state. Both arms deliberately run their own catalog reread through `view`
/// *before* the mutation batch is opened (Phase R Slice 5 sub-slice 5d Stories 4/6/7): `view`'s
/// point read holds a temporary `index_catalog` table handle that is dropped the instant it
/// returns, while `session.mutation_batch()` opens `index_catalog` as one of its own persistent
/// fields, and the selected backend refuses two simultaneous opens of the same table within one
/// transaction — so the batch must not exist yet when either read runs. This ordering also avoids
/// opening roughly a dozen tables for a job either cheap check is about to reject as a no-op
/// anyway. Neutral over
/// the selected write session.
fn run_index_job_segment_txn(
    session: &SelectedWriteSession<'_>,
    job_id: u32,
    batch_size: u64,
    budget: &mut SegmentBudget,
    resume: &mut Resume<'_>,
) -> Result<SegmentOutcome, StorageError> {
    let view = IndexJobRead::new(session.local_read());
    let Some(job) = view.index_job(job_id)? else {
        return Err(StorageError::IndexJobNotFound {
            job_id: IndexJobId(job_id),
        });
    };
    match job.kind {
        JobKind::Create => {
            let Some(row) = create_segment_active_row(&view, job_id, &job)? else {
                return Ok(SegmentOutcome::NoOp);
            };
            // Deliberately opened only now, after `create_segment_active_row`'s own
            // `index_catalog` read has already completed and released its handle -- see this
            // function's own doc comment.
            let mut tables = session.mutation_batch()?;
            run_create_segment(&mut tables, &row, job_id, &job, batch_size, budget)
        }
        JobKind::Drop => {
            let Some(row) = drop_segment_active_row(&view, job_id, &job)? else {
                return Ok(SegmentOutcome::NoOp);
            };
            // Same ordering discipline as the `Create` arm above -- deliberately opened only now,
            // after `drop_segment_active_row`'s own `index_catalog` read has already completed and
            // released its handle.
            let mut tables = session.mutation_batch()?;
            run_drop_segment(&mut tables, &row, job_id, &job, batch_size, budget, resume)
        }
    }
}

/// `run_create_segment`'s own state-guard sequence, run *before* any mutation batch is opened
/// (Phase R Slice 5 sub-slice 5d Story 4): `Ok(None)` for every no-op case (a terminal/stale job,
/// or a catalog/job mapping a concurrent `DROP INDEX` already moved past), `Ok(Some(row))` for a
/// genuinely active segment carrying the freshly re-read catalog row `run_create_segment` needs.
/// Factored out of `run_create_segment` itself (rather than folded into it) precisely so it can
/// run through the type-limited `view` while no mutation batch yet holds `index_catalog` open --
/// see `run_index_job_segment_txn`'s own doc comment for why that ordering is required, not just
/// stylistic.
fn create_segment_active_row(
    view: &IndexJobRead<'_>,
    job_id: u32,
    job: &JobRecord,
) -> Result<Option<CatalogRow>, StorageError> {
    if job.status != JobStatus::Building {
        return Ok(None);
    }
    let index_id = job.index_id.get();
    let generation = job.generation.get();
    let Some(row) = view.index_catalog(index_id, generation)? else {
        return Err(corrupt_catalog_missing(job.index_id, job.generation));
    };
    if row.state != IndexState::Building || row.job_id != Some(IndexJobId(job_id)) {
        return Ok(None);
    }
    Ok(Some(row))
}

/// `run_drop_segment`'s own state-guard sequence (Phase R Slice 5 sub-slice 5d Story 6), mirroring
/// `create_segment_active_row` exactly in shape and placement, with the two differences the raw
/// `run_drop_segment` already had: the status check is against [`JobStatus::Dropping`], and a
/// *missing* catalog row is `Ok(None)` (a legitimate no-op -- a retry racing an already-completed
/// cleanup -- never [`corrupt_catalog_missing`], which is specific to a dangling
/// `index_by_definition` mapping that cannot arise for a drop job the way it can for a stale create
/// job).
fn drop_segment_active_row(
    view: &IndexJobRead<'_>,
    job_id: u32,
    job: &JobRecord,
) -> Result<Option<CatalogRow>, StorageError> {
    if job.status != JobStatus::Dropping {
        return Ok(None);
    }
    let index_id = job.index_id.get();
    let generation = job.generation.get();
    let Some(row) = view.index_catalog(index_id, generation)? else {
        return Ok(None);
    };
    if row.state != IndexState::Dropping || row.job_id != Some(IndexJobId(job_id)) {
        return Ok(None);
    }
    Ok(Some(row))
}

/// One backfill segment: scans up to `batch_size` more `label_index`-ordered nodes past the
/// generation's watermark, inserting each one's current `prop` value (ADR-060's "encodable writes
/// maintain the building generation whether the node lies before or after the watermark" is why
/// this only needs to insert, never remove — any concurrent foreground mutation already kept a
/// node's entry exact via `batch_maintain_prop_index_entry` regardless of where the scan has
/// reached, so re-inserting a value a foreground write already added is just an idempotent no-op,
/// and this scan always reads each node's live current value, never a stale cached one). Finding no
/// unencodable data and no nodes left flips the generation `Online` in the same commit (the
/// "writer-serialized watermark fence": this commit is necessarily ordered after every commit it
/// needed to observe, since there is one writer at a time). Finding unencodable existing data
/// commits `Failed` instead, matching a foreground mutation's own `Building`-state handling.
///
/// Neutral over the selected mutation batch and the type-limited job/catalog read capability
/// (Phase R Slice 5 sub-slice 5d Stories 2-4): the bounded label scan, current-value node reads,
/// and property-index inserts all go through `tables` (already established: `CfId::LabelIndex`
/// borrowing traversal, the neutral `PointRead` seam, and `batch_apply_prop_index_insert`); the
/// fresh catalog revalidation already happened in the caller, through `view`'s narrow
/// `index_catalog` surface (this keeps the segment
/// executor's own re-validation read from being able to reach any other counter/index state,
/// exactly the guarantee sub-slice 4b built `IndexJobRead` to hold), via
/// `create_segment_active_row` — see that function's and `run_index_job_segment_txn`'s own doc
/// comments for why the reread must happen before this function (and its mutation batch) even
/// exists; and the progress/failure/Online catalog and job writes go through
/// `batch_apply_set_index_catalog`/`batch_apply_set_index_job` — the same neutral, MutationBatch-
/// backed row setters ordinary mutation-time index maintenance (sub-slice 5b) already established,
/// reused here rather than duplicated, since both write the identical `index_catalog`/`index_jobs`
/// row shapes through the identical seam capability. No raw transaction parameter remains.
fn run_create_segment(
    tables: &mut impl MutationBatch,
    row: &CatalogRow,
    job_id: u32,
    job: &JobRecord,
    batch_size: u64,
    budget: &mut SegmentBudget,
) -> Result<SegmentOutcome, StorageError> {
    let index_id = job.index_id.get();
    let generation = job.generation.get();

    let start = row.watermark.map_or(0, |wm| wm.saturating_add(1));
    let (entries, byte_room) = budget.plan(batch_size, create_segment_reserve(row, job)?);
    let (mut nodes, mut more) =
        scan_label_from_neutral(tables, job.label.get(), start, entries, budget)?;
    budget.lists_staged();

    let mut watermark = row.watermark;
    let mut spent = 0u64;
    let mut inserted = false;
    let mut position = 0;
    let mut scanned = nodes.len() as u64;
    #[cfg(any(test, feature = "fault-injection"))]
    note_staged_nodes(nodes.len());
    loop {
        if position == nodes.len() {
            // The derived list is used up. When no progress commit fits there, look further, up to
            // the requested size, for a node whose ending does (a failure). Each used-up chunk is
            // released before the next is collected, so no more than the derived size is held.
            let Some(at) = watermark.filter(|_| more && scanned < batch_size) else {
                break;
            };
            if budget.finalization_fits(create_rows_cost(row, job, at, None)?) {
                break;
            }
            // The reservation is released only once the allocation it covered has been freed.
            let held = nodes.len() * size_of::<u64>();
            drop(std::mem::take(&mut nodes));
            budget.unstage(held);
            let (next, further) = scan_label_from_neutral(
                tables,
                job.label.get(),
                at.saturating_add(1),
                (batch_size - scanned).min(entries),
                budget,
            )?;
            more = further;
            if next.is_empty() {
                break;
            }
            scanned += next.len() as u64;
            #[cfg(any(test, feature = "fault-injection"))]
            note_staged_nodes(nodes.len() + next.len());
            nodes = next;
            position = 0;
        }
        let node = nodes[position];
        position += 1;
        let key = node_index_key(tables, node, job.prop)?;
        // A node is passed only if the progress rows at it still fit, else the segment ends at the
        // last node it could afford. The first node is charged exactly, not pre-judged.
        let advanced = watermark != row.watermark;
        // Stopping here commits the progress so far. When even that does not fit, the segment goes
        // on, charged exactly: a failure replaces a long job error with a short message, so a
        // failing node further on may still fit.
        let stop_fits = |budget: &SegmentBudget, at: Option<u64>| -> Result<bool, StorageError> {
            Ok(match at {
                Some(at) if advanced => {
                    budget.finalization_fits(create_rows_cost(row, job, at, None)?)
                }
                _ => false,
            })
        };
        let Some(key) = key.transpose() else {
            if advanced
                && !budget.finalization_fits(create_rows_cost(row, job, node, None)?)
                && stop_fits(budget, watermark)?
            {
                more = true;
                break;
            }
            watermark = Some(node);
            continue;
        };
        match key {
            Ok(enc) => {
                // The entry key is `8 + enc + 8` bytes and its value's count as many, both known
                // before anything is written.
                let cost = 2 * (enc.len() as u64 + 16) + PROP_INDEX_ENTRY_FIXED_BYTES;
                // The first entry is always taken, so a segment always makes progress and is
                // charged exactly. A later one that would not fit waits for the next segment, with
                // the watermark left at the last node handled.
                if inserted
                    && spent.saturating_add(cost) > byte_room
                    && stop_fits(budget, watermark)?
                {
                    more = true;
                    break;
                }
                let mut with_entry = create_rows_cost(row, job, node, None)?;
                with_entry.add(PROP_INDEX_ENTRY_MAX_MUTATIONS, cost);
                if advanced
                    && !budget.finalization_fits(with_entry)
                    && stop_fits(budget, watermark)?
                {
                    more = true;
                    break;
                }
                spent = spent.saturating_add(cost);
                inserted = true;
                watermark = Some(node);
                budget.charge(batch_apply_prop_index_insert(
                    tables, index_id, generation, &enc, node,
                )?)?;
                // An entry taken past the room ends its segment, so a later node (a failure's
                // rows, or a wider watermark across skipped nodes) is charged on its own.
                if spent > byte_room
                    && (!more && position == nodes.len()
                        || budget.finalization_fits(create_rows_cost(row, job, node, None)?))
                {
                    more = more || position < nodes.len();
                    break;
                }
            }
            Err(failure) => {
                let error = Some(failure);
                if advanced
                    && !budget.finalization_fits(create_rows_cost(
                        row,
                        job,
                        node,
                        error.as_deref(),
                    )?)
                    && stop_fits(budget, watermark)?
                {
                    more = true;
                    break;
                }
                watermark = Some(node);
                budget.charge(batch_apply_set_index_catalog(
                    tables,
                    index_id,
                    generation,
                    &CatalogRow {
                        state: IndexState::Failed,
                        error: error.clone(),
                        watermark,
                        job_id: row.job_id,
                    },
                )?)?;
                let mut job = job.clone();
                job.status = JobStatus::Failed;
                job.error = error;
                job.progress = watermark;
                budget.charge(batch_apply_set_index_job(tables, job_id, &job)?)?;
                return Ok(SegmentOutcome::Completed);
            }
        }
    }

    if more {
        budget.charge(batch_apply_set_index_catalog(
            tables,
            index_id,
            generation,
            &CatalogRow {
                state: IndexState::Building,
                error: None,
                watermark,
                job_id: row.job_id,
            },
        )?)?;
        let mut job = job.clone();
        job.progress = watermark;
        budget.charge(batch_apply_set_index_job(tables, job_id, &job)?)?;
        Ok(SegmentOutcome::Progressed)
    } else {
        budget.charge(batch_apply_set_index_catalog(
            tables,
            index_id,
            generation,
            &CatalogRow {
                state: IndexState::Online,
                error: None,
                watermark,
                job_id: row.job_id,
            },
        )?)?;
        let mut job = job.clone();
        job.status = JobStatus::Online;
        job.progress = watermark;
        budget.charge(batch_apply_set_index_job(tables, job_id, &job)?)?;
        Ok(SegmentOutcome::Completed)
    }
}

/// Splits a scanned `prop_index` key into its order-key bytes and node, refusing a key too short
/// to hold the generation prefix, an order key and a node. Corrupt, not a codec error: this guards
/// a maintenance path that must not continue past an entry this code could not have written.
fn checked_prop_index_parts(key: &[u8]) -> Result<(&[u8], u64), StorageError> {
    let node = try_split_prop_index_node(key)
        .ok_or_else(|| StorageError::Corrupt(PROP_INDEX_KEY_SHORT.to_owned()))?;
    Ok((&key[8..key.len() - 8], node))
}

/// The worst-case cost of the fixed rows a backfill segment writes besides its entries: the
/// progress, `Online` or `Failed` catalog row and the job row, each with the widest watermark and,
/// for `Failed`, the longest error text the encoder can produce.
fn create_segment_reserve(row: &CatalogRow, job: &JobRecord) -> Result<WriteCost, StorageError> {
    let error = Some(format!(
        "node {}: {}",
        u64::MAX,
        order_key::OrderKeyError::TooLarge {
            encoded_len: usize::MAX,
            max: usize::MAX,
        }
    ));
    let mut bytes = 0;
    for (state, status, error) in [
        (IndexState::Building, JobStatus::Building, None),
        (IndexState::Online, JobStatus::Online, None),
        (IndexState::Failed, JobStatus::Failed, error),
    ] {
        let catalog = CatalogRow {
            state,
            error: error.clone(),
            watermark: Some(u64::MAX),
            job_id: row.job_id,
        };
        // Only the failure rows replace the job's own error; the others keep it.
        let mut job = job.clone();
        job.status = status;
        if state == IndexState::Failed {
            job.error = error;
        }
        job.progress = Some(u64::MAX);
        let rows = 8 + encode(&catalog)?.len() as u64 + 4 + encode(&job)?.len() as u64;
        bytes = bytes.max(rows);
    }
    let mut reserve = WriteCost::default();
    reserve.add(CREATE_SEGMENT_FIXED_MUTATIONS, bytes);
    Ok(reserve)
}

/// The fixed rows a cleanup segment writes besides its entries, for each way it can end: recording
/// progress (widest values) or finishing (narrowest, since it is checked exactly before it is
/// chosen). They differ: the progress rows keep the catalog row, with the error a failed generation
/// retained, while the closing writes remove it.
fn drop_segment_routes(
    row: &CatalogRow,
    job: &JobRecord,
) -> Result<(WriteCost, WriteCost), StorageError> {
    let catalog = CatalogRow {
        state: IndexState::Dropping,
        error: row.error.clone(),
        watermark: Some(u64::MAX),
        job_id: row.job_id,
    };
    let mut progress = job.clone();
    progress.progress = Some(u64::MAX);
    let job_rows =
        |job: &JobRecord| -> Result<u64, StorageError> { Ok(4 + encode(job)?.len() as u64) };
    let mut recording = WriteCost::default();
    recording.add(2, 8 + encode(&catalog)?.len() as u64 + job_rows(&progress)?);
    Ok((recording, drop_terminal_cost(job, 0)?))
}

/// Whether two checked entry keys of one generation hold the same value: they differ at most in the
/// node id at the end.
fn same_value(a: &[u8], b: &[u8]) -> bool {
    a[..a.len() - 8] == b[..b.len() - 8]
}

/// Prices removing each prefix of `keys` (in key order, the first `limit`), one pass, and hands
/// `visit` the length, the cost, and the cost with what closes the last value: a removal writes the
/// entry, the value's count and the entry-count update, and a value's last entry also the
/// distinct-count update, so equal values share one (priced as the end of its value when the next
/// key is unseen). `visit` returns `false` to stop. Returns the closed cost of the last prefix
/// visited.
fn for_each_prefix_cost(
    keys: &[Vec<u8>],
    limit: usize,
    mut visit: impl FnMut(usize, WriteCost, WriteCost) -> bool,
) -> Result<WriteCost, StorageError> {
    let mut running = WriteCost::default();
    let mut closed = running;
    let mut previous: Option<&[u8]> = None;
    for n in 1..=limit {
        let key = &keys[n - 1];
        let (order_key_bytes, _) = checked_prop_index_parts(key)?;
        if previous.is_some_and(|prior| prior != order_key_bytes) {
            running.add(1, 8);
        }
        running.add(3, 2 * key.len() as u64 + 8);
        previous = Some(order_key_bytes);
        closed = running;
        let ends = match keys.get(n) {
            Some(next) => checked_prop_index_parts(next)?.0 != order_key_bytes,
            None => true,
        };
        if ends {
            closed.add(1, 8);
        }
        if !visit(n, running, closed) {
            break;
        }
    }
    Ok(closed)
}

/// How many of `keys` (at most `batch_size`) a cleanup segment removes when it then records
/// progress: the longest prefix whose exact cost, with what closes its last value and the
/// `recording` rows, fits the caps. The first key is always kept and charged exactly. The pass
/// ends as soon as the entries alone no longer fit.
fn affordable_prefix(
    keys: &[Vec<u8>],
    batch_size: u64,
    recording: WriteCost,
    budget: &SegmentBudget,
) -> Result<usize, StorageError> {
    let mut keep = 1;
    for_each_prefix_cost(
        keys,
        keys.len().min(batch_size.max(1) as usize),
        |n, mut running, mut closed| {
            running.merge(recording);
            closed.merge(recording);
            if n > 1 && !budget.finalization_fits(running) {
                return false;
            }
            if n == 1 || budget.finalization_fits(closed) {
                keep = n;
            }
            true
        },
    )?;
    Ok(keep)
}

/// The exact cost of finishing a cleanup whose job records `removed` entries: the catalog removal,
/// the two statistic removals and the job row.
fn drop_terminal_cost(job: &JobRecord, removed: u64) -> Result<WriteCost, StorageError> {
    let mut finished = job.clone();
    finished.status = JobStatus::Removed;
    finished.progress = Some(removed);
    let mut cost = WriteCost::default();
    cost.add(
        DROP_SEGMENT_FIXED_MUTATIONS,
        8 + 16 + 4 + encode(&finished)?.len() as u64,
    );
    Ok(cost)
}

/// The exact cost of the catalog and job rows a backfill segment ends with at `node`: progress
/// when `failure` is `None`, otherwise the failure with that message.
fn create_rows_cost(
    row: &CatalogRow,
    job: &JobRecord,
    node: u64,
    failure: Option<&str>,
) -> Result<WriteCost, StorageError> {
    let error = failure.map(str::to_owned);
    let catalog = CatalogRow {
        state: if failure.is_some() {
            IndexState::Failed
        } else {
            IndexState::Building
        },
        error: error.clone(),
        watermark: Some(node),
        job_id: row.job_id,
    };
    let mut job = job.clone();
    job.progress = Some(node);
    if failure.is_some() {
        job.status = JobStatus::Failed;
        job.error = error;
    }
    let mut cost = WriteCost::default();
    cost.add(
        2,
        8 + encode(&catalog)?.len() as u64 + 4 + encode(&job)?.len() as u64,
    );
    Ok(cost)
}

/// One cleanup segment: deletes up to `batch_size` more physical `prop_index` entries under this
/// generation's prefix. Finding nothing left removes the (by-then-empty) `index_catalog`/stat rows
/// outright and marks the drop job `Removed`.
///
/// The list starts after the generation's [`ResumePositions`] entry when there is one, so that the
/// scan does not step over what earlier segments removed; [`ResumePositions`] says when it still
/// does. A resumed list that reaches the end is followed by a look for anything live at or below
/// the position, and the segment starts over from the prefix if there is any: it finishes a
/// generation only when nothing is left behind it.
///
/// Neutral over the selected mutation batch and the type-limited job/catalog read capability: the
/// bounded generation-prefix scan and property-index removals go through `tables` (`CfId::PropIndex` borrowing traversal, the neutral
/// `PointRead`/`MutationBatch` seam, and `batch_apply_prop_index_remove`); the fresh catalog
/// revalidation already happened in the caller, through `view`'s narrow `index_catalog` surface,
/// via `drop_segment_active_row` -- see that function's and `run_index_job_segment_txn`'s own doc
/// comments for why the reread must happen before this function (and its mutation batch) even
/// exists; and the progress/terminal catalog, stat, and job writes go through
/// `batch_apply_set_index_catalog`/`batch_apply_set_index_job`/`batch_remove_index_catalog`/
/// `batch_remove_index_stats` — all MutationBatch-backed, keeping every physical deletion, catalog/
/// stat removal, and terminal job status write inside the same one atomic commit. No raw
/// transaction parameter remains.
///
/// A scanned key too short to hold a generation prefix, an order key and a node is refused
/// [`StorageError::Corrupt`] before the first removal (the scan checks every key it meets,
/// including the one past the batch).
fn run_drop_segment(
    tables: &mut impl MutationBatch,
    row: &CatalogRow,
    job_id: u32,
    job: &JobRecord,
    batch_size: u64,
    budget: &mut SegmentBudget,
    resume: &mut Resume<'_>,
) -> Result<SegmentOutcome, StorageError> {
    let index_id = job.index_id.get();
    let generation = job.generation.get();
    let id = (index_id, generation);

    let from = resume.position(id);
    let mut list = list_drop_segment(tables, row, job, batch_size, budget, from.as_deref())?;
    if let Some(position) = &from {
        if !list.more && any_entry_through(tables, index_id, generation, position)? {
            resume.discard(id);
            // Freed before its bytes are released, so only one list is ever held.
            let staged = list.staged;
            drop(list);
            budget.unstage(staged);
            list = list_drop_segment(tables, row, job, batch_size, budget, None)?;
        }
    }
    budget.lists_staged();
    let DropList {
        mut keys,
        more,
        value_goes_on,
        ..
    } = list;
    let mut removed = row.watermark.unwrap_or(0);
    for (at, key) in keys.iter().enumerate() {
        let (order_key_bytes, node) = checked_prop_index_parts(key)?;
        let value_goes_on = keys
            .get(at + 1)
            .map_or(value_goes_on, |next| same_value(key, next));
        budget.charge(batch_apply_prop_index_remove(
            tables,
            index_id,
            generation,
            order_key_bytes,
            node,
            Removal::Cleanup { value_goes_on },
        )?)?;
        removed += 1;
    }

    // Finalizing after entries that were just removed may not fit although the entries and a
    // progress write do. The job then records the removals as progress and stays resumable, and the
    // next call, finding nothing left, finalizes on the terminal writes alone.
    let terminal = drop_terminal_cost(job, removed)?;
    if more || !(keys.is_empty() || budget.finalization_fits(terminal)) {
        // Moved out of the list, which drops with the rest of its keys.
        if let Some(last) = keys.pop() {
            resume.removed_through(id, last);
        }
        budget.charge(batch_apply_set_index_catalog(
            tables,
            index_id,
            generation,
            &CatalogRow {
                state: IndexState::Dropping,
                error: row.error.clone(),
                watermark: Some(removed),
                job_id: row.job_id,
            },
        )?)?;
        let mut job = job.clone();
        job.progress = Some(removed);
        budget.charge(batch_apply_set_index_job(tables, job_id, &job)?)?;
        Ok(SegmentOutcome::Progressed)
    } else {
        resume.finishes(id);
        budget.charge(batch_remove_index_catalog(tables, index_id, generation)?)?;
        budget.charge(batch_remove_index_stats(tables, index_id, generation)?)?;
        let mut job = job.clone();
        job.status = JobStatus::Removed;
        job.progress = Some(removed);
        budget.charge(batch_apply_set_index_job(tables, job_id, &job)?)?;
        Ok(SegmentOutcome::Completed)
    }
}

/// The fully neutral node-property mutation (Phase R Slice 5 sub-slice 5b Story 7): replaces the
/// transitional dual `session`/`w` parameters with one `MutationBatch`, using the already-neutral
/// `batch_validate_online_encodability`/`batch_maintain_prop_index_entry`.
fn batch_apply_node_prop(
    tables: &mut impl MutationBatch,
    node: NodeId,
    key: PropKeyId,
    value: Option<Value>,
) -> Result<WriteCost, StorageError> {
    let mut rec = read_node_rec_neutral(tables, node)?.ok_or(StorageError::MissingNode(node))?;
    let old_value = rec.props.get(&key).cloned();
    let new_value = match &value {
        Some(Value::Null) | None => None,
        Some(v) => Some(v.clone()),
    };

    // Validate before any writes (ADR-030): every label the node currently carries whose (label,
    // key) is an `Online` definition must be able to encode the incoming value.
    if let Some(new_v) = &new_value {
        let pairs: Vec<(u32, u32, &Value)> = rec
            .labels
            .iter()
            .map(|l| (l.get(), key.get(), new_v))
            .collect();
        batch_validate_online_encodability(tables, node.get(), &pairs)?;
    }

    match value {
        Some(Value::Null) | None => {
            rec.props.remove(&key);
        }
        Some(v) => {
            rec.props.insert(key, v);
        }
    }
    let mut cost = WriteCost::default();
    let encoded = encode(&rec)?;
    cost.add(1, 8 + encoded.len() as u64);
    tables.blind_put(
        CfId::Nodes,
        LogicalValue::U64(node.get()),
        LogicalValue::Bytes(&encoded),
    )?;
    for l in &rec.labels {
        cost.merge(batch_maintain_prop_index_entry(
            tables,
            l.get(),
            key.get(),
            node.get(),
            old_value.as_ref(),
            new_value.as_ref(),
        )?);
    }
    Ok(cost)
}

/// The fully neutral edge-property mutation (Phase R Slice 5 sub-slice 5b Story 8): no property
/// index for edges in this schema (`batch_maintain_prop_index_entry` is node-property-only), so
/// this is simply record read, rewrite, and blind put.
fn batch_apply_edge_prop(
    tables: &mut impl MutationBatch,
    edge: EdgeId,
    key: PropKeyId,
    value: Option<Value>,
) -> Result<WriteCost, StorageError> {
    let mut rec = batch_read_edge_rec(tables, edge)?.ok_or(StorageError::MissingEdge(edge))?;
    match value {
        Some(Value::Null) | None => {
            rec.props.remove(&key);
        }
        Some(v) => {
            rec.props.insert(key, v);
        }
    }
    let encoded = encode(&rec)?;
    let cost = WriteCost {
        mutations: 1,
        bytes: 8 + encoded.len() as u64,
        ..Default::default()
    };
    tables.blind_put(
        CfId::Edges,
        LogicalValue::U64(edge.get()),
        LogicalValue::Bytes(&encoded),
    )?;
    Ok(cost)
}

#[cfg(test)]
mod snapshot_fork_tests;
#[cfg(test)]
mod snapshot_product_tests;

#[cfg(test)]
mod phase5_tests {
    use super::*;
    use crate::prop_index::{IndexState, JobKind, JobStatus};
    use crate::IndexReadProduct;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use std::sync::atomic::AtomicUsize;

    /// Database-core Family B adoption (Phase R Slice 7f Story 6): a checked-cleanup, lease-
    /// protected owned database for tests that create exactly once and never reopen.
    fn owned_db(tag: &str) -> OwnedTemporaryDatabase<Database> {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap()
    }

    #[test]
    fn every_commit_wrapper_shares_one_truthful_selected_session_terminal() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("selected-session-commit-wrappers").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        let first = {
            let w = db.begin_write().unwrap();
            let node = w.create_node(vec![], PropMap::new()).unwrap();
            let seq = w.commit().unwrap();
            assert_eq!(db.node(node).unwrap().unwrap().id, node);
            seq
        };

        let entries = AtomicUsize::new(0);
        let second = {
            let w = db.begin_write().unwrap();
            let node = w.create_node(vec![], PropMap::new()).unwrap();
            let seq = w.commit_with_entry(|| {
                entries.fetch_add(1, Ordering::Relaxed);
            });
            assert_eq!(db.node(node).unwrap().unwrap().id, node);
            seq.unwrap()
        };
        assert_eq!(entries.load(Ordering::Relaxed), 1);
        assert_eq!(second, first + 1);

        let refused_node = {
            let w = db.begin_write().unwrap();
            let node = w.create_node(vec![], PropMap::new()).unwrap();
            let error = w
                .commit_with_fallible_entry(|| {
                    entries.fetch_add(1, Ordering::Relaxed);
                    Err(StorageError::Corrupt("commit entry refused".to_owned()))
                })
                .unwrap_err();
            assert!(matches!(
                error,
                StorageError::Corrupt(reason) if reason == "commit entry refused"
            ));
            node
        };
        assert_eq!(entries.load(Ordering::Relaxed), 2);
        assert!(db.node(refused_node).unwrap().is_none());
        assert_eq!(db.commit_seq().unwrap(), second);

        drop(owned);
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert_eq!(reopened.commit_seq().unwrap(), second);
        assert!(reopened.node(refused_node).unwrap().is_none());
        reopened_owned.close().unwrap();
    }

    #[test]
    fn focused_node_property_round_trips_through_selected_session_and_snapshot() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("selected-session-node-property").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();
        let key = PropKeyId(7);
        let mut props = PropMap::new();
        props.insert(key, Value::Int(1));
        let node = db.create_node(vec![], props).unwrap();

        let old_snapshot = db.snapshot_read().unwrap();
        let write = db.begin_write().unwrap();
        write.set_node_prop(node, key, Value::Int(2)).unwrap();
        assert!(matches!(
            write
                .local_read()
                .node(node, db.database_id())
                .unwrap()
                .unwrap()
                .props
                .get(&key),
            Some(Value::Int(2))
        ));
        assert!(matches!(
            old_snapshot
                .node(node, db.database_id())
                .unwrap()
                .unwrap()
                .props
                .get(&key),
            Some(Value::Int(1))
        ));
        write.rollback();
        assert!(matches!(
            db.node(node).unwrap().unwrap().props.get(&key),
            Some(Value::Int(1))
        ));
        drop(old_snapshot);

        let write = db.begin_write().unwrap();
        write.remove_node_prop(node, key).unwrap();
        assert!(!write
            .local_read()
            .node(node, db.database_id())
            .unwrap()
            .unwrap()
            .props
            .contains_key(&key));
        write.commit().unwrap();
        drop(owned);

        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let reopened = reopened_owned.handle();
        assert!(!reopened
            .node(node)
            .unwrap()
            .unwrap()
            .props
            .contains_key(&key));
        reopened_owned.close().unwrap();
    }

    // ---- Slice 01 review: provisional read-slot cleanup (blocker-1 admission ordering) ----------
    // A slot is reserved *before* the snapshot is opened; any failure/panic between the
    // reservation and the completed `SnapshotLease` must release that slot exactly once via
    // `ReadSlotGuard`. These exercise the guard directly (deterministic — no fault injection needed).

    #[test]
    fn read_slot_guard_releases_provisional_reservation_on_uncommitted_drop() {
        let reg = TxnRegistry::new(4);
        let id = reg.reserve_read().unwrap();
        assert_eq!(reg.open_read_count(), 1);
        {
            let _guard = ReadSlotGuard {
                registry: &reg,
                reg_id: id,
                committed: false,
            };
            // dropped here without `disarm()` — the "open/read failed before the lease" path.
        }
        assert_eq!(
            reg.open_read_count(),
            0,
            "uncommitted guard must free the slot"
        );
    }

    #[test]
    fn read_slot_guard_keeps_slot_once_disarmed() {
        let reg = TxnRegistry::new(4);
        let id = reg.reserve_read().unwrap();
        let guard = ReadSlotGuard {
            registry: &reg,
            reg_id: id,
            committed: false,
        };
        guard.disarm(); // ownership of the slot passes to the (would-be) lease
        assert_eq!(
            reg.open_read_count(),
            1,
            "disarmed guard must not free the slot"
        );
        reg.unregister(id); // the lease's Drop frees it — exactly once total
        assert_eq!(reg.open_read_count(), 0);
    }

    #[test]
    fn read_slot_guard_releases_provisional_reservation_on_panic_unwind() {
        let reg = TxnRegistry::new(4);
        let id = reg.reserve_read().unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = ReadSlotGuard {
                registry: &reg,
                reg_id: id,
                committed: false,
            };
            panic!("failure between reserve_read() and lease construction");
        }));
        assert!(result.is_err());
        assert_eq!(
            reg.open_read_count(),
            0,
            "guard must free the slot exactly once on panic-unwind"
        );
    }

    #[test]
    fn create_write_reopen_intact() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("intact").unwrap());
        let (uuid, seq_after, nid, eid);
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            uuid = db.database_id();
            nid = db.create_node(vec![LabelId(10)], PropMap::new()).unwrap();
            let dst = db.create_node(vec![], PropMap::new()).unwrap();
            eid = db
                .create_edge(nid, dst, RelTypeId(0), PropMap::new())
                .unwrap();
            seq_after = db.commit_seq().unwrap();
            assert_eq!(seq_after, 3); // node, node, edge => three write commits
        }
        // reopen: identity + data intact
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let db = owned.handle();
        assert_eq!(
            db.database_id(),
            uuid,
            "UUID preserved across reopen (same lineage)"
        );
        assert_eq!(db.commit_seq().unwrap(), seq_after, "commit_seq restored");
        let n = db.node(nid).unwrap().expect("node survived");
        assert_eq!(n.labels, vec![LabelId(10)]);
        let neighbors = db.out_neighbors(nid).unwrap();
        assert_eq!(neighbors.len(), 1);
        assert_eq!(neighbors[0].0, eid);
        assert_eq!(db.degree(nid, 0, RelTypeId(0)).unwrap(), 1); // O(1) out-degree
        owned.close().unwrap();
    }

    #[test]
    fn edge_to_missing_endpoint_rejected() {
        let owned = owned_db("missing");
        let db = owned.handle();
        let n = db.create_node(vec![], PropMap::new()).unwrap();
        let err = db
            .create_edge(n, NodeId(999), RelTypeId(0), PropMap::new())
            .unwrap_err();
        assert!(matches!(err, StorageError::MissingEndpoint(NodeId(999))));
        owned.close().unwrap();
    }

    #[test]
    fn migration_required_on_version_mismatch() {
        // sanity: a fresh db opens clean at the current version
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("ver").unwrap());
        {
            let _ =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        }
        let reopened = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path));
        assert!(reopened.is_ok());
        reopened.unwrap().close().unwrap();
    }

    #[test]
    fn distinct_databases_get_distinct_uuids() {
        let a = owned_db("uuid1");
        let b = owned_db("uuid2");
        assert_ne!(
            a.handle().database_id(),
            b.handle().database_id(),
            "OS RNG must yield distinct lineage UUIDs"
        );
        a.close().unwrap();
        b.close().unwrap();
    }

    // ---- MemoryConfig (ADR-070) -------------------------------------------------------------

    #[test]
    fn memory_config_default_matches_with_ceiling_at_default_ceiling() {
        let default = MemoryConfig::default();
        let derived = MemoryConfig::with_ceiling(MemoryConfig::DEFAULT_TOTAL_CEILING);
        assert_eq!(default.total_ceiling, derived.total_ceiling);
        assert_eq!(default.store_cache, derived.store_cache);
        assert_eq!(default.write_buffer_percent, derived.write_buffer_percent);
        assert_eq!(
            default.write_buffer_percent,
            MemoryConfig::DEFAULT_WRITE_BUFFER_PERCENT
        );
        assert_eq!(default.store_cache, MemoryConfig::DEFAULT_STORE_CACHE);
    }

    #[test]
    fn write_buffer_split_defaults() {
        let split = MemoryConfig::default().write_buffer_split().unwrap();
        assert_eq!(split.limit, 64 << 20);
        assert_eq!(split.family_buffer, 2 << 20);
    }

    #[test]
    fn write_buffer_split_rounds_down_without_overflow() {
        let memory = |store_cache, write_buffer_percent| MemoryConfig {
            total_ceiling: usize::MAX,
            store_cache,
            write_buffer_percent,
            thresholds: crate::PressureThresholds::default(),
        };
        // Three bytes over 400 MiB at one percent is 4 MiB and a fraction: it rounds down.
        assert_eq!(
            memory((400 << 20) + 3, 1)
                .write_buffer_split()
                .unwrap()
                .limit,
            4 << 20
        );
        let largest = usize::MAX / 8;
        let widened = (largest as u128 * 99 / 100) as usize;
        assert_eq!(
            memory(largest, 99).write_buffer_split().unwrap().limit,
            widened
        );
        assert!(memory(largest + 1, 99).write_buffer_split().is_err());
        // 20_000_007 x 33 / 100 = 6_600_002.31: the fraction is dropped.
        assert_eq!(
            memory(20_000_007, 33).write_buffer_split().unwrap().limit,
            6_600_002
        );
        assert_eq!(
            memory(400 << 20, 1).write_buffer_split().unwrap().limit,
            4 << 20
        );
        assert!(memory((400 << 20) - 100, 1).write_buffer_split().is_err());
    }

    #[test]
    fn the_family_buffer_is_a_thirty_second_of_the_limit_and_capped() {
        let split = |store_cache| {
            MemoryConfig {
                total_ceiling: usize::MAX,
                store_cache,
                write_buffer_percent: 50,
                thresholds: crate::PressureThresholds::default(),
            }
            .write_buffer_split()
            .unwrap()
        };
        assert_eq!(split(16 << 20).family_buffer, (8 << 20) / 32);
        // A limit of 4 GiB would give 128 MiB: capped at 64 MiB.
        assert_eq!(split(8 << 30).family_buffer, 64 << 20);
    }

    #[test]
    fn memory_config_invalid_rejected() {
        let mut target = TemporaryDatabaseTarget::reserve("memcfg-invalid").unwrap();
        let path = target.path().to_path_buf();
        // store_cache alone already exceeds the ceiling (never mind the dict-cache floor on top).
        let memory = MemoryConfig {
            total_ceiling: 1 << 20, // 1 MiB
            store_cache: 2 << 20,   // 2 MiB
            write_buffer_percent: MemoryConfig::DEFAULT_WRITE_BUFFER_PERCENT,
            thresholds: crate::PressureThresholds::default(),
        };
        // A deliberate, expected-to-fail construction: kept as a raw, unwrapped call (there is no
        // successful handle for `OwnedTemporaryDatabase` to manage), against a bare
        // `TemporaryDatabaseTarget` reservation.
        let result = Database::create_with_config(
            &path,
            WriteLimits::default(),
            memory,
            Box::new(NoopEffectsSink),
        );
        assert!(matches!(
            result,
            Err(StorageError::MemoryConfigInvalid { .. })
        ));
        // Rejected before ever touching the filesystem (durability.md/ADR-070: reject before
        // serving) - no db file must have been created.
        assert!(!path.exists());
        target.cleanup().unwrap();
    }

    #[test]
    fn memory_config_valid_reserves_store_cache_from_the_stated_ceiling() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("memcfg-valid").unwrap(),
        );
        let memory = MemoryConfig {
            total_ceiling: 32 << 20, // 32 MiB - comfortably covers a 16 MiB store_cache + 1 MiB dict floor
            store_cache: 16 << 20,
            write_buffer_percent: MemoryConfig::DEFAULT_WRITE_BUFFER_PERCENT,
            thresholds: crate::PressureThresholds::default(),
        };
        // The 256 MiB default lane no longer fits a 32 MiB ceiling, so the lane is lowered to fit.
        let limits = WriteLimits {
            max_write_bytes: 4 << 20,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_config(path, limits, memory, Box::new(NoopEffectsSink))
        })
        .unwrap();
        let db = owned.handle();
        // Sanity: the database is otherwise fully usable under a small custom ceiling.
        let n = db.create_node(vec![], PropMap::new()).unwrap();
        assert!(db.node(n).unwrap().is_some());
        owned.close().unwrap();
    }

    #[test]
    fn capacity_accessors_are_reservation_backed_and_distinct_under_custom_config() {
        // Phase 5 Slice 09a: the capacity accessors must read the ACTUAL fixed reservations, not
        // hardcoded defaults — so a non-default custom `MemoryConfig` proves `store_cache` and the
        // non-store-cache `fixed_floors` are distinct, reservation-backed values.
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("capacity-accessors").unwrap(),
        );
        let memory = MemoryConfig::with_ceiling(64 << 20); // 64 MiB ceiling -> 16 MiB store_cache
        let limits = WriteLimits {
            max_open_read_txns: 77, // non-default (default is 1024): proves the accessor reads config
            max_write_bytes: 32 << 20, // non-default lane: the 256 MiB default does not fit 64 MiB
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_config(path, limits, memory, Box::new(NoopEffectsSink))
        })
        .unwrap();
        let db = owned.handle();

        assert_eq!(
            db.block_cache_bytes(),
            16 << 20,
            "store_cache is the actual reservation (ceiling/4), not a default constant"
        );
        assert_eq!(
            db.fixed_floor_bytes(),
            DICT_CACHE_BUDGET_BYTES,
            "the non-store-cache fixed floor is the dict-cache reservation budget"
        );
        assert_ne!(
            db.block_cache_bytes(),
            db.fixed_floor_bytes(),
            "store_cache and the non-store-cache fixed floor are DISTINCT ADR-070 terms"
        );
        assert_eq!(
            db.max_open_read_txns(),
            77,
            "max_open_read_txns reads the configured cap, not the live count"
        );
        assert_eq!(
            db.write_lane_bytes(),
            32 << 20,
            "the write lane is the configured byte cap, distinct from both fixed floors"
        );
        assert_eq!(
            db.governor().cap(),
            64 << 20,
            "total_ceiling is the governor ceiling"
        );
        owned.close().unwrap();
    }

    // ---- self-loop counter (O(1) degree(Both), ADR-017/062) ---------------------------------

    #[test]
    fn self_loop_counter_maintained_on_create_and_delete() {
        let owned = owned_db("selfloop");
        let db = owned.handle();
        let n = db.create_node(vec![], PropMap::new()).unwrap();
        let m = db.create_node(vec![], PropMap::new()).unwrap();
        let e0 = db.create_edge(n, n, RelTypeId(0), PropMap::new()).unwrap();
        let _e1 = db.create_edge(n, n, RelTypeId(0), PropMap::new()).unwrap();
        let _e2 = db.create_edge(n, n, RelTypeId(5), PropMap::new()).unwrap();
        // a non-self edge on the same node must not be counted as a self-loop
        let _e3 = db.create_edge(n, m, RelTypeId(0), PropMap::new()).unwrap();

        let rv = db.snapshot_read().unwrap();
        assert_eq!(rv.self_loop_degree(n.get(), Some(0)).unwrap(), 2);
        assert_eq!(rv.self_loop_degree(n.get(), Some(5)).unwrap(), 1);
        assert_eq!(rv.self_loop_degree(n.get(), None).unwrap(), 3); // per-node prefix sum
        assert_eq!(rv.self_loop_degree(m.get(), None).unwrap(), 0);
        drop(rv);

        db.delete_edge(e0).unwrap();
        let rv = db.snapshot_read().unwrap();
        assert_eq!(rv.self_loop_degree(n.get(), Some(0)).unwrap(), 1);
        assert_eq!(rv.self_loop_degree(n.get(), None).unwrap(), 2);
        drop(rv);
        owned.close().unwrap();
    }

    #[test]
    fn null_props_stripped_at_storage_boundary() {
        let owned = owned_db("null");
        let db = owned.handle();
        let mut props = PropMap::new();
        props.insert(grax_core::PropKeyId(1), Value::Int(5));
        props.insert(grax_core::PropKeyId(2), Value::Null); // ADR-069: must not persist
        let n = db.create_node(vec![], props).unwrap();
        let snap = db.node(n).unwrap().unwrap();
        assert!(snap.props.contains_key(&grax_core::PropKeyId(1)));
        assert!(
            !snap.props.contains_key(&grax_core::PropKeyId(2)),
            "null property must be stripped at the storage boundary"
        );
        owned.close().unwrap();
    }

    #[test]
    fn read_your_own_writes_in_write_txn() {
        let owned = owned_db("ryow");
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let n0 = w.create_node(vec![], PropMap::new()).unwrap();
        let n1 = w.create_node(vec![], PropMap::new()).unwrap();
        let _e = w.create_edge(n0, n1, RelTypeId(0), PropMap::new()).unwrap();
        {
            // read-your-own-writes: the write-view sees the uncommitted edge (ADR-065)
            let view = w.local_read();
            let edges = view
                .out_cursor(n0.get(), None, None)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(edges.len(), 1);
        }
        // a concurrent snapshot does NOT see the uncommitted edge
        assert_eq!(db.out_neighbors(n0).unwrap().len(), 0);
        let seq = w.commit().unwrap();
        assert!(seq >= 1);
        // after commit the snapshot sees it
        assert_eq!(db.out_neighbors(n0).unwrap().len(), 1);
        owned.close().unwrap();
    }

    #[test]
    fn crud_delete_and_mutate() {
        let owned = owned_db("crud");
        let db = owned.handle();
        let n0 = db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
        let n1 = db.create_node(vec![], PropMap::new()).unwrap();
        let e = db
            .create_edge(n0, n1, RelTypeId(0), PropMap::new())
            .unwrap();

        // delete_node fails while edges exist
        assert!(matches!(
            db.delete_node(n0).unwrap_err(),
            StorageError::NodeHasEdges(_)
        ));
        // delete the edge -> adjacency + degree cleaned
        db.delete_edge(e).unwrap();
        assert!(db.edge(e).unwrap().is_none());
        assert_eq!(db.out_neighbors(n0).unwrap().len(), 0);
        assert_eq!(db.degree(n0, 0, RelTypeId(0)).unwrap(), 0);
        // now node delete succeeds
        db.delete_node(n0).unwrap();
        assert!(db.node(n0).unwrap().is_none());

        // labels + props on n1
        db.add_label(n1, LabelId(5)).unwrap();
        assert!(db.node(n1).unwrap().unwrap().labels.contains(&LabelId(5)));
        db.remove_label(n1, LabelId(5)).unwrap();
        assert!(!db.node(n1).unwrap().unwrap().labels.contains(&LabelId(5)));
        db.set_node_prop(n1, grax_core::PropKeyId(7), Value::Int(42))
            .unwrap();
        assert!(db
            .node(n1)
            .unwrap()
            .unwrap()
            .props
            .contains_key(&grax_core::PropKeyId(7)));
        // SET null == REMOVE (ADR-069)
        db.set_node_prop(n1, grax_core::PropKeyId(7), Value::Null)
            .unwrap();
        assert!(!db
            .node(n1)
            .unwrap()
            .unwrap()
            .props
            .contains_key(&grax_core::PropKeyId(7)));

        // edge properties: neutral batch-core set/remove, both pending (read-your-own-writes
        // inside the owning write txn) and durable (after commit, via a fresh snapshot read)
        let database_id = db.database_id();
        let n2 = db.create_node(vec![], PropMap::new()).unwrap();
        let e2 = db
            .create_edge(n1, n2, RelTypeId(0), PropMap::new())
            .unwrap();
        let w = db.begin_write().unwrap();
        w.set_edge_prop(e2, grax_core::PropKeyId(9), Value::Int(99))
            .unwrap();
        {
            // pending: visible through the write txn's own local view before commit
            let local = w.local_read();
            let pending_edge = local.edge(e2, database_id).unwrap().unwrap();
            assert!(matches!(
                pending_edge.props.get(&grax_core::PropKeyId(9)),
                Some(Value::Int(99))
            ));
        }
        // a concurrent snapshot does not see the uncommitted edge-property write
        assert!(!db
            .edge(e2)
            .unwrap()
            .unwrap()
            .props
            .contains_key(&grax_core::PropKeyId(9)));
        w.commit().unwrap();
        // durable: a fresh snapshot read now sees it
        assert!(matches!(
            db.edge(e2)
                .unwrap()
                .unwrap()
                .props
                .get(&grax_core::PropKeyId(9)),
            Some(Value::Int(99))
        ));
        // SET null == REMOVE (ADR-069) applies to edge properties too, and is itself durable
        db.remove_edge_prop(e2, grax_core::PropKeyId(9)).unwrap();
        assert!(!db
            .edge(e2)
            .unwrap()
            .unwrap()
            .props
            .contains_key(&grax_core::PropKeyId(9)));
        owned.close().unwrap();
    }

    #[test]
    fn detach_delete_removes_incident_edges() {
        let owned = owned_db("detach");
        let db = owned.handle();
        let a = db.create_node(vec![], PropMap::new()).unwrap();
        let b = db.create_node(vec![], PropMap::new()).unwrap();
        let _e1 = db.create_edge(a, b, RelTypeId(0), PropMap::new()).unwrap();
        let _e2 = db.create_edge(b, a, RelTypeId(0), PropMap::new()).unwrap();
        let _self = db.create_edge(a, a, RelTypeId(0), PropMap::new()).unwrap();
        db.detach_delete(a).unwrap();
        assert!(db.node(a).unwrap().is_none());
        assert_eq!(db.out_neighbors(b).unwrap().len(), 0);
        assert_eq!(db.degree(b, 1, RelTypeId(0)).unwrap(), 0); // incoming from a removed
        owned.close().unwrap();
    }

    #[test]
    fn dictionary_intern_round_trip() {
        use crate::Catalog;
        let owned = owned_db("dict");
        let db = owned.handle();

        // intern in one txn, commit
        let w = db.begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        w.commit().unwrap();

        // a SEPARATE later txn interning the same name gets the SAME id (durable + cache agree)
        let w2 = db.begin_write().unwrap();
        let person2 = w2.intern_label("Person").unwrap();
        assert_eq!(person, person2);
        let knows = w2.intern_reltype("KNOWS").unwrap();
        let age = w2.intern_propkey("age").unwrap();
        w2.commit().unwrap();

        // Catalog resolves both directions, via the cache fast path (populated by commit merges)
        let cat = db.catalog().unwrap();
        assert_eq!(cat.label_id("Person").unwrap(), Some(person));
        assert_eq!(cat.label_name(person).unwrap(), Some("Person".to_string()));
        assert_eq!(cat.reltype_id("KNOWS").unwrap(), Some(knows));
        assert_eq!(cat.propkey_id("age").unwrap(), Some(age));
        assert_eq!(cat.label_id("NoSuchLabel").unwrap(), None);
        // `cat` holds a live snapshot lease that keeps the underlying `DatabaseInner` (and its
        // `PathLock`) alive independent of `owned`'s own handle; it must be dropped before checked
        // cleanup can succeed.
        drop(cat);
        owned.close().unwrap();
    }

    #[test]
    fn dictionary_rollback_never_reaches_cache_or_durable() {
        use crate::Catalog;
        let owned = owned_db("dict-rb");
        let db = owned.handle();

        // intern, then ROLL BACK (never commit) — the durable write aborts with the txn, and the
        // overlay is only merged inside commit(), so the cache must never see it either (ADR-041:
        // the cache can never get ahead of durable state).
        let w = db.begin_write().unwrap();
        let _ = w.intern_label("Ghost").unwrap();
        w.rollback();

        let cat = db.catalog().unwrap();
        assert_eq!(
            cat.label_id("Ghost").unwrap(),
            None,
            "rolled-back intern must not be visible anywhere"
        );
        // See the identical note in `dictionary_intern_round_trip`: `cat`'s live snapshot lease
        // must be dropped before checked cleanup can succeed.
        drop(cat);
        owned.close().unwrap();
    }

    #[test]
    fn dictionary_fallback_after_reopen_with_empty_cache() {
        use crate::Catalog;
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("dict-reopen").unwrap(),
        );
        let person;
        {
            let owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let db = owned.handle();
            let w = db.begin_write().unwrap();
            person = w.intern_label("Person").unwrap();
            w.commit().unwrap();
        }
        // reopen: a FRESH, empty DictCache — resolution must fall back to the durable tables.
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let db = reopened_owned.handle();
        let cat = db.catalog().unwrap();
        assert_eq!(
            cat.label_id("Person").unwrap(),
            Some(person),
            "cache miss on a fresh cache must fall back to the durable dictionary table"
        );
        // See the identical note in `dictionary_intern_round_trip`: `cat`'s live snapshot lease
        // must be dropped before checked cleanup can succeed.
        drop(cat);
        reopened_owned.close().unwrap();
    }

    #[test]
    fn write_cap_mutations_poisons_and_refuses_commit() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("cap-mut").unwrap());
        // an empty-label create_node costs 2 mutations (record insert + stat_node_count bump);
        // cap=4 admits exactly two such nodes, a third must poison the txn.
        let limits = WriteLimits {
            max_write_mutations: 4,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let n1 = w.create_node(vec![], PropMap::new()).unwrap(); // 2 mutations, cumulative 2 <= 4
        let n2 = w.create_node(vec![], PropMap::new()).unwrap(); // 2 mutations, cumulative 4 <= 4
        let over = w.create_node(vec![], PropMap::new()); // cumulative 6 > 4 -> WriteTooLarge
        assert!(matches!(over, Err(StorageError::WriteTooLarge { .. })));
        // once poisoned, even an unrelated further call is rejected immediately (fail fast)
        assert!(matches!(
            w.create_node(vec![], PropMap::new()),
            Err(StorageError::WriteTooLarge { .. })
        ));
        // commit() must refuse — never preserve the earlier (within-cap) prefix
        let commit_result = w.commit();
        assert!(matches!(
            commit_result,
            Err(StorageError::WriteTooLarge { .. })
        ));
        // no partial commit: neither node persisted, despite succeeding within the (uncommitted,
        // now-aborted) txn
        assert!(db.node(n1).unwrap().is_none());
        assert!(db.node(n2).unwrap().is_none());
        owned.close().unwrap();
    }

    #[test]
    fn ingest_flush_overflow_preserves_returned_and_terminal_poison_reasons() {
        let owned = owned_db("ingest-flush-overflow-order");
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let src = w.create_node(vec![], PropMap::new()).unwrap();
        let dst = w.create_node(vec![], PropMap::new()).unwrap();
        {
            let mut tables = w.batch().unwrap();
            tables
                .blind_put(
                    CfId::StatReltypeCount,
                    LogicalValue::U32(7),
                    LogicalValue::U64(u64::MAX),
                )
                .unwrap();
        }

        assert!(matches!(
            w.ingest(|batch| {
                batch.create_edge(src, dst, RelTypeId(7), PropMap::new())?;
                Ok(())
            }),
            Err(StorageError::CounterOverflow("stat_count"))
        ));
        assert!(matches!(
            w.local_read().edge_count(),
            Err(StorageError::CounterOverflow("stat_count"))
        ));
        assert!(matches!(
            w.commit(),
            Err(StorageError::CounterOverflow("stat_count"))
        ));

        assert_eq!(db.edge_count().unwrap(), 0);
        owned.close().unwrap();
    }

    #[test]
    fn detach_delete_preflight_rejects_oversized_and_changes_nothing() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("detach-cap").unwrap());
        let limits = WriteLimits {
            max_detach_relationships: 2,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();
        let hub = db.create_node(vec![], PropMap::new()).unwrap();
        let a = db.create_node(vec![], PropMap::new()).unwrap();
        let b = db.create_node(vec![], PropMap::new()).unwrap();
        let c = db.create_node(vec![], PropMap::new()).unwrap();
        let e1 = db
            .create_edge(hub, a, RelTypeId(0), PropMap::new())
            .unwrap();
        let e2 = db
            .create_edge(hub, b, RelTypeId(0), PropMap::new())
            .unwrap();
        let e3 = db
            .create_edge(hub, c, RelTypeId(0), PropMap::new())
            .unwrap(); // 3 distinct > cap 2

        let err = db.detach_delete(hub).unwrap_err();
        assert!(matches!(err, StorageError::WriteTooLarge { .. }));
        // zero state change: preflight rejected before any mutation
        assert!(db.node(hub).unwrap().is_some());
        assert!(db.edge(e1).unwrap().is_some());
        assert!(db.edge(e2).unwrap().is_some());
        assert!(db.edge(e3).unwrap().is_some());
        owned.close().unwrap();
    }

    #[test]
    fn detach_delete_at_exact_cap_still_commits_atomically() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("detach-exact").unwrap(),
        );
        let limits = WriteLimits {
            max_detach_relationships: 2,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();
        let hub = db.create_node(vec![], PropMap::new()).unwrap();
        let a = db.create_node(vec![], PropMap::new()).unwrap();
        let b = db.create_node(vec![], PropMap::new()).unwrap();
        db.create_edge(hub, a, RelTypeId(0), PropMap::new())
            .unwrap();
        db.create_edge(hub, b, RelTypeId(0), PropMap::new())
            .unwrap(); // exactly 2 == cap

        db.detach_delete(hub).unwrap(); // at the cap (not over it) — must succeed
        assert!(db.node(hub).unwrap().is_none());
        assert_eq!(db.out_neighbors(a).unwrap().len(), 0);
        assert_eq!(db.out_neighbors(b).unwrap().len(), 0);
        owned.close().unwrap();
    }

    #[test]
    fn detach_delete_preflight_counts_self_loop_once() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("detach-selfloop").unwrap(),
        );
        let limits = WriteLimits {
            max_detach_relationships: 1,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();
        let hub = db.create_node(vec![], PropMap::new()).unwrap();
        // a self-loop appears once in out_adj and once in in_adj; the preflight must dedup it to
        // ONE distinct relationship, not two (which would wrongly exceed cap=1).
        db.create_edge(hub, hub, RelTypeId(0), PropMap::new())
            .unwrap();

        db.detach_delete(hub).unwrap(); // 1 distinct edge == cap 1 — must succeed
        assert!(db.node(hub).unwrap().is_none());
        owned.close().unwrap();
    }

    /// Phase R Slice 5, sub-slice 5b Story 5 proof: an explicit `WriteTxn::detach_delete` that is
    /// then rolled back (never committed) must leave the node and every incident edge completely
    /// unchanged — the whole preflight-plus-many-deletes operation still reaches exactly one
    /// commit or one rollback, never a partial state, despite spanning one node and several edges
    /// through the shared borrowing mutation batch.
    #[test]
    fn detach_delete_explicit_rollback_changes_nothing() {
        let owned = owned_db("detach-rollback");
        let db = owned.handle();
        let hub = db.create_node(vec![], PropMap::new()).unwrap();
        let a = db.create_node(vec![], PropMap::new()).unwrap();
        let b = db.create_node(vec![], PropMap::new()).unwrap();
        let c = db.create_node(vec![], PropMap::new()).unwrap();
        // e1/e2 are OUTGOING from hub (exercises the OutAdj-side preflight scan/deletion);
        // e3 is INCOMING to hub (exercises the InAdj-side preflight scan/deletion).
        let e1 = db
            .create_edge(hub, a, RelTypeId(0), PropMap::new())
            .unwrap();
        let e2 = db
            .create_edge(hub, b, RelTypeId(0), PropMap::new())
            .unwrap();
        let e3 = db
            .create_edge(c, hub, RelTypeId(0), PropMap::new())
            .unwrap();

        let w = db.begin_write().unwrap();
        w.detach_delete(hub).unwrap();
        w.rollback();

        // Nothing persisted: the node, all three edges, and both directions of adjacency survive
        // intact -- including the InAdj-side edge, which the OutAdj-only version of this test
        // never exercised.
        assert!(db.node(hub).unwrap().is_some());
        assert!(db.edge(e1).unwrap().is_some());
        assert!(db.edge(e2).unwrap().is_some());
        assert!(db.edge(e3).unwrap().is_some());
        assert_eq!(db.out_neighbors(hub).unwrap().len(), 2);
        assert_eq!(
            db.degree(hub, 0, RelTypeId(0)).unwrap(),
            2,
            "hub's out-degree survives"
        );
        assert_eq!(
            db.degree(hub, 1, RelTypeId(0)).unwrap(),
            1,
            "hub's in-degree survives"
        );
        assert_eq!(
            db.out_neighbors(c).unwrap().len(),
            1,
            "c's own outgoing adjacency to hub survives"
        );
        db.verify_consistency_for_test()
            .expect("rolled-back detach-delete leaves a fully consistent database");
        owned.close().unwrap();
    }

    #[test]
    fn stats_exact_counters_after_create_and_delete() {
        let owned = owned_db("stats");
        let db = owned.handle();
        let n0 = db
            .create_node(vec![LabelId(1), LabelId(2)], PropMap::new())
            .unwrap();
        let n1 = db.create_node(vec![LabelId(1)], PropMap::new()).unwrap();
        let n2 = db.create_node(vec![], PropMap::new()).unwrap();
        let e0 = db
            .create_edge(n0, n1, RelTypeId(7), PropMap::new())
            .unwrap();
        let _e1 = db
            .create_edge(n1, n2, RelTypeId(7), PropMap::new())
            .unwrap();
        let _e2 = db
            .create_edge(n0, n2, RelTypeId(9), PropMap::new())
            .unwrap();

        assert_eq!(db.node_count().unwrap(), 3);
        assert_eq!(db.edge_count().unwrap(), 3);
        assert_eq!(db.label_cardinality(LabelId(1)).unwrap(), 2); // n0, n1
        assert_eq!(db.label_cardinality(LabelId(2)).unwrap(), 1); // n0
        assert_eq!(db.label_cardinality(LabelId(99)).unwrap(), 0);
        assert_eq!(db.reltype_count(RelTypeId(7)).unwrap(), 2);
        assert_eq!(db.reltype_count(RelTypeId(9)).unwrap(), 1);
        // degree_sum(ty) == reltype_count(ty) in either direction (every edge contributes exactly
        // one out-degree and one in-degree of its type)
        assert_eq!(
            db.degree_sum(RelTypeId(7)).unwrap(),
            db.reltype_count(RelTypeId(7)).unwrap()
        );
        // avg_degree = edges / nodes
        assert!((db.avg_degree(None).unwrap() - 1.0).abs() < 1e-9); // 3 edges / 3 nodes

        // reverse on delete
        db.delete_edge(e0).unwrap();
        assert_eq!(db.edge_count().unwrap(), 2);
        assert_eq!(db.reltype_count(RelTypeId(7)).unwrap(), 1);
        db.remove_label(n0, LabelId(2)).unwrap();
        assert_eq!(db.label_cardinality(LabelId(2)).unwrap(), 0);

        owned.close().unwrap();
    }

    #[test]
    fn stats_max_degree_upper_bound_stale_high_after_delete() {
        let owned = owned_db("stats-maxdeg");
        let db = owned.handle();
        let hub = db.create_node(vec![], PropMap::new()).unwrap();
        let mut leaves = Vec::new();
        for _ in 0..5 {
            leaves.push(db.create_node(vec![], PropMap::new()).unwrap());
        }
        let mut edges = Vec::new();
        for &leaf in &leaves {
            edges.push(
                db.create_edge(hub, leaf, RelTypeId(0), PropMap::new())
                    .unwrap(),
            );
        }
        // hub now has 5 out-adjacency entries -> max_degree_upper_bound >= 5
        let after_insert = db.max_degree_upper_bound().unwrap();
        assert!(after_insert >= 5, "expected >=5, got {after_insert}");

        // deleting all of hub's edges must NOT lower the global max (stale-high by design)
        for e in edges {
            db.delete_edge(e).unwrap();
        }
        let after_delete = db.max_degree_upper_bound().unwrap();
        assert_eq!(
            after_delete, after_insert,
            "max_degree_upper_bound must stay stale-high, never lowered, after deletes"
        );
        owned.close().unwrap();
    }

    /// The bound must hold under a MIXED add/delete workload, where deletions of unrelated edges
    /// run concurrently with growth on one hot node. This is the scenario that decides whether the
    /// derived bound may be anchored to the live edge count (`M_EDGE_COUNT`) or must use the
    /// monotonic created-edge counter (`M_EDGES_CREATED`) — see `QueryReadProduct::max_degree_upper_bound`.
    ///
    /// Deletions lower a live count but cannot lower an *unrelated* node's degree, so a live-count
    /// anchor lets the true max grow while the anchor stays flat. That failure is latent rather
    /// than currently reachable — with no baseline published yet (the recompute job is a separate,
    /// unbuilt story) the formula degenerates to `2 * edges`, and `2 * live_edges` happens to be
    /// sound on its own, since each live edge contributes exactly 2 adjacency entries in total.
    /// It becomes reachable the moment a nonzero baseline exists. This test pins the property now,
    /// against the monotonic anchor, so that later work cannot silently reintroduce it.
    #[test]
    fn stats_max_degree_upper_bound_holds_under_mixed_add_and_delete() {
        let owned = owned_db("stats-maxdeg-mixed");
        let db = owned.handle();
        let hub = db.create_node(vec![], PropMap::new()).unwrap();

        // One self-loop on `hub` (its total degree is 2: one out + one in contribution) ...
        db.create_edge(hub, hub, RelTypeId(0), PropMap::new())
            .unwrap();
        // ... plus 10 unrelated live edges. M_EDGES_CREATED is now 11, M_EDGE_COUNT is now 11.
        let mut churn = Vec::new();
        for _ in 0..10 {
            let a = db.create_node(vec![], PropMap::new()).unwrap();
            let b = db.create_node(vec![], PropMap::new()).unwrap();
            churn.push(db.create_edge(a, b, RelTypeId(0), PropMap::new()).unwrap());
        }

        // Seed the baseline a recompute WOULD publish here: exact max degree 2, anchored at this
        // snapshot's M_EDGES_CREATED of 11. A seeded baseline is what makes the two candidate anchors
        // distinguishable at all -- with the default (0, 0) baseline both the monotonic and the
        // live-count formula are independently sound, so a fixture without one cannot fail either
        // way and would prove nothing. (The real publisher is the recompute job, a separate story;
        // this writes the same two scalars directly.)
        {
            let w = db.begin_write().unwrap();
            assert_eq!(
                crate::read::meta_u64(w.session(), M_EDGES_CREATED).unwrap(),
                11,
                "fixture premise: 11 edges created so far"
            );
            w.session()
                .blind_put(
                    CfId::Meta,
                    LogicalValue::Utf8(M_MAX_DEGREE_BASELINE),
                    LogicalValue::Bytes(&2u64.to_be_bytes()),
                )
                .unwrap();
            w.session()
                .blind_put(
                    CfId::Meta,
                    LogicalValue::Utf8(M_MAX_DEGREE_BASELINE_CREATED),
                    LogicalValue::Bytes(&11u64.to_be_bytes()),
                )
                .unwrap();
            w.commit().unwrap();
        }

        // Now grow the hot node and delete the unrelated edges. Self-loops make each new edge add
        // 2 to one node's total -- the tightest case the `+2 per created edge` induction covers.
        for _ in 0..10 {
            db.create_edge(hub, hub, RelTypeId(0), PropMap::new())
                .unwrap();
        }
        for e in churn {
            db.delete_edge(e).unwrap();
        }

        // hub: 11 self-loops x 2 = 22. Live edge count is back to 11 (1 self-loop + 10 more,
        // minus the 10 deleted), while M_EDGES_CREATED has advanced to 21.
        //   monotonic anchor (implemented): 2 + 2*(21-11) = 22  >= 22  sound
        //   live-count anchor (rejected):   2 + 2*(11-11) =  2  <  22  UNSOUND
        // So this fixture genuinely separates the two; an earlier version of this test seeded no
        // baseline and passed under both.
        let truth = 22u64;
        let bound = db.max_degree_upper_bound().unwrap();
        assert!(
            bound >= truth,
            "bound {bound} must cover hub's true total degree {truth}: 10 unrelated edges were \
             deleted after the baseline, so a live-edge-count anchor would report 2 here"
        );
        owned.close().unwrap();
    }

    /// A test-only effects sink that records everything it receives (for asserting the seam).
    struct RecordingSink(std::sync::Mutex<Vec<CommitEffects>>);
    impl RecordingSink {
        fn new() -> Self {
            RecordingSink(std::sync::Mutex::new(Vec::new()))
        }
    }
    impl EffectsSink for std::sync::Arc<RecordingSink> {
        fn consume(&self, effects: CommitEffects) {
            self.0.lock().unwrap().push(effects);
        }
    }

    #[test]
    fn effects_seam_delivers_post_commit_with_correct_keys() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("effects").unwrap());
        let sink = std::sync::Arc::new(RecordingSink::new());
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits_and_sink(
                path,
                WriteLimits::default(),
                Box::new(sink.clone()),
            )
        })
        .unwrap();
        let db = owned.handle();

        let n0 = db.create_node(vec![LabelId(3)], PropMap::new()).unwrap();
        let n1 = db.create_node(vec![], PropMap::new()).unwrap();
        let seq_before_edge = db.commit_seq().unwrap();
        let _e = db
            .create_edge(n0, n1, RelTypeId(0), PropMap::new())
            .unwrap();

        let recorded = sink.0.lock().unwrap();
        assert_eq!(
            recorded.len(),
            3,
            "one CommitEffects per commit (2 nodes + 1 edge)"
        );
        // commit_seq strictly increases and matches what commit_seq() reports
        assert_eq!(recorded[0].commit_seq, 1);
        assert_eq!(recorded[1].commit_seq, 2);
        assert_eq!(recorded[1].commit_seq, seq_before_edge);
        assert_eq!(recorded[2].commit_seq, 3);
        // create_node(n0, [Label(3)]) -> topology_keys=[n0], label_ids=[3]
        assert_eq!(recorded[0].topology_keys, vec![n0]);
        assert_eq!(recorded[0].label_ids, vec![LabelId(3)]);
        // create_node(n1, []) -> topology_keys=[n1], no labels
        assert_eq!(recorded[1].topology_keys, vec![n1]);
        assert!(recorded[1].label_ids.is_empty());
        // create_edge(n0,n1) -> topology_keys=[n0,n1]
        assert_eq!(recorded[2].topology_keys, vec![n0, n1]);
        drop(recorded);
        owned.close().unwrap();
    }

    #[test]
    fn effects_seam_not_delivered_on_rollback() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("effects-rollback").unwrap(),
        );
        let sink = std::sync::Arc::new(RecordingSink::new());
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits_and_sink(
                path,
                WriteLimits::default(),
                Box::new(sink.clone()),
            )
        })
        .unwrap();
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let _n = w.create_node(vec![], PropMap::new()).unwrap();
        w.rollback();
        assert!(
            sink.0.lock().unwrap().is_empty(),
            "a rolled-back txn must never deliver effects"
        );
        owned.close().unwrap();
    }

    // ---- advisory path lock (durability.md §4) ---------------------------------------------

    #[test]
    fn advisory_lock_rejects_second_open_same_process() {
        let owned = owned_db("lock-second-open");
        // A deliberate, expected-to-fail second open: kept as a raw, unwrapped call against the
        // owned value's own reserved path (obtained read-only via `borrow()`).
        let path = owned.borrow().path().to_path_buf();
        let second = Database::open(&path);
        assert!(matches!(second, Err(StorageError::DatabaseBusy { .. })));
        owned.close().unwrap();
    }

    fn assert_database_busy_at(result: Result<Database, StorageError>, canonical: &Path) {
        assert!(matches!(
            result,
            Err(StorageError::DatabaseBusy { path }) if path == canonical
        ));
    }

    #[test]
    fn the_test_row_read_takes_a_read_slot_and_obeys_read_admission() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("test-rows-read-slot").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let database = owned.handle();
        database
            .with_read_slot(|| {
                assert_eq!(database.open_read_txn_count(), 1);
                let no_wait = MaintenanceLimits {
                    drain_timeout: std::time::Duration::ZERO,
                    ..MaintenanceLimits::default()
                };
                assert!(matches!(
                    database.maintain_with(no_wait),
                    Err(crate::maintenance::MaintenanceError::Busy(busy))
                        if busy.cause == crate::maintenance::MaintenanceCause::ReadsOpen
                ));
                Ok(())
            })
            .unwrap();
        assert_eq!(database.open_read_txn_count(), 0);
        assert!(database.store_rows_for_test().is_ok());
        assert_eq!(database.open_read_txn_count(), 0);
        let hold = database.core.txn_registry.begin_maintenance().unwrap();
        hold.close_reads();
        assert!(matches!(
            database.store_rows_for_test(),
            Err(StorageError::Busy { reason }) if reason.contains("new reads are refused")
        ));
        drop(hold);
        assert!(database.store_rows_for_test().is_ok());
        owned.close().unwrap();
    }

    #[test]
    fn maintenance_terminals_keep_canonical_path_lock_and_live_owner() {
        for terminal in [
            MaintenanceTerminalForTest::Success,
            MaintenanceTerminalForTest::Error,
            MaintenanceTerminalForTest::Panic,
        ] {
            let authority = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("maintenance-terminal-{terminal:?}"))
                    .unwrap(),
            );
            let path = authority.path().unwrap();
            let mut owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
            let database_id = owned.handle().database_id();
            let commit_seq = owned.handle().commit_seq().unwrap();
            let canonical = std::fs::canonicalize(&path).unwrap();
            let waiters = owned.handle().write_gate_waiters();

            let previous_hook = if matches!(terminal, MaintenanceTerminalForTest::Panic) {
                let hook = std::panic::take_hook();
                std::panic::set_hook(Box::new(|_| {}));
                Some(hook)
            } else {
                None
            };
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                owned
                    .handle_mut()
                    .run_exclusive_maintenance_terminal_for_test(terminal, || {
                        assert_database_busy_at(Database::open(&path), &canonical);
                    })
            }));
            if let Some(hook) = previous_hook {
                std::panic::set_hook(hook);
            }

            match terminal {
                MaintenanceTerminalForTest::Success => {
                    assert!(matches!(outcome, Ok(Ok(()))));
                }
                MaintenanceTerminalForTest::Error => {
                    assert!(matches!(
                        outcome,
                        Ok(Err(StorageError::Io(message)))
                            if message == "injected maintenance terminal error"
                    ));
                }
                MaintenanceTerminalForTest::Panic => {
                    let payload = outcome.expect_err("panic terminal must unwind");
                    assert_eq!(
                        payload.downcast_ref::<&'static str>().copied(),
                        Some("injected maintenance terminal panic")
                    );
                }
            }

            assert_eq!(owned.handle().database_id(), database_id);
            assert_eq!(owned.handle().commit_seq().unwrap(), commit_seq);
            assert_database_busy_at(Database::open(&path), &canonical);
            let handle = owned.handle();
            let within = Some(Deadline::after(std::time::Duration::from_secs(2)));
            handle
                .begin_write_controlled(&CancellationToken::new(), within)
                .unwrap()
                .rollback();
            drop(handle.snapshot_read().unwrap());
            assert_eq!(handle.write_gate_waiters(), waiters);
            handle
                .maintain_with(MaintenanceLimits {
                    drain_timeout: std::time::Duration::ZERO,
                    ..MaintenanceLimits::default()
                })
                .unwrap();

            drop(owned);
            let reopened_owned =
                OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
            let reopened = reopened_owned.handle();
            assert_eq!(reopened.database_id(), database_id);
            assert_eq!(reopened.commit_seq().unwrap(), commit_seq);
            reopened_owned.close().unwrap();
        }
    }

    #[test]
    fn advisory_lock_rejects_via_symlink_alias() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("lock-symlink-target").unwrap(),
        );
        let path = authority.path().unwrap();
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        // The symlink companion is not a Grax fixture target of its own; it is ordinary filesystem
        // cleanup (the division's sole Family A `F`), placed alongside the reserved database path
        // inside the same reservation sandbox so the sandbox is empty again once it is removed.
        let link = path.with_file_name("lock-symlink-alias.graxdb");
        std::os::unix::fs::symlink(&path, &link).unwrap();

        let via_symlink = Database::open(&link);
        assert!(
            matches!(via_symlink, Err(StorageError::DatabaseBusy { .. })),
            "a symlink alias to an already-open canonical path must still be rejected"
        );

        let _ = std::fs::remove_file(&link);
        owned.close().unwrap();
    }

    #[test]
    fn advisory_lock_released_on_drop() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("lock-drop").unwrap());
        {
            let _ =
                OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        }
        let reopened = OwnedTemporaryDatabase::create(&authority, |path| Database::open(path));
        assert!(
            reopened.is_ok(),
            "advisory lock must be released on normal drop"
        );
        reopened.unwrap().close().unwrap();
    }

    #[test]
    fn advisory_lock_released_on_panic() {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("lock-panic").unwrap());
        let path = authority.path().unwrap();
        // Pre-create so the reopen inside the panicking closure is a plain `open`.
        drop(Database::create(&path).unwrap());

        let prev_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {})); // silence the expected panic's default report
        let path_for_panic = path.clone();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _db = Database::open(&path_for_panic).unwrap();
            panic!("simulated crash while holding the advisory lock");
        }));
        std::panic::set_hook(prev_hook);
        assert!(result.is_err());

        // PathLock's Drop must have run while unwinding, releasing the canonical path.
        let reopened = Database::open(&path);
        assert!(
            reopened.is_ok(),
            "advisory lock must be released even when the holder panics"
        );
        drop(reopened);
        authority.checked_cleanup().unwrap();
    }

    // ---- open-transaction registry (phase-1 item 6) -----------------------------------------

    #[test]
    fn read_txn_admission_caps_and_unregisters() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("read-admission").unwrap(),
        );
        let limits = WriteLimits {
            max_open_read_txns: 2,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();

        let r1 = db.begin_read().unwrap();
        let r2 = db.begin_read().unwrap();
        assert_eq!(db.open_read_txn_count(), 2);

        let r3 = db.begin_read();
        assert!(matches!(r3, Err(StorageError::Busy { .. })));

        drop(r1);
        assert_eq!(db.open_read_txn_count(), 1);
        let r4 = db.begin_read();
        assert!(r4.is_ok(), "unregistering on drop must free admission");

        drop(r2);
        drop(r4);
        owned.close().unwrap();
    }

    #[test]
    fn read_txn_captures_commit_seq_at_open() {
        let owned = owned_db("read-commit-seq");
        let db = owned.handle();

        let r0 = db.begin_read().unwrap();
        assert_eq!(r0.commit_seq(), 0);
        drop(r0);

        let _n = db.create_node(vec![], PropMap::new()).unwrap();
        let r1 = db.begin_read().unwrap();
        assert_eq!(r1.commit_seq(), 1);
        assert_eq!(r1.commit_seq(), db.commit_seq().unwrap());
        drop(r1);
        owned.close().unwrap();
    }

    #[test]
    fn write_txn_registered_and_unregistered() {
        let owned = owned_db("write-registered");
        let db = owned.handle();
        assert!(!db.write_txn_active());

        let w = db.begin_write().unwrap();
        assert!(db.write_txn_active());
        w.rollback();
        assert!(!db.write_txn_active());
        owned.close().unwrap();
    }

    #[test]
    fn txn_registry_unregisters_on_panic_mid_write() {
        let owned = owned_db("panic-write");
        let db = owned.handle();

        let prev_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _w = db.begin_write().unwrap();
            panic!("simulated crash mid-write");
        }));
        std::panic::set_hook(prev_hook);
        assert!(result.is_err());

        assert!(
            !db.write_txn_active(),
            "the write handle must unregister even when dropped via panic-unwind"
        );
        db.begin_write().unwrap().rollback(); // registry must admit a fresh write afterward
        owned.close().unwrap();
    }

    #[test]
    fn txn_registry_unregisters_on_panic_mid_read() {
        let owned = owned_db("panic-read");
        let db = owned.handle();

        let prev_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _r = db.begin_read().unwrap();
            panic!("simulated crash mid-read");
        }));
        std::panic::set_hook(prev_hook);
        assert!(result.is_err());

        assert_eq!(
            db.open_read_txn_count(),
            0,
            "the read handle must unregister even when dropped via panic-unwind"
        );
        owned.close().unwrap();
    }

    #[test]
    fn next_index_id_allocates_sequentially_and_detects_exhaustion() {
        let owned = owned_db("index-id-counter");
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        assert_eq!(w.next_index_id().unwrap(), IndexId(0));
        assert_eq!(w.next_index_id().unwrap(), IndexId(1));
        w.commit().unwrap();

        // Force the counter to the brink of u32 exhaustion directly, then observe the checked error
        // (the same discipline as LabelId/PropKeyId's alloc_u32, exercised here for IndexId).
        let w = db.begin_write().unwrap();
        w.session()
            .blind_put(
                CfId::Meta,
                LogicalValue::Utf8(M_NEXT_INDEX),
                LogicalValue::Bytes(&(u32::MAX as u64).to_be_bytes()),
            )
            .unwrap();
        assert_eq!(w.next_index_id().unwrap(), IndexId(u32::MAX));
        let err = w.next_index_id().unwrap_err();
        assert!(matches!(err, StorageError::CounterOverflow(M_NEXT_INDEX)));
        assert_eq!(err.code(), grax_core::ErrorCode::CapacityError);
        w.rollback();

        owned.close().unwrap();
    }

    #[test]
    fn next_generation_is_scoped_per_index_id_and_detects_exhaustion() {
        let owned = owned_db("generation-counter");
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let a = w.next_index_id().unwrap();
        let b = w.next_index_id().unwrap();
        assert_eq!(w.next_generation(a).unwrap(), Generation(0));
        assert_eq!(
            w.next_generation(a).unwrap(),
            Generation(1),
            "a retry bumps the same index's own counter"
        );
        assert_eq!(
            w.next_generation(b).unwrap(),
            Generation(0),
            "a different index starts its own generation sequence at 0"
        );
        w.commit().unwrap();

        let w = db.begin_write().unwrap();
        w.session()
            .blind_put(
                CfId::IndexNextGeneration,
                LogicalValue::U32(a.get()),
                LogicalValue::U32(u32::MAX),
            )
            .unwrap();
        let err = w.next_generation(a).unwrap_err();
        assert!(matches!(
            err,
            StorageError::CounterOverflow("next_generation")
        ));
        assert_eq!(
            w.next_generation(b).unwrap(),
            Generation(1),
            "index a's exhaustion does not affect index b's independent counter"
        );
        w.rollback();

        owned.close().unwrap();
    }

    #[test]
    fn index_definition_and_catalog_round_trip() {
        let owned = owned_db("catalog-roundtrip");
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let index_id = w.next_index_id().unwrap();
        let generation = w.next_generation(index_id).unwrap();
        w.set_index_definition(LabelId(7), PropKeyId(3), index_id, generation)
            .unwrap();
        w.set_index_catalog(
            index_id,
            generation,
            &CatalogRow {
                state: IndexState::Building,
                error: None,
                watermark: None,
                job_id: None,
            },
        )
        .unwrap();

        let view = w.local_read();
        assert_eq!(
            view.index_definition(7, 3).unwrap(),
            Some((index_id, generation))
        );
        assert_eq!(
            view.index_definition(7, 4).unwrap(),
            None,
            "no definition registered for a different propkey"
        );
        assert_eq!(
            view.index_catalog(index_id.get(), generation.get())
                .unwrap(),
            Some(CatalogRow {
                state: IndexState::Building,
                error: None,
                watermark: None,
                job_id: None,
            })
        );

        // Overwriting the same (index_id, generation) row is a plain replace, not an error.
        w.set_index_catalog(
            index_id,
            generation,
            &CatalogRow {
                state: IndexState::Failed,
                error: Some("bad value on node 9".to_string()),
                watermark: None,
                job_id: None,
            },
        )
        .unwrap();
        let row = view
            .index_catalog(index_id.get(), generation.get())
            .unwrap()
            .unwrap();
        assert_eq!(row.state, IndexState::Failed);
        assert_eq!(row.error.as_deref(), Some("bad value on node 9"));

        w.commit().unwrap();
        owned.close().unwrap();
    }

    #[test]
    fn prop_index_insert_remove_maintains_exact_stats() {
        let owned = owned_db("prop-index-stats");
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let index_id = w.next_index_id().unwrap();
        let generation = w.next_generation(index_id).unwrap();
        let n1 = w.create_node(vec![], PropMap::new()).unwrap();
        let n2 = w.create_node(vec![], PropMap::new()).unwrap();
        let n3 = w.create_node(vec![], PropMap::new()).unwrap();
        let shared_key = crate::order_key::encode(&Value::Int(42)).unwrap();
        let other_key = crate::order_key::encode(&Value::Int(7)).unwrap();

        w.prop_index_insert(index_id, generation, &shared_key, n1)
            .unwrap();
        w.prop_index_insert(index_id, generation, &shared_key, n2)
            .unwrap();
        w.prop_index_insert(index_id, generation, &other_key, n3)
            .unwrap();

        let view = w.local_read();
        assert_eq!(
            view.index_entry_count(index_id.get(), generation.get())
                .unwrap(),
            3
        );
        assert_eq!(
            view.index_distinct_count(index_id.get(), generation.get())
                .unwrap(),
            2
        );

        w.prop_index_remove(index_id, generation, &shared_key, n1)
            .unwrap();
        assert_eq!(
            view.index_entry_count(index_id.get(), generation.get())
                .unwrap(),
            2
        );
        assert_eq!(
            view.index_distinct_count(index_id.get(), generation.get())
                .unwrap(),
            2,
            "n2 still carries shared_key"
        );

        w.prop_index_remove(index_id, generation, &shared_key, n2)
            .unwrap();
        assert_eq!(
            view.index_entry_count(index_id.get(), generation.get())
                .unwrap(),
            1
        );
        assert_eq!(
            view.index_distinct_count(index_id.get(), generation.get())
                .unwrap(),
            1,
            "shared_key has no more carriers"
        );

        w.commit().unwrap();
        owned.close().unwrap();
    }

    #[test]
    fn prop_index_reinsert_is_idempotent_for_stats() {
        // A concurrent online backfill batch can re-insert a `(value, node)` a foreground write
        // already added (ADR-060); the physical entry is unchanged, so the entry/distinct stats
        // must not drift — symmetric with `prop_index_remove`'s no-op on an absent key.
        let owned = owned_db("prop-index-reinsert");
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let index_id = w.next_index_id().unwrap();
        let generation = w.next_generation(index_id).unwrap();
        let n = w.create_node(vec![], PropMap::new()).unwrap();
        let key = crate::order_key::encode(&Value::Int(42)).unwrap();

        w.prop_index_insert(index_id, generation, &key, n).unwrap();
        w.prop_index_insert(index_id, generation, &key, n).unwrap(); // redundant re-insert
        w.prop_index_insert(index_id, generation, &key, n).unwrap(); // and again

        let view = w.local_read();
        assert_eq!(
            view.index_entry_count(index_id.get(), generation.get())
                .unwrap(),
            1,
            "re-inserting the same (value, node) must not inflate entry_count"
        );
        assert_eq!(
            view.index_distinct_count(index_id.get(), generation.get())
                .unwrap(),
            1
        );

        // Removing once takes the single physical entry back to empty, stats to zero.
        w.prop_index_remove(index_id, generation, &key, n).unwrap();
        assert_eq!(
            view.index_entry_count(index_id.get(), generation.get())
                .unwrap(),
            0
        );
        assert_eq!(
            view.index_distinct_count(index_id.get(), generation.get())
                .unwrap(),
            0
        );

        w.commit().unwrap();
        owned.close().unwrap();
    }

    #[test]
    fn prop_index_cursor_reads_through_write_view_ryow() {
        let owned = owned_db("prop-index-ryow");
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let index_id = w.next_index_id().unwrap();
        let generation = w.next_generation(index_id).unwrap();
        let n = w.create_node(vec![], PropMap::new()).unwrap();
        let key = crate::order_key::encode(&Value::Int(1)).unwrap();
        w.prop_index_insert(index_id, generation, &key, n).unwrap();

        let view = w.local_read();
        let lo = k_prop_index(index_id.get(), generation.get(), &key, 0);
        let hi = k_prop_index(index_id.get(), generation.get(), &key, u64::MAX);
        let seen: Vec<u64> = view
            .prop_index_cursor(
                std::ops::Bound::Included(lo.as_slice()),
                std::ops::Bound::Included(hi.as_slice()),
                None,
            )
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            seen,
            vec![n.get()],
            "an uncommitted insert in the same WriteTxn must be visible to a cursor over its own view"
        );

        w.commit().unwrap();
        owned.close().unwrap();
    }

    #[test]
    fn next_index_job_id_allocates_sequentially_and_detects_exhaustion() {
        let owned = owned_db("index-job-id-counter");
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        assert_eq!(w.next_index_job_id().unwrap(), IndexJobId(0));
        assert_eq!(w.next_index_job_id().unwrap(), IndexJobId(1));
        w.commit().unwrap();

        let w = db.begin_write().unwrap();
        w.session()
            .blind_put(
                CfId::Meta,
                LogicalValue::Utf8(M_NEXT_INDEX_JOB),
                LogicalValue::Bytes(&(u32::MAX as u64).to_be_bytes()),
            )
            .unwrap();
        assert_eq!(w.next_index_job_id().unwrap(), IndexJobId(u32::MAX));
        let err = w.next_index_job_id().unwrap_err();
        assert!(matches!(
            err,
            StorageError::CounterOverflow(M_NEXT_INDEX_JOB)
        ));
        w.rollback();

        owned.close().unwrap();
    }

    #[test]
    fn index_job_round_trip() {
        let owned = owned_db("index-job-roundtrip");
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let index_id = w.next_index_id().unwrap();
        let generation = w.next_generation(index_id).unwrap();
        let job_id = w.next_index_job_id().unwrap();
        let record = JobRecord {
            kind: JobKind::Create,
            index_id,
            generation,
            label: LabelId(1),
            prop: PropKeyId(2),
            status: JobStatus::Building,
            error: None,
            progress: None,
        };
        w.set_index_job(job_id, &record).unwrap();

        let view = w.local_read();
        assert_eq!(view.index_job(job_id.get()).unwrap(), Some(record.clone()));
        assert_eq!(
            view.index_job(9999).unwrap(),
            None,
            "no row for an unregistered job id"
        );

        // Overwriting the same job id is a plain replace, not an error.
        let updated = JobRecord {
            status: JobStatus::Online,
            progress: Some(42),
            ..record
        };
        w.set_index_job(job_id, &updated).unwrap();
        assert_eq!(view.index_job(job_id.get()).unwrap(), Some(updated));

        w.commit().unwrap();
        owned.close().unwrap();
    }

    /// Phase R Slice 5 sub-slice 5e Story 1: the admitted-phase reclamation rescan must find no
    /// still-`Failed` generation, and must spawn no second cleanup job, once a serialized
    /// interloper (e.g. a retrying `CREATE INDEX`) already retired it to `Dropping` between the
    /// cheap read-only precheck and the reserved maintenance write's own rescan -- proving the
    /// advisory-precheck/fresh-rescan race without a public hook, by invoking
    /// `Database::run_reclaim_admitted_phase` directly against a state manufactured to simulate a
    /// stale precheck.
    #[test]
    fn reclaim_admitted_phase_finds_no_work_after_a_serialized_interloper_and_rolls_back() {
        let owned = owned_db("reclaim-stale-precheck");
        let db = owned.handle();

        // Register one Failed generation with a driving job, exactly as a failed CREATE/backfill
        // would leave it -- this is the state the (now-stale) cheap precheck would have observed.
        let w = db.begin_write().unwrap();
        let index_id = w.next_index_id().unwrap();
        let generation = w.next_generation(index_id).unwrap();
        let job_id = w.next_index_job_id().unwrap();
        w.set_index_definition(LabelId(1), PropKeyId(2), index_id, generation)
            .unwrap();
        w.set_index_job(
            job_id,
            &JobRecord {
                kind: JobKind::Create,
                index_id,
                generation,
                label: LabelId(1),
                prop: PropKeyId(2),
                status: JobStatus::Failed,
                error: None,
                progress: None,
            },
        )
        .unwrap();
        w.set_index_catalog(
            index_id,
            generation,
            &CatalogRow {
                state: IndexState::Failed,
                error: None,
                watermark: None,
                job_id: Some(job_id),
            },
        )
        .unwrap();
        w.commit().unwrap();

        // Confirm the cheap precheck genuinely would have observed work at this point -- the race
        // this test proves only exists if the precheck's own "any Failed row?" scan is true here,
        // before the interloper's commit lands.
        assert!(
            any_catalog_row_in_state(
                db.snapshot_read().unwrap().lease(),
                IndexState::Failed,
                None
            )
            .unwrap(),
            "the cheap precheck must observe the Failed row before the interloper races it away"
        );

        // The scope is captured while the generation is still `Failed`: the race this test proves
        // only exists if the capture, before the interloper's commit lands, lists it.
        let scope = db.capture_reclaim_scope(None).unwrap();
        let scope = scope.expect("the capture must list the Failed generation");

        // A serialized interloper already retires the Failed generation to Dropping with its own
        // cleanup job before the admitted phase gets to rescan.
        let interloper = db.begin_write().unwrap();
        let cleanup_job_id = interloper.next_index_job_id().unwrap();
        interloper
            .set_index_job(
                cleanup_job_id,
                &JobRecord {
                    kind: JobKind::Drop,
                    index_id,
                    generation,
                    label: LabelId(1),
                    prop: PropKeyId(2),
                    status: JobStatus::Dropping,
                    error: None,
                    progress: None,
                },
            )
            .unwrap();
        interloper
            .set_index_catalog(
                index_id,
                generation,
                &CatalogRow {
                    state: IndexState::Dropping,
                    error: None,
                    watermark: None,
                    job_id: Some(cleanup_job_id),
                },
            )
            .unwrap();
        interloper.commit().unwrap();

        let commit_seq_before = db.commit_seq().unwrap();

        // Invoke the admitted phase directly, simulating the case where the cheap precheck already
        // observed the (now-stale) Failed row before the interloper's own commit landed.
        let w = db.begin_maintenance_write_maybe_controlled(None).unwrap();
        let spawned = only_chunk(w, scope).unwrap();

        assert!(
            spawned.items.is_empty(),
            "the admitted phase must find no still-Failed generation once the interloper already \
             retired it, and must spawn no second cleanup job"
        );
        assert_eq!(
            db.commit_seq().unwrap(),
            commit_seq_before,
            "a no-op admitted phase must roll back without advancing commit_seq"
        );

        use crate::IndexReadProduct;
        let read = db.begin_write().unwrap();
        assert_eq!(
            read.local_read()
                .index_catalog(index_id.get(), generation.get())
                .unwrap(),
            Some(CatalogRow {
                state: IndexState::Dropping,
                error: None,
                watermark: None,
                job_id: Some(cleanup_job_id),
            }),
            "the interloper's own Dropping mapping must survive untouched"
        );
        read.rollback();

        owned.close().unwrap();
    }

    /// Runs the one chunk the default limits make of `scope`.
    fn only_chunk(
        w: WriteTxn<'_>,
        scope: ReclaimScope,
    ) -> Result<StagedList<IndexJobId>, StorageError> {
        match Database::run_reclaim_admitted_phase(w, scope, None) {
            Ok(ReclaimStep::Done(ids)) => Ok(ids),
            Ok(ReclaimStep::More(_)) => panic!("more than one chunk"),
            Err(stop) => Err(stop.failure.error),
        }
    }

    /// A store with `n` `Failed` generations, each naming its own job record.
    fn reclaimable(tag: &str, n: u32) -> OwnedTemporaryDatabase<Database> {
        let owned = owned_db(tag);
        let w = owned.handle().begin_write().unwrap();
        for _ in 0..n {
            fail_a_generation(&w);
        }
        w.commit().unwrap();
        owned
    }

    /// One `Failed` generation and its job record; returns the job.
    fn fail_a_generation(w: &WriteTxn<'_>) -> (IndexId, Generation, IndexJobId) {
        let index_id = w.next_index_id().unwrap();
        let generation = w.next_generation(index_id).unwrap();
        let job_id = w.next_index_job_id().unwrap();
        let record = JobRecord {
            kind: JobKind::Create,
            index_id,
            generation,
            label: LabelId(1),
            prop: PropKeyId(index_id.get()),
            status: JobStatus::Failed,
            error: None,
            progress: None,
        };
        w.set_index_job(job_id, &record).unwrap();
        let row = CatalogRow {
            state: IndexState::Failed,
            error: None,
            watermark: None,
            job_id: Some(job_id),
        };
        w.set_index_catalog(index_id, generation, &row).unwrap();
        (index_id, generation, job_id)
    }

    fn catalog_key(key: (u32, u32)) -> [u8; 8] {
        k_gen(key.0, key.1)
    }

    #[test]
    fn a_failed_session_open_releases_the_reclaim_scope() {
        let owned = reclaimable("reclaim-scope-open", 2);
        let db = owned.handle();
        let rows = db.store_rows_for_test().unwrap();
        let held = db.governor().in_use();

        db.arm_store_begin_write_failure_for_test();
        let refused = db.reclaim_failed_generations();

        assert!(matches!(refused, Err(StorageError::Io(_))), "{refused:?}");
        assert_eq!(db.governor().in_use(), held);
        assert_eq!(db.store_rows_for_test().unwrap(), rows);
        owned.close().unwrap();
    }

    #[test]
    fn an_error_on_a_later_generation_frees_the_reclaim_scope_and_retires_none() {
        let owned = reclaimable("reclaim-scope-error", 2);
        let db = owned.handle();
        let held = db.governor().in_use();
        let scope = db.capture_reclaim_scope(None).unwrap().unwrap();
        let second = scope.frontier.items[1];
        let w = db.begin_write().unwrap();
        w.batch()
            .unwrap()
            .blind_put(
                CfId::IndexCatalog,
                LogicalValue::Bytes(&catalog_key(second)),
                LogicalValue::Bytes(&[0xff]),
            )
            .unwrap();
        w.commit().unwrap();
        let (rows, seq) = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
        let w = db.begin_maintenance_write_maybe_controlled(None).unwrap();
        Database::arm_staging_at_write_end_for_test();

        let refused = only_chunk(w, scope).map(|ids| ids.items.len());

        assert!(
            matches!(refused, Err(StorageError::Codec(_))),
            "{refused:?}"
        );
        // The frontier is gone. The ids' buffer, two of them, leaves with the failure.
        assert_eq!(Database::take_staging_at_write_end_for_test(), Some(8));
        assert_eq!(db.store_rows_for_test().unwrap(), rows);
        assert_eq!(db.commit_seq().unwrap(), seq);
        assert_eq!(db.governor().in_use(), held);
        owned.close().unwrap();
    }

    #[test]
    fn an_error_in_a_later_chunk_reports_only_the_committed_reclaim_ids() {
        // Two generations of three mutations each to a chunk: nothing is mapped here. The first
        // keeps an error text no chunk has room for, so it is skipped before anything commits.
        let limits = WriteLimits {
            max_write_mutations: 6,
            max_write_bytes: 2_000,
            ..WriteLimits::default()
        };
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("reclaim-later-error").unwrap(),
        );
        let mut keys = Vec::new();
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let db = Database::create(path)?;
            for error in [Some("x".repeat(4_000)), None, None, None, None] {
                let w = db.begin_write()?;
                let (index, generation, job) = fail_a_generation(&w);
                let row = CatalogRow {
                    state: IndexState::Failed,
                    error,
                    watermark: None,
                    job_id: Some(job),
                };
                w.set_index_catalog(index, generation, &row)?;
                w.commit()?;
                keys.push((index.get(), generation.get()));
            }
            drop(db);
            Database::open_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();
        let last = keys[4];
        db.arm_reclaim_gap_hook_at_for_test(1, move |db| {
            let deadline = Some(grax_core::Deadline::after(std::time::Duration::from_secs(
                10,
            )));
            let w = db.begin_write_controlled(&CancellationToken::new(), deadline);
            let w = w.expect("the lane is held in the gap");
            w.batch()
                .unwrap()
                .blind_put(
                    CfId::IndexCatalog,
                    LogicalValue::Bytes(&catalog_key(last)),
                    LogicalValue::Bytes(&[0xff]),
                )
                .unwrap();
            w.commit().unwrap();
            let w = db.begin_write_controlled(&CancellationToken::new(), deadline);
            w.expect("the lane is held in the gap").rollback();
        });

        let stopped = db.reclaim_failed_generations();

        let Err(StorageError::PartialCompletion {
            done: MaintenanceProgress::Reclaimed(ids),
            outcome: CommitOutcome::Definite,
            cause,
        }) = stopped
        else {
            panic!("{stopped:?}");
        };
        assert!(matches!(*cause, StorageError::Codec(_)), "{cause:?}");
        let read = db.snapshot_read().unwrap();
        let row = |key: (u32, u32)| read.index_catalog(key.0, key.1).unwrap().unwrap();
        assert_eq!(
            ids.iter().map(|id| Some(*id)).collect::<Vec<_>>(),
            [row(keys[1]).job_id, row(keys[2]).job_id]
        );
        assert_eq!(
            [row(keys[0]).state, row(keys[3]).state],
            [IndexState::Failed; 2]
        );
        drop(read);
        owned.close().unwrap();
    }

    #[test]
    fn a_row_damaged_after_the_listing_is_left_while_the_rest_of_the_scope_is_retired() {
        let owned = reclaimable("reclaim-scope-damaged", 3);
        let db = owned.handle();
        let scope = db.capture_reclaim_scope(None).unwrap().unwrap();
        let listed = scope.frontier.items.clone();
        let damaged = listed[1];
        let w = db.begin_write().unwrap();
        w.batch()
            .unwrap()
            .blind_put(
                CfId::IndexCatalog,
                LogicalValue::Bytes(&catalog_key(damaged)),
                LogicalValue::Bytes(&[0xff]),
            )
            .unwrap();
        w.commit().unwrap();
        let damaged_row = || {
            let rows = db.store_rows_for_test().unwrap();
            let (_, catalog) = rows.iter().find(|(f, _)| *f == "index_catalog").unwrap();
            let key = catalog_key(damaged);
            catalog.iter().find(|(k, _)| k == &key).unwrap().1.clone()
        };
        let left = damaged_row();
        let reported = std::cell::RefCell::new(Vec::new());
        let report = |what: Skipped<'_>, error: &StorageError| match what {
            Skipped::Generation(index, generation) => {
                reported
                    .borrow_mut()
                    .push((index, generation, error.code()))
            }
            _ => panic!("{error:?}"),
        };

        let w = db.begin_write().unwrap();
        let step = Database::run_reclaim_admitted_phase(w, scope, Some(&report));

        let Ok(ReclaimStep::Done(ids)) = step else {
            panic!("the chunk did not finish the scope");
        };
        assert_eq!(
            reported.into_inner(),
            [(damaged.0, damaged.1, grax_core::ErrorCode::CodecError)]
        );
        assert_eq!(damaged_row(), left);
        let read = db.snapshot_read().unwrap();
        let retired = [listed[0], listed[2]].map(|(index, generation)| {
            let row = read.index_catalog(index, generation).unwrap().unwrap();
            assert_eq!(row.state, IndexState::Dropping);
            row.job_id
        });
        assert_eq!(
            ids.items.iter().map(|id| Some(*id)).collect::<Vec<_>>(),
            retired
        );
        drop(read);
        drop(ids);
        owned.close().unwrap();
    }

    #[test]
    fn a_removed_row_or_job_record_in_the_reclaim_scope_is_left_alone() {
        let owned = reclaimable("reclaim-scope-gone", 3);
        let db = owned.handle();
        let scope = db.capture_reclaim_scope(None).unwrap().unwrap();
        let (first, second, third) = (
            scope.frontier.items[0],
            scope.frontier.items[1],
            scope.frontier.items[2],
        );
        let second_job = db
            .snapshot_read()
            .unwrap()
            .index_catalog(second.0, second.1)
            .unwrap()
            .and_then(|row| row.job_id)
            .unwrap();
        let w = db.begin_write().unwrap();
        let mut batch = w.batch().unwrap();
        batch
            .delete_with_prior(CfId::IndexCatalog, LogicalValue::Bytes(&catalog_key(first)))
            .unwrap();
        batch
            .delete_with_prior(CfId::IndexJobs, LogicalValue::U32(second_job.get()))
            .unwrap();
        drop(batch);
        w.commit().unwrap();

        let w = db.begin_maintenance_write_maybe_controlled(None).unwrap();
        let ids = only_chunk(w, scope).unwrap();

        assert_eq!(ids.items.len(), 1);
        let read = db.snapshot_read().unwrap();
        assert_eq!(read.index_catalog(first.0, first.1).unwrap(), None);
        let state = |key: (u32, u32)| read.index_catalog(key.0, key.1).unwrap().unwrap().state;
        assert_eq!(state(second), IndexState::Failed);
        assert_eq!(state(third), IndexState::Dropping);
        drop((read, ids));
        owned.close().unwrap();
    }

    #[test]
    fn a_malformed_key_of_an_unattributable_row_refuses_the_reclaim_scope() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("reclaim-scope-key").unwrap(),
        );
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            drop(Database::create(path)?);
            let row = encode(&CatalogRow {
                state: IndexState::Failed,
                error: None,
                watermark: None,
                job_id: None,
            })?;
            let row = (CfId::IndexCatalog, vec![1, 2, 3], row);
            crate::kv::plant_rows_for_test(path, &[row]);
            Database::open(path)
        })
        .unwrap();

        let refused = owned.handle().reclaim_failed_generations();

        assert!(
            matches!(refused, Err(StorageError::Corrupt(_))),
            "{refused:?}"
        );
        owned.close().unwrap();
    }

    /// With the next maintenance admission set to be refused, so that only an error raised before
    /// it can come back.
    fn refused_capture(db: &Database) {
        let before = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
        let held = db.governor().in_use();
        db.refuse_next_maintenance_admission_for_test();

        let refused = db.reclaim_failed_generations();

        assert!(
            matches!(refused, Err(StorageError::Codec(_))),
            "{refused:?}"
        );
        let after = (db.store_rows_for_test().unwrap(), db.commit_seq().unwrap());
        assert_eq!(after, before);
        assert_eq!(db.governor().in_use(), held);
    }

    fn corrupt(db: &Database, family: CfId, key: LogicalValue<'_>) {
        let w = db.begin_write().unwrap();
        w.batch()
            .unwrap()
            .blind_put(family, key, LogicalValue::Bytes(&[0xff]))
            .unwrap();
        w.commit().unwrap();
    }

    #[test]
    fn an_undecodable_named_job_refuses_the_reclaim_scope_before_admission() {
        let owned = reclaimable("reclaim-scope-job", 2);
        let db = owned.handle();
        let scope = db.capture_reclaim_scope(None).unwrap().unwrap();
        let second = scope.frontier.items[1];
        drop(scope);
        let row = db
            .snapshot_read()
            .unwrap()
            .index_catalog(second.0, second.1);
        let job = row.unwrap().unwrap().job_id.unwrap();
        corrupt(db, CfId::IndexJobs, LogicalValue::U32(job.get()));

        refused_capture(db);
        owned.close().unwrap();
    }

    #[test]
    fn an_undecodable_row_after_a_failed_one_refuses_the_reclaim_scope_before_admission() {
        let owned = reclaimable("reclaim-scope-row", 2);
        let db = owned.handle();
        let scope = db.capture_reclaim_scope(None).unwrap().unwrap();
        let (first, second) = (scope.frontier.items[0], scope.frontier.items[1]);
        drop(scope);
        assert!(
            catalog_key(first) < catalog_key(second),
            "the check ahead of the walk stops at a sound row"
        );
        let key = catalog_key(second);
        corrupt(db, CfId::IndexCatalog, LogicalValue::Bytes(&key));

        refused_capture(db);
        owned.close().unwrap();
    }

    /// Each database numbers its transactions from the start, so two of them can share a number.
    #[test]
    fn another_databases_transaction_is_not_taken_for_the_witnessed_one() {
        let (one, two) = (owned_db("record-one"), owned_db("record-two"));
        let governor = &one.handle().core.governor;
        let held = governor.try_reserve(MemoryOwner::JobStaging, 7).unwrap();
        let witnessed = one.handle().begin_write().unwrap();
        let other = two.handle().begin_write().unwrap();
        assert_eq!(witnessed.reg_id, other.reg_id, "not vacuous");
        Database::arm_staging_at_write_end_for_test();
        segment_budget::claim_write_end(witnessed.identity());

        drop(other);
        drop(witnessed);

        assert_eq!(Database::take_staging_at_write_end_for_test(), Some(7));
        drop(held);
        one.close().unwrap();
        two.close().unwrap();
    }

    /// A catalog row that does not decode may name any terminal job, so pruning must delete
    /// nothing. At the bound it does not read the catalog at all.
    #[test]
    fn pruning_refuses_an_undecodable_catalog_row_only_above_the_cap() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("prune-undecodable-row").unwrap(),
        );
        let limits = WriteLimits {
            max_index_job_history: 2,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();
        let add_terminal_job = |w: &WriteTxn<'_>| {
            let job_id = w.next_index_job_id().unwrap();
            let record = JobRecord {
                kind: JobKind::Create,
                index_id: IndexId(1),
                generation: Generation(1),
                label: LabelId(1),
                prop: PropKeyId(2),
                status: JobStatus::Online,
                error: None,
                progress: None,
            };
            w.set_index_job(job_id, &record).unwrap();
        };

        let w = db.begin_write().unwrap();
        add_terminal_job(&w);
        add_terminal_job(&w);
        w.batch()
            .unwrap()
            .blind_put(
                CfId::IndexCatalog,
                LogicalValue::Bytes(&k_gen(1, 1)),
                LogicalValue::Bytes(&[0xff]),
            )
            .unwrap();
        w.commit().unwrap();

        let rows = db.store_rows_for_test().unwrap();
        let commit_seq = db.commit_seq().unwrap();
        assert_eq!(db.prune_index_job_history().unwrap(), 0);
        assert_eq!(db.store_rows_for_test().unwrap(), rows);
        assert_eq!(db.commit_seq().unwrap(), commit_seq);

        let w = db.begin_write().unwrap();
        add_terminal_job(&w);
        w.commit().unwrap();

        let rows = db.store_rows_for_test().unwrap();
        let commit_seq = db.commit_seq().unwrap();
        let pruned = db.prune_index_job_history();
        assert!(matches!(pruned, Err(StorageError::Codec(_))), "{pruned:?}");
        assert_eq!(db.store_rows_for_test().unwrap(), rows);
        assert_eq!(db.commit_seq().unwrap(), commit_seq);
        owned.close().unwrap();
    }

    /// Two cancelled creates and their finished cleanups under a bound of one.
    fn prunable(tag: &str) -> OwnedTemporaryDatabase<Database> {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let limits = WriteLimits {
            max_index_job_history: 1,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();
        for label in [LabelId(1), LabelId(2)] {
            db.create_index(label, PropKeyId(1)).unwrap();
            let cleanup = db.drop_index(label, PropKeyId(1)).unwrap();
            assert_eq!(
                db.run_index_job_segment(cleanup, 100).unwrap(),
                SegmentOutcome::Completed
            );
        }
        owned
    }

    /// A store with `count` finished job records, reopened to prune one record in each chunk down
    /// to `cap`; returns their ids.
    fn prunable_in_chunks(
        tag: &str,
        count: u32,
        cap: u32,
    ) -> (OwnedTemporaryDatabase<Database>, Vec<u32>) {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        let limits = WriteLimits {
            max_index_job_history: cap,
            max_write_mutations: 1,
            ..Default::default()
        };
        let mut ids = Vec::new();
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            let db = Database::create(path)?;
            let w = db.begin_write()?;
            for _ in 0..count {
                ids.push(finish_a_job(&w));
            }
            w.commit()?;
            drop(db);
            Database::open_with_limits(path, limits)
        })
        .unwrap();
        (owned, ids)
    }

    /// One finished job record that no catalog row names; returns its id.
    fn finish_a_job(w: &WriteTxn<'_>) -> u32 {
        let job = w.next_index_job_id().unwrap();
        let record = JobRecord {
            kind: JobKind::Create,
            index_id: IndexId(1),
            generation: Generation(1),
            label: LabelId(1),
            prop: PropKeyId(1),
            status: JobStatus::Online,
            error: None,
            progress: None,
        };
        w.set_index_job(job, &record).unwrap();
        job.get()
    }

    /// Writes an unreadable value in a gap between pruning's chunks.
    fn damage(db: &Database, family: CfId, key: LogicalValue<'_>) {
        let ten_seconds = grax_core::Deadline::after(std::time::Duration::from_secs(10));
        let w = db.begin_write_controlled(&CancellationToken::new(), Some(ten_seconds));
        let w = w.expect("the lane is held in the gap");
        w.batch()
            .unwrap()
            .blind_put(family, key, LogicalValue::Bytes(&[0xff]))
            .unwrap();
        w.commit().unwrap();
    }

    fn job_record_ids(db: &Database) -> Vec<u32> {
        let rows = db.store_rows_for_test().unwrap();
        let (_, records) = rows.iter().find(|(f, _)| *f == "index_jobs").unwrap();
        records
            .iter()
            .map(|(key, _)| u32::from_be_bytes(key.as_slice().try_into().unwrap()))
            .collect()
    }

    #[test]
    fn a_catalog_row_damaged_between_chunks_stops_the_scheduler_from_deleting_more() {
        let (owned, ids) = prunable_in_chunks("prune-held-gap", 3, 0);
        let db = owned.handle();
        db.arm_prune_gap_hook_at_for_test(1, |db| {
            let key = k_gen(9, 1);
            damage(db, CfId::IndexCatalog, LogicalValue::Bytes(&key));
        });
        let held = std::cell::RefCell::new(Vec::new());
        let report = |what: Skipped<'_>, error: &StorageError| match what {
            Skipped::HistoryHeld(key) => held.borrow_mut().push((key.to_vec(), error.code())),
            _ => panic!("{error:?}"),
        };

        let pruned =
            db.prune_index_job_history_controlled(&CancellationToken::new(), Some(&report));

        assert_eq!(pruned.unwrap(), 1);
        assert_eq!(job_record_ids(db), ids[1..]);
        assert_eq!(
            held.into_inner(),
            [(k_gen(9, 1).to_vec(), grax_core::ErrorCode::CodecError)]
        );
        owned.close().unwrap();
    }

    #[test]
    fn a_record_damaged_after_the_listing_is_passed_over_and_the_rest_are_deleted() {
        let (owned, ids) = prunable_in_chunks("prune-record-gap", 3, 0);
        let db = owned.handle();
        let damaged = ids[0];
        db.arm_prune_gap_hook_for_test(move |db| {
            damage(db, CfId::IndexJobs, LogicalValue::U32(damaged));
        });
        let reported = std::cell::RefCell::new(Vec::new());
        let report = |what: Skipped<'_>, error: &StorageError| match what {
            Skipped::JobRecord(key) => reported.borrow_mut().push((key.to_vec(), error.code())),
            _ => panic!("{error:?}"),
        };

        let pruned =
            db.prune_index_job_history_controlled(&CancellationToken::new(), Some(&report));

        assert_eq!(pruned.unwrap(), 2);
        assert_eq!(job_record_ids(db), [damaged]);
        let reported = reported.into_inner();
        let expected = (
            damaged.to_be_bytes().to_vec(),
            grax_core::ErrorCode::CodecError,
        );
        assert!(!reported.is_empty());
        assert!(reported.iter().all(|r| *r == expected), "{reported:?}");
        owned.close().unwrap();
    }

    #[test]
    fn a_record_left_out_after_the_listing_does_not_lower_what_is_kept() {
        let (owned, ids) = prunable_in_chunks("prune-record-gap-cap", 3, 1);
        let db = owned.handle();
        let newest = ids[2];
        db.arm_prune_gap_hook_for_test(move |db| {
            damage(db, CfId::IndexJobs, LogicalValue::U32(newest));
        });
        let report = |_: Skipped<'_>, _: &StorageError| {};

        let pruned =
            db.prune_index_job_history_controlled(&CancellationToken::new(), Some(&report));

        // Two readable records are left above a cap of one, so one of the two listed goes.
        assert_eq!(pruned.unwrap(), 1);
        assert_eq!(job_record_ids(db), ids[1..]);
        owned.close().unwrap();
    }

    /// With and without a readable row ahead of the damaged one that names a record, under a key
    /// of the right width and under a short one.
    #[test]
    fn an_unreadable_catalog_value_lists_nothing_to_prune() {
        let whole = k_gen(9, 1);
        let keys: [&[u8]; 2] = [&whole, &[0, 0, 9]];
        for (case, key) in keys.into_iter().enumerate() {
            for named in [0, 1] {
                let authority = TemporaryCleanupAuthority::new(
                    TemporaryDatabaseTarget::reserve(&format!("prune-held-capture-{case}-{named}"))
                        .unwrap(),
                );
                let owned = OwnedTemporaryDatabase::create(&authority, |path| {
                    let db = Database::create(path)?;
                    let w = db.begin_write()?;
                    for _ in 0..named {
                        fail_a_generation(&w);
                    }
                    finish_a_job(&w);
                    finish_a_job(&w);
                    w.commit()?;
                    assert!(db.capture_prune_scope(0, None)?.is_some());
                    drop(db);
                    let row = (CfId::IndexCatalog, key.to_vec(), vec![0xff]);
                    crate::kv::plant_rows_for_test(path, &[row]);
                    Database::open(path)
                })
                .unwrap();
                let db = owned.handle();
                let held = std::cell::RefCell::new(Vec::new());
                let report = |what: Skipped<'_>, error: &StorageError| match what {
                    Skipped::HistoryHeld(key) => {
                        held.borrow_mut().push((key.to_vec(), error.code()))
                    }
                    _ => panic!("{error:?}"),
                };

                let scope = db.capture_prune_scope(0, Some(&report)).unwrap();

                assert!(scope.is_none(), "{key:?} {named}");
                assert_eq!(
                    held.into_inner(),
                    [(key.to_vec(), grax_core::ErrorCode::CodecError)]
                );
                assert!(db.capture_prune_scope(0, None).is_err());
                drop(scope);
                owned.close().unwrap();
            }
        }
    }

    #[test]
    fn a_failed_session_open_releases_the_prune_scope() {
        let owned = prunable("prune_scope-open");
        let db = owned.handle();
        let rows = db.store_rows_for_test().unwrap();
        let held = db.governor().in_use();

        db.arm_store_begin_write_failure_for_test();
        let refused = db.prune_index_job_history();

        assert!(matches!(refused, Err(StorageError::Io(_))), "{refused:?}");
        assert_eq!(db.governor().in_use(), held);
        assert_eq!(db.store_rows_for_test().unwrap(), rows);
        owned.close().unwrap();
    }

    #[test]
    fn an_error_in_the_admitted_phase_frees_the_prune_scope_under_the_permit() {
        let owned = prunable("prune_scope-error");
        let db = owned.handle();
        let held = db.governor().in_use();
        let (rows, seq) = std::sync::mpsc::channel();
        db.arm_prune_gap_hook_for_test(move |db| {
            // Under a deadline: a lane held across the gap fails the test instead of hanging it.
            let ten_seconds = grax_core::Deadline::after(std::time::Duration::from_secs(10));
            let cancel = grax_core::CancellationToken::new();
            let w = db.begin_write_controlled(&cancel, Some(ten_seconds));
            let w = w.expect("the lane is held in the gap");
            w.batch()
                .unwrap()
                .blind_put(
                    CfId::IndexCatalog,
                    LogicalValue::Bytes(&k_gen(9, 1)),
                    LogicalValue::Bytes(&[0xff]),
                )
                .unwrap();
            w.commit().unwrap();
            let left = (db.store_rows_for_test(), db.commit_seq());
            rows.send((left.0.unwrap(), left.1.unwrap())).unwrap();
        });
        Database::arm_staging_at_write_end_for_test();

        let refused = db.prune_index_job_history();

        assert!(
            matches!(refused, Err(StorageError::Codec(_))),
            "{refused:?}"
        );
        // The list is freed; the public call still holds its 48-byte report slot.
        assert_eq!(Database::take_staging_at_write_end_for_test(), Some(48));
        let (rows, commit_seq) = seq.try_recv().unwrap();
        assert_eq!(db.store_rows_for_test().unwrap(), rows);
        assert_eq!(db.commit_seq().unwrap(), commit_seq);
        assert_eq!(db.governor().in_use(), held);
        owned.close().unwrap();
    }

    /// The capture refuses such a key first, so the row is planted in a closed store and the
    /// admitted phase is run on its own.
    #[test]
    fn a_malformed_job_key_is_not_counted_into_the_prune_scope_allowance() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("prune_scope-key").unwrap(),
        );
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            drop(Database::create(path)?);
            let record = encode(&JobRecord {
                kind: JobKind::Create,
                index_id: IndexId(1),
                generation: Generation(1),
                label: LabelId(1),
                prop: PropKeyId(1),
                status: JobStatus::Online,
                error: None,
                progress: None,
            })?;
            let row = (CfId::IndexJobs, vec![1, 2, 3], record);
            crate::kv::plant_rows_for_test(path, &[row]);
            Database::open(path)
        })
        .unwrap();
        let db = owned.handle();
        let w = db.begin_maintenance_write_maybe_controlled(None).unwrap();
        let scope = staged_list(&db.core.governor, "prune scope", 0).unwrap();
        Database::arm_staging_at_write_end_for_test();

        let refused = Database::run_prune_admitted_phase(w, 0, scope, None)
            .map(|(deleted, _)| deleted)
            .map_err(|failure| failure.error);

        assert!(
            matches!(refused, Err(StorageError::Corrupt(_))),
            "{refused:?}"
        );
        assert_eq!(Database::take_staging_at_write_end_for_test(), Some(0));
        owned.close().unwrap();
    }

    /// Phase R Slice 5 sub-slice 5e Story 2: the admitted-phase pruning rescan must find no excess
    /// once a serialized interloper (e.g. an earlier pruning tick) already removed enough terminal
    /// rows between the cheap read-only precheck and the reserved maintenance write's own rescan --
    /// proving the advisory-precheck/fresh-rescan race without a public hook, by invoking
    /// `Database::run_prune_admitted_phase` directly against a state manufactured to simulate a
    /// stale precheck.
    #[test]
    fn prune_admitted_phase_finds_no_excess_after_a_serialized_interloper_and_rolls_back() {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("prune-stale-precheck").unwrap(),
        );
        let limits = WriteLimits {
            max_index_job_history: 1,
            ..WriteLimits::default()
        };
        let owned = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap();
        let db = owned.handle();

        let w = db.begin_write().unwrap();
        let index_id = w.next_index_id().unwrap();
        let generation = w.next_generation(index_id).unwrap();
        let job_1 = w.next_index_job_id().unwrap();
        let job_2 = w.next_index_job_id().unwrap();
        for job_id in [job_1, job_2] {
            w.set_index_job(
                job_id,
                &JobRecord {
                    kind: JobKind::Create,
                    index_id,
                    generation,
                    label: LabelId(1),
                    prop: PropKeyId(2),
                    status: JobStatus::Online,
                    error: None,
                    progress: None,
                },
            )
            .unwrap();
        }
        w.commit().unwrap();

        // Confirm the cheap precheck genuinely would have observed excess work at this point -- the
        // race this test proves only exists if the precheck's own terminal count is above the cap
        // here, before the interloper's commit lands.
        assert!(
            terminal_index_job_count(db.snapshot_read().unwrap().lease(), None).unwrap()
                > u64::from(1u32),
            "the cheap precheck must observe terminal count above the cap before the interloper \
             races it away"
        );

        let scope = db.capture_prune_scope(1, None).unwrap().unwrap();
        assert_eq!(scope.items, [job_1.get()]);

        // A serialized interloper (e.g. an earlier pruning tick) already removed the older
        // terminal row before the admitted phase gets to rescan.
        let interloper = db.begin_write().unwrap();
        ddl_remove_index_job(interloper.session(), job_1.get()).unwrap();
        interloper.commit().unwrap();

        let commit_seq_before = db.commit_seq().unwrap();

        let w = db.begin_maintenance_write_maybe_controlled(None).unwrap();
        let (removed, _) = Database::run_prune_admitted_phase(w, 1, scope, None).unwrap();

        assert_eq!(
            removed, 0,
            "the admitted phase must find no excess once the interloper already pruned down to \
             the cap, and must delete nothing further"
        );
        assert_eq!(
            db.commit_seq().unwrap(),
            commit_seq_before,
            "a no-op admitted phase must roll back without advancing commit_seq"
        );

        let view = db.snapshot_read().unwrap();
        assert!(
            view.index_job(job_2.get()).unwrap().is_some(),
            "the surviving terminal job must remain untouched"
        );

        drop(view);
        owned.close().unwrap();
    }

    // ---- Slice 03: controlled write-gate boundary (unit tests needing crate-private access) --------

    /// A failure opening the store write transaction *after* the permit is acquired releases the
    /// permit and all accounting: the lane is immediately reusable and no waiter charge leaks. Uses
    /// the `#[cfg(test)]` fault hook (the failure point is on a crate-private path).
    #[test]
    fn store_begin_write_failure_after_permit_releases_permit_and_accounting() {
        let owned = owned_db("store-begin-fail");
        let db = owned.handle();

        db.arm_store_begin_write_failure_for_test();
        let err = db.begin_write().map(|_| ()).unwrap_err();
        assert!(
            matches!(err, StorageError::Io(_)),
            "the injected open failure surfaces, got {err:?}"
        );
        // The permit was released (else the next acquire would block/deadlock) and no waiter charge
        // leaked.
        assert_eq!(db.write_waiter_count(), 0);
        assert_eq!(db.write_waiter_reserved_bytes(), 0);
        // The lane is immediately reusable.
        let w = db.begin_write().unwrap();
        w.commit().unwrap();

        owned.close().unwrap();
    }

    /// The combined path (Slice 03 review): a writer that had to QUEUE (governor `WriteWaiter`
    /// reservation charged) is later GRANTED the permit (ticket removed, charge released as part of
    /// that grant), and only then does opening the underlying store write transaction fail. All
    /// three resources — the queued ticket, the waiter governor charge, and the granted
    /// `WritePermit` — must still end up fully released; the immediate-acquisition test above never
    /// exercises the queued leg (reservation charge + ticket) at all, since nothing is queued there.
    #[test]
    fn store_begin_write_failure_after_queued_grant_releases_all_resources() {
        let owned = owned_db("store-begin-fail-queued");
        let db = owned.handle();

        // Hold the lane so a second writer must queue (charging its WriteWaiter reservation).
        let held = db.begin_write().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let queued = {
            let db = db.clone();
            std::thread::spawn(move || {
                let _ = tx.send(db.begin_write().map(|_| ()));
            })
        };
        assert!(wait_until_db(|| db.write_waiter_count() == 1));
        assert_eq!(
            db.write_waiter_reserved_bytes(),
            crate::gate::WAITER_BYTES,
            "exactly one queued waiter's charge while queued"
        );

        // Arm the fault hook now: when the queued writer is granted (on release below), its
        // `begin_write_with_permit` call will fail opening the store transaction, AFTER the gate
        // has already removed its ticket and released its waiter charge as part of that grant.
        db.arm_store_begin_write_failure_for_test();
        drop(held); // frees the lane; the queued writer is granted, then its store open fails

        let res = rx.recv_timeout(std::time::Duration::from_secs(10)).expect(
            "the queued writer must be released (not stranded) even though its post-grant store open fails",
        );
        assert!(
            matches!(res, Err(StorageError::Io(_))),
            "the injected open failure surfaces after a queued grant, got {res:?}"
        );
        queued.join().unwrap();

        // All three resources are gone: no queued ticket, no waiter charge, and the permit released
        // (else the next acquire below would block/deadlock).
        assert_eq!(db.write_waiter_count(), 0, "no ticket remains queued");
        assert_eq!(
            db.write_waiter_reserved_bytes(),
            0,
            "the waiter governor charge was released, not stranded, by the failed grant"
        );
        let w = db.begin_write().unwrap();
        w.commit().unwrap();

        owned.close().unwrap();
    }

    fn wait_until_db(mut cond: impl FnMut() -> bool) -> bool {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while std::time::Instant::now() < deadline {
            if cond() {
                return true;
            }
            std::thread::yield_now();
        }
        cond()
    }

    /// A cancellation observed after the permit is acquired but before `commit()` starts rejects the
    /// commit at the pre-commit boundary with typed `Cancelled`, leaving no mutation; the same holds
    /// for an expired deadline. Reopening after the rejected commit shows the write never landed.
    #[test]
    fn precommit_cancel_or_deadline_rejects_commit_with_no_mutation() {
        let owned = owned_db("precommit-reject");
        let db = owned.handle();
        let base = db.node_count().unwrap();

        // Cancel after acquiring the permit, before commit.
        {
            let token = CancellationToken::new();
            let w = db.begin_write_controlled(&token, None).unwrap();
            w.create_node(vec![], BTreeMap::new()).unwrap();
            token.cancel();
            let err = w.commit().unwrap_err();
            assert!(
                matches!(err, StorageError::Cancelled),
                "commit after a pre-commit cancellation must return Cancelled, got {err:?}"
            );
            assert_eq!(db.node_count().unwrap(), base, "no mutation landed");
        }

        // Expired deadline observed at the pre-commit boundary.
        {
            let token = CancellationToken::new();
            let deadline = Deadline::after(std::time::Duration::from_millis(30));
            let w = db.begin_write_controlled(&token, Some(deadline)).unwrap();
            w.create_node(vec![], BTreeMap::new()).unwrap();
            // Let the deadline pass while we hold the acquired permit (we are not *waiting* for the
            // lane here — this exercises the pre-commit deadline check, not the queue wait).
            while !deadline.is_expired() {
                std::thread::yield_now();
            }
            let err = w.commit().unwrap_err();
            assert!(
                matches!(err, StorageError::DeadlineExceeded),
                "commit after the deadline passed must return DeadlineExceeded, got {err:?}"
            );
            assert_eq!(db.node_count().unwrap(), base, "no mutation landed");
        }

        // The lane is healthy and an uncancelled controlled write still commits.
        let token = CancellationToken::new();
        let w = db.begin_write_controlled(&token, None).unwrap();
        w.create_node(vec![], BTreeMap::new()).unwrap();
        w.commit().unwrap();
        assert_eq!(db.node_count().unwrap(), base + 1);

        owned.close().unwrap();
    }

    // ---- Slice 04c: catchable cache-publication failure is isolated after durable commit ---------

    /// A catchable panic during the FIRST DDL name's cache publication — fired after the write
    /// transaction has durably committed, using the crate-only one-shot seam — must not escape
    /// `WriteTxn::commit`: the caller still receives the committed `IndexRegistration`, the single
    /// scheduler wake still fires exactly once, the affected mapping is safely invalidated (lookup
    /// falls back to the durable tables), both name directions stay correct, the poisoned shard
    /// recovers for later use, the reserved budget is rolled back, and reopen agrees. This test
    /// fails against an unisolated `DictCache::publish` (the panic would unwind out of `commit`,
    /// suppressing the wake and the returned result). The seam is crate-only, so this proof lives
    /// here in the library test build.
    #[test]
    fn injected_cache_publish_panic_is_isolated_and_leaves_cache_safely_behind() {
        use crate::Catalog;
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("cache-publish-panic").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
        let db = owned.handle();

        let before_wakes = db.post_commit_wake_count();
        // The next publish (the label "Person") panics between its forward and reverse inserts.
        db.arm_cache_publish_panic_for_test();

        // Despite the injected post-commit publication panic, the durable registration returns Ok.
        let reg = db.create_index_named("Person", "email").unwrap();
        assert_eq!(reg.record.kind, JobKind::Create);
        assert_eq!(reg.record.status, JobStatus::Building);
        let label_id = reg.record.label;
        let prop_id = reg.record.prop;

        // The one scheduler wake still fired exactly once (the panic was isolated before it).
        assert_eq!(
            db.post_commit_wake_count(),
            before_wakes + 1,
            "exactly one wake despite the injected publication panic"
        );

        // Safe-behind: the panicked label publish left NO cache entry (invalidated), while the
        // un-panicked propkey publish cached normally.
        assert_eq!(
            db.core.dict.get_id(DictKind::Label, "Person"),
            None,
            "the panicked publish left no forward label cache entry"
        );
        assert_eq!(
            db.core.dict.get_name(DictKind::Label, label_id.get()),
            None,
            "the panicked publish left no reverse label cache entry"
        );
        assert_eq!(
            db.core.dict.get_id(DictKind::PropKey, "email"),
            Some(prop_id.get()),
            "the un-panicked publish cached the propkey"
        );

        // Accounting is consistent: the failed label reservation was rolled back, so only the
        // successful propkey entry is accounted (name bytes + the 24-byte per-entry estimate).
        assert_eq!(
            db.dict_cache_used_bytes_for_test(),
            "email".len() + 24,
            "the failed label reservation was released, not leaked"
        );

        // Both directions resolve correctly via durable fallback (label) / cache (propkey).
        let cat = db.catalog().unwrap();
        assert_eq!(
            cat.label_id("Person").unwrap(),
            Some(label_id),
            "label resolves via durable fallback after the cache miss"
        );
        assert_eq!(cat.label_name(label_id).unwrap().as_deref(), Some("Person"));
        assert_eq!(cat.propkey_id("email").unwrap(), Some(prop_id));
        assert_eq!(cat.propkey_name(prop_id).unwrap().as_deref(), Some("email"));
        drop(cat);

        // Poison did not escape: the previously-poisoned label shard recovers and accepts a fresh
        // publish, and lookups keep working.
        db.core
            .dict
            .publish(DictKind::Label, "Person", label_id.get());
        assert_eq!(
            db.core.dict.get_id(DictKind::Label, "Person"),
            Some(label_id.get()),
            "the poisoned shard recovered and accepts a fresh publish"
        );
        assert!(
            db.dict_cache_used_bytes_for_test() <= db.dict_cache_budget_bytes_for_test(),
            "cache accounting stays within budget"
        );

        // Reopen agrees with the returned registration.
        drop(owned);
        let reopened_owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::open(path)).unwrap();
        let db = reopened_owned.handle();
        let cat = db.catalog().unwrap();
        assert_eq!(cat.label_id("Person").unwrap(), Some(label_id));
        assert_eq!(cat.propkey_id("email").unwrap(), Some(prop_id));
        drop(cat);
        let view = db.snapshot_read().unwrap();
        let (index_id, generation) = view
            .index_definition(label_id.get(), prop_id.get())
            .unwrap()
            .unwrap();
        assert_eq!(
            (index_id, generation),
            (reg.record.index_id, reg.record.generation)
        );
        let job = view.index_job(reg.job_id.get()).unwrap().unwrap();
        assert_eq!(job, reg.record);
        drop(view);
        reopened_owned.close().unwrap();
    }

    /// Phase R Slice 5, sub-slice 5a Story 5 negative-path proof: `verify_consistency_for_test`'s
    /// neutral conversion must still detect a genuine mismatch, not just pass on already-consistent
    /// fixtures. Directly desyncs the persisted `M_NODE_COUNT` meta counter from `NODES`'s actual
    /// entry count -- bypassing the normal `create_node` path, which always keeps them in lockstep --
    /// using the same raw-`META`-write fixture style already established elsewhere in this module
    /// (e.g. `stats_max_degree_upper_bound_holds_under_mixed_add_and_delete`).
    #[test]
    fn verify_consistency_detects_a_stored_node_count_mismatch() {
        let owned = owned_db("consistency-node-count-mismatch");
        let db = owned.handle();
        db.create_node(vec![], PropMap::new()).unwrap();
        db.verify_consistency_for_test()
            .expect("consistent before corruption");

        {
            let w = db.begin_write().unwrap();
            w.session()
                .blind_put(
                    CfId::Meta,
                    LogicalValue::Utf8(M_NODE_COUNT),
                    LogicalValue::Bytes(&2u64.to_be_bytes()),
                )
                .unwrap();
            w.commit().unwrap();
        }

        let err = db.verify_consistency_for_test().unwrap_err();
        assert!(
            matches!(
                &err,
                StorageError::Corrupt(msg) if msg.contains("node_count vs NODES.len")
            ),
            "expected the node_count/NODES.len mismatch classification, got {err:?}"
        );
        owned.close().unwrap();
    }

    /// Phase R Slice 5, sub-slice 5a Story 3 negative-path proof (round 2 addition, per the
    /// sub-slice-wide holistic review): a genuinely MALFORMED (undecodable postcard bytes, as
    /// opposed to a missing/dangling reference) durable job record must still surface as
    /// `StorageError::Codec` through `charged_record`'s decode step -- `index_job_projection`'s
    /// conversion did not change that classification, only the storage-access mechanism beneath it.
    /// Lives in `db.rs`'s crate-internal `phase5_tests` module (not a `tests/*.rs` integration test)
    /// because it needs a raw `INDEX_JOBS` table write to inject bytes no `JobRecord` ever encodes
    /// to -- the same crate-internal raw-table-write allowance already used one test above by
    /// `verify_consistency_detects_a_stored_node_count_mismatch`.
    #[test]
    fn index_job_projection_malformed_record_is_a_codec_error() {
        let owned = owned_db("job-projection-malformed-bytes");
        let db = owned.handle();
        let reg = db.create_index_named("Person", "email").unwrap();
        let job_id = reg.job_id;

        {
            let w = db.begin_write().unwrap();
            // Not a valid postcard encoding of `JobRecord` for any input.
            w.session()
                .blind_put(
                    CfId::IndexJobs,
                    LogicalValue::U32(job_id.get()),
                    LogicalValue::Bytes(b"\xff\xff\xff not a job record"),
                )
                .unwrap();
            w.commit().unwrap();
        }

        let view = db.snapshot_read().unwrap();
        let mut res: Reservation = db.governor().try_reserve(MemoryOwner::Query, 0).unwrap();
        let err = view
            .index_job_projection(job_id.get(), &mut res)
            .unwrap_err();
        assert!(
            matches!(err, StorageError::Codec(_)),
            "malformed job bytes must surface as StorageError::Codec, got {err:?}"
        );
        drop(view);
        owned.close().unwrap();
    }

    /// However often a transaction interns a name, the shared cache is charged for it once.
    #[test]
    fn a_name_interned_again_in_one_transaction_is_cached_and_charged_once() {
        let owned = owned_db("intern-repeated-name");
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let first = w.intern_label("Person").unwrap();
        for _ in 0..100 {
            assert_eq!(w.intern_label("Person").unwrap(), first);
            w.intern_reltype("KNOWS").unwrap();
            w.intern_propkey("email").unwrap();
        }
        assert_eq!(w.overlay.borrow().len(), 3);
        w.commit().unwrap();

        let entries: usize = ["Person", "KNOWS", "email"]
            .iter()
            .map(|name| name.len() + 24)
            .sum();
        assert_eq!(db.dict_cache_used_bytes_for_test(), entries);
        db.core.dict.publish(DictKind::Label, "Person", first.get());
        assert_eq!(db.dict_cache_used_bytes_for_test(), entries);
        owned.close().unwrap();
    }

    /// Names of every kind, each interned twice, reach the cache in the order first interned.
    #[test]
    fn interned_names_publish_in_the_order_they_were_first_interned() {
        let owned = owned_db("intern-publish-order");
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        let mut first_interned = Vec::new();
        for i in 0..20 {
            let name = format!("name{i}");
            let kind = [DictKind::PropKey, DictKind::Label, DictKind::RelType][i % 3];
            for _ in 0..2 {
                match kind {
                    DictKind::Label => drop(w.intern_label(&name).unwrap()),
                    DictKind::RelType => drop(w.intern_reltype(&name).unwrap()),
                    DictKind::PropKey => drop(w.intern_propkey(&name).unwrap()),
                }
            }
            first_interned.push((kind, name));
        }
        w.commit().unwrap();

        assert_eq!(db.core.dict.published_for_test(), first_interned);
        owned.close().unwrap();
    }

    #[test]
    fn a_create_flushes_the_folder_that_holds_the_new_store() {
        use crate::kv::lifecycle::FLUSHED_PARENTS_OF;
        FLUSHED_PARENTS_OF.with_borrow_mut(Vec::clear);
        let owned = owned_db("create-parent-flush");
        let flushed = FLUSHED_PARENTS_OF.with_borrow(Clone::clone);
        assert_eq!(flushed, [owned.handle().core.path.clone()]);
        owned.close().unwrap();
    }

    /// The set of relationship ids is read while they are deleted, so its bytes stay charged.
    #[test]
    fn a_detach_delete_charges_its_id_set_while_it_deletes() {
        const EDGES: usize = 100;
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("detach-id-set-charge").unwrap(),
        );
        let owned =
            OwnedTemporaryDatabase::create(&authority, |path| Database::create(path).map(Arc::new))
                .unwrap();
        let db = owned.handle();
        let hub = db.create_node(vec![], PropMap::new()).unwrap();
        for _ in 0..EDGES {
            let other = db.create_node(vec![], PropMap::new()).unwrap();
            db.create_edge(hub, other, RelTypeId(1), PropMap::new())
                .unwrap();
        }

        // The first read of an edge is the first delete's.
        let held = Arc::new(AtomicU64::new(0));
        let (seen, theirs) = (held.clone(), db.clone());
        crate::kv::read_fault::arm(
            CfId::Edges,
            0,
            StorageError::Io("planted read failure".to_owned()),
            move || {
                let bytes = theirs.governor().in_use_by(MemoryOwner::DetachStaging);
                seen.store(bytes as u64, Ordering::Release);
            },
        );
        let refused = db.detach_delete(hub);
        crate::kv::read_fault::disarm();

        assert!(matches!(refused, Err(StorageError::Io(_))), "{refused:?}");
        // A hundred ids take a table of 128 buckets, each an id and a control byte.
        assert!(held.load(Ordering::Acquire) >= 128 * 9, "{held:?}");
        assert_eq!(db.governor().in_use_by(MemoryOwner::DetachStaging), 0);
    }

    /// `index_ddl_rows_for_test` lists every row of both families, unfiltered, in the stored
    /// encodings: it agrees with what the typed reads report for each registered index, shows
    /// nothing before any registration, and is unchanged by a rejected duplicate registration.
    #[test]
    fn index_ddl_rows_for_test_reports_every_definition_and_job_row() {
        let owned = owned_db("index-ddl-rows-seam");
        let db = owned.handle();

        let empty = db.index_ddl_rows_for_test().unwrap();
        assert!(empty.definitions.is_empty());
        assert!(empty.jobs.is_empty());

        let first = db.create_index_named("Person", "email").unwrap();
        let second = db.create_index_named("Person", "age").unwrap();
        let before_duplicate = db.index_ddl_rows_for_test().unwrap();
        assert!(db.create_index_named("Person", "email").is_err());
        let rows = db.index_ddl_rows_for_test().unwrap();
        assert_eq!(rows, before_duplicate, "a rejected duplicate adds no row");

        let mut expected_definitions = Vec::new();
        for reg in [&first, &second] {
            let rec = &reg.record;
            let mut key = [0u8; 8];
            key[0..4].copy_from_slice(&rec.label.get().to_be_bytes());
            key[4..8].copy_from_slice(&rec.prop.get().to_be_bytes());
            let mut value = [0u8; 8];
            value[0..4].copy_from_slice(&rec.index_id.get().to_be_bytes());
            value[4..8].copy_from_slice(&rec.generation.get().to_be_bytes());
            expected_definitions.push((key, value));
        }
        expected_definitions.sort();
        assert_eq!(rows.definitions, expected_definitions);

        let view = db.snapshot_read().unwrap();
        for reg in [&first, &second] {
            let rec = &reg.record;
            assert_eq!(
                view.index_definition(rec.label.get(), rec.prop.get())
                    .unwrap(),
                Some((rec.index_id, rec.generation)),
                "the typed read and the listed row describe the same definition"
            );
        }
        drop(view);

        let mut expected_jobs = vec![
            (first.job_id.get(), &first.record),
            (second.job_id.get(), &second.record),
        ];
        expected_jobs.sort_by_key(|(id, _)| *id);
        assert_eq!(rows.jobs.len(), expected_jobs.len());
        for ((id, bytes), (expected_id, expected_record)) in rows.jobs.iter().zip(&expected_jobs) {
            assert_eq!(id, expected_id);
            let decoded: JobRecord = decode(bytes).unwrap();
            assert_eq!(&decoded, *expected_record);
        }
        owned.close().unwrap();
    }

    fn charge_fixture(tag: &str, limits: WriteLimits) -> OwnedTemporaryDatabase<Database> {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).unwrap());
        OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .unwrap()
    }

    fn synthetic_cost(mutations: u64, bytes: u64) -> WriteCost {
        WriteCost {
            mutations,
            bytes,
            scheduler_work: false,
        }
    }

    /// Charge `cost` on a transaction that already carries a positive charge and assert the
    /// cumulative sum is refused as an overflow with nothing changed.
    fn assert_overflow_refused(db: &Database, w: WriteTxn<'_>, cost: WriteCost) {
        let before = w.mutation_progress();
        let held = db.governor().in_use_by(MemoryOwner::WriteOverlay);
        assert!(before.0 > 0 && before.1 > 0 && held > 0);
        let err = w.charge(cost).unwrap_err();
        let StorageError::WriteTooLarge { reason } = &err else {
            panic!("expected WriteTooLarge, got {err:?}");
        };
        assert!(reason.contains("overflows"), "{reason}");
        assert!(w.is_poisoned());
        assert_eq!(w.mutation_progress(), before);
        assert_eq!(db.governor().in_use_by(MemoryOwner::WriteOverlay), held);
        let Err(StorageError::WriteTooLarge { reason: stored }) = w.commit() else {
            panic!("commit must return the stored refusal");
        };
        assert_eq!(&stored, reason);
    }

    #[test]
    fn mutation_count_overflow_is_write_too_large_and_leaves_counters() {
        let limits = WriteLimits {
            max_write_mutations: u64::MAX,
            ..WriteLimits::default()
        };
        let owned = charge_fixture("charge-mutation-overflow", limits);
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        w.charge(synthetic_cost(1, 1)).unwrap();
        assert_overflow_refused(db, w, synthetic_cost(u64::MAX, 0));
        owned.close().unwrap();
    }

    #[test]
    fn byte_count_overflow_is_write_too_large_and_leaves_counters() {
        let owned = charge_fixture("charge-byte-overflow", WriteLimits::default());
        let db = owned.handle();
        let w = db.begin_write().unwrap();
        w.charge(synthetic_cost(1, 1)).unwrap();
        assert_overflow_refused(db, w, synthetic_cost(0, u64::MAX));
        owned.close().unwrap();
    }

    #[test]
    fn write_too_large_wins_over_a_governor_refusal() {
        let limits = WriteLimits {
            max_write_bytes: 64,
            ..WriteLimits::default()
        };
        let owned = charge_fixture("charge-cap-precedence", limits);
        let db = owned.handle();
        let gov = db.governor();
        let w = db.begin_write().unwrap();
        let _hold = gov
            .try_reserve(MemoryOwner::Query, gov.cap() - gov.in_use())
            .unwrap();
        assert!(gov.try_reserve(MemoryOwner::WriteOverlay, 65).is_err());
        let err = w.charge(synthetic_cost(1, 65)).unwrap_err();
        assert!(
            matches!(&err, StorageError::WriteTooLarge { reason } if reason.contains("exceeds cap")),
            "{err:?}"
        );
        assert!(w.is_poisoned());
        assert_eq!(gov.in_use_by(MemoryOwner::WriteOverlay), 0);
        drop(w);
        owned.close().unwrap();
    }

    #[test]
    fn governor_refusal_poisons_leaves_counters_and_commit_returns_the_stored_error() {
        let owned = charge_fixture("charge-governor-refusal", WriteLimits::default());
        let db = owned.handle();
        let gov = db.governor();
        let w = db.begin_write().unwrap();
        let _hold = gov
            .try_reserve(MemoryOwner::Query, gov.cap() - gov.in_use())
            .unwrap();
        let err = w.charge(synthetic_cost(1, 8)).unwrap_err();
        let StorageError::Resource(limit) = &err else {
            panic!("expected Resource, got {err:?}");
        };
        assert_eq!(limit.owner, MemoryOwner::WriteOverlay);
        assert!(w.is_poisoned());
        assert_eq!(w.mutation_progress(), (0, 0));
        assert_eq!(gov.in_use_by(MemoryOwner::WriteOverlay), 0);
        let Err(StorageError::Resource(stored)) = w.commit() else {
            panic!("commit must return the stored refusal");
        };
        assert_eq!(&stored, limit);
        owned.close().unwrap();
    }
}

#[cfg(test)]
mod identity_validator_tests {
    use super::*;
    use crate::kv::identity::EngineIdentity;
    use grax_core::ErrorCode;
    use std::cell::RefCell;

    impl ValueGuard for Vec<u8> {
        fn as_bytes(&self) -> &[u8] {
            self
        }
    }

    /// A metadata reader holding only a schema value and an engine value, recording every read.
    struct FakeMeta {
        schema: Option<Vec<u8>>,
        engine: Option<Vec<u8>>,
        reads: RefCell<Vec<(CfId, String)>>,
    }

    impl FakeMeta {
        fn new(schema: Option<&[u8]>, engine: Option<&[u8]>) -> Self {
            Self {
                schema: schema.map(<[u8]>::to_vec),
                engine: engine.map(<[u8]>::to_vec),
                reads: RefCell::new(Vec::new()),
            }
        }

        fn with_schema(schema: Option<u64>, engine: Option<&[u8]>) -> Self {
            Self::new(
                schema
                    .map(|value| value.to_be_bytes())
                    .as_ref()
                    .map(|b| &b[..]),
                engine,
            )
        }
    }

    impl PointRead for FakeMeta {
        type Guard = Vec<u8>;

        fn point_get(
            &self,
            family: CfId,
            key: LogicalValue<'_>,
        ) -> Result<Option<Self::Guard>, StorageError> {
            let LogicalValue::Utf8(key) = key else {
                panic!("the validator reads only text keys");
            };
            self.reads.borrow_mut().push((family, key.to_owned()));
            Ok(match (family, key) {
                (CfId::Meta, M_SCHEMA_VERSION) => self.schema.clone(),
                (CfId::Meta, M_STORAGE_ENGINE) => self.engine.clone(),
                _ => None,
            })
        }
    }

    fn selected() -> EngineIdentity {
        SelectedDatabaseLifecycle::ENGINE
    }

    fn other() -> EngineIdentity {
        match selected() {
            EngineIdentity::Redb => EngineIdentity::RocksDb,
            EngineIdentity::RocksDb => EngineIdentity::Redb,
        }
    }

    fn current() -> u64 {
        SCHEMA_VERSION as u64
    }

    fn mismatch_of(error: StorageError) -> (u64, u64, CompatibilityMismatch) {
        assert_eq!(error.code(), ErrorCode::MigrationRequired);
        match error {
            StorageError::MigrationRequired {
                found,
                expected,
                compatibility,
            } => (found, expected, *compatibility),
            other => panic!("unexpected error {other:?}"),
        }
    }

    fn expected_mismatch(
        target_kind: Option<DatabaseTargetKind>,
        engine: RecordedEngine,
        schema: Option<u64>,
    ) -> CompatibilityMismatch {
        CompatibilityMismatch {
            intended: IntendedIdentity {
                engine: selected(),
                schema: current(),
            },
            detected: DetectedIdentity {
                target_kind,
                engine,
                schema,
                layout: LayoutFinding::NotInspected,
            },
        }
    }

    #[test]
    fn validator_accepts_the_selected_engine_at_the_current_schema() {
        let meta = FakeMeta::with_schema(
            Some(current()),
            Some(selected().persisted_name().as_bytes()),
        );
        for kind in [
            None,
            Some(DatabaseTargetKind::File),
            Some(DatabaseTargetKind::Directory),
        ] {
            validate_metadata_identity(&meta, kind).unwrap();
        }
    }

    #[test]
    fn validator_reads_only_the_schema_and_engine_keys() {
        let wanted = vec![
            (CfId::Meta, M_SCHEMA_VERSION.to_owned()),
            (CfId::Meta, M_STORAGE_ENGINE.to_owned()),
        ];

        let meta = FakeMeta::with_schema(
            Some(current()),
            Some(selected().persisted_name().as_bytes()),
        );
        validate_metadata_identity(&meta, None).unwrap();
        assert_eq!(*meta.reads.borrow(), wanted);

        // A rejection reads both facts too, so it can report both.
        let meta = FakeMeta::with_schema(Some(1), None);
        validate_metadata_identity(&meta, None).unwrap_err();
        assert_eq!(*meta.reads.borrow(), wanted);
    }

    #[test]
    fn validator_rejects_every_schema_and_engine_class_with_both_identities() {
        let name = selected().persisted_name().as_bytes();
        let mut extra_byte = name.to_vec();
        extra_byte.push(b'x');
        let short = name[..name.len() - 1].to_vec();
        let other_name = other().persisted_name().as_bytes();

        let engines: [(Option<&[u8]>, RecordedEngine); 7] = [
            (None, RecordedEngine::NotRecorded),
            (Some(name), RecordedEngine::Recorded(selected())),
            (Some(other_name), RecordedEngine::Recorded(other())),
            (Some(&extra_byte), RecordedEngine::Unrecognised),
            (Some(&short), RecordedEngine::Unrecognised),
            (Some(b""), RecordedEngine::Unrecognised),
            (Some(&[0xff]), RecordedEngine::Unrecognised),
        ];
        let kinds = [
            None,
            Some(DatabaseTargetKind::File),
            Some(DatabaseTargetKind::Directory),
        ];

        let mut rejected = 0;
        for schema in [None, Some(0), Some(1), Some(2), Some(3), Some(4), Some(5)] {
            for (stored, recorded) in &engines {
                for kind in kinds {
                    let meta = FakeMeta::with_schema(schema, *stored);
                    let result = validate_metadata_identity(&meta, kind);
                    let accepted = schema == Some(current())
                        && *recorded == RecordedEngine::Recorded(selected());
                    if accepted {
                        result.unwrap();
                        continue;
                    }
                    rejected += 1;
                    let (found, expected, compatibility) = mismatch_of(result.unwrap_err());
                    assert_eq!(found, schema.unwrap_or(0), "{schema:?} {stored:?}");
                    assert_eq!(expected, current());
                    assert_eq!(
                        compatibility,
                        expected_mismatch(kind, *recorded, schema),
                        "{schema:?} {stored:?}"
                    );
                }
            }
        }
        assert_eq!(rejected, (7 * 7 - 1) * 3);
    }

    #[test]
    fn validator_reports_both_facts_when_schema_and_engine_are_wrong() {
        let other_name = other().persisted_name().as_bytes();
        let meta = FakeMeta::with_schema(Some(2), Some(other_name));
        let (found, expected, compatibility) =
            mismatch_of(validate_metadata_identity(&meta, None).unwrap_err());
        assert_eq!((found, expected), (2, current()));
        assert_eq!(
            compatibility,
            expected_mismatch(None, RecordedEngine::Recorded(other()), Some(2))
        );

        let meta = FakeMeta::with_schema(None, None);
        let (found, _, compatibility) = mismatch_of(
            validate_metadata_identity(&meta, Some(DatabaseTargetKind::File)).unwrap_err(),
        );
        assert_eq!(found, 0);
        assert_eq!(
            compatibility,
            expected_mismatch(
                Some(DatabaseTargetKind::File),
                RecordedEngine::NotRecorded,
                None
            )
        );
    }

    #[test]
    fn validator_treats_a_malformed_schema_as_corruption_not_migration() {
        let other_name = other().persisted_name().as_bytes();
        let meta = FakeMeta::new(Some(&[0; 7]), Some(other_name));
        let error = validate_metadata_identity(&meta, None).unwrap_err();
        assert!(
            matches!(&error, StorageError::Corrupt(text) if text == "meta[schema_version] not 8 bytes"),
            "{error:?}"
        );
        assert!(!is_job_error(&error));
        // The schema read fails first, so the engine value is never read.
        assert_eq!(
            *meta.reads.borrow(),
            vec![(CfId::Meta, M_SCHEMA_VERSION.to_owned())]
        );
    }

    /// Why `source` breaks the identity validator's source rule: the function is there once, reads
    /// the selected engine, and names no engine and no storage call.
    fn validator_source_findings(source: &str) -> Vec<String> {
        let signature = concat!("fn validate_metadata", "_identity(");
        let count = source.matches(signature).count();
        if count != 1 {
            return vec![format!("signature occurs {count} times")];
        }
        let body = source
            .split(signature)
            .nth(1)
            .and_then(|rest| rest.split("\n}\n").next())
            .unwrap_or_default()
            .to_ascii_lowercase();
        let mut findings = Vec::new();
        if !body.contains("selecteddatabaselifecycle::engine") {
            findings.push("the selected engine is not read".to_owned());
        }
        findings.extend(
            [
                concat!("re", "db"),
                concat!("rocks", "db"),
                "open",
                "create",
                "path",
                "owner",
                "begin_",
                "write",
                "insert",
                "put",
                "remove",
                "delete",
            ]
            .into_iter()
            .filter(|forbidden| body.contains(forbidden))
            .map(|forbidden| format!("found {forbidden}")),
        );
        findings
    }

    #[test]
    fn validator_source_names_no_engine_and_opens_nothing() {
        assert_eq!(
            validator_source_findings(include_str!("db.rs")),
            Vec::<String>::new()
        );
    }

    #[test]
    fn validator_source_scan_rejects_a_planted_violation() {
        let committed = include_str!("db.rs");
        let signature = concat!("fn validate_metadata", "_identity(");
        let at = committed.find(signature).expect("the validator is there");
        let brace = at + committed[at..].find("{\n").expect("the body opens") + 2;
        let (head, body) = committed.split_at(brace);

        for (line, expected) in [
            (concat!("use re", "db;"), vec![concat!("re", "db")]),
            (concat!("use rocks", "db;"), vec![concat!("rocks", "db")]),
            (
                "let _ = owner.begin_write();",
                vec!["owner", "begin_", "write"],
            ),
        ] {
            let found: Vec<String> = expected
                .iter()
                .map(|forbidden| format!("found {forbidden}"))
                .collect();
            let planted = format!("{head}    {line}\n{body}");
            assert_eq!(validator_source_findings(&planted), found, "{line}");
        }

        let unread = body.replacen(concat!("SelectedDatabaseLifecycle::", "ENGINE"), "other", 1);
        assert_eq!(
            validator_source_findings(&format!("{head}{unread}")),
            ["the selected engine is not read"]
        );
        assert_eq!(
            validator_source_findings(&format!("{committed}{signature}")),
            ["signature occurs 2 times"]
        );
    }
}

/// A method of the type itself wins over a trait's, so this compiles only while neither type has
/// the call.
#[cfg(all(test, not(feature = "edge-id-skip")))]
mod edge_id_skip_absent {
    use super::{Batch, WriteTxn};

    struct Absent;

    trait NoCall {
        fn skip_edge_ids_to(&self, _: u64) -> Absent {
            Absent
        }
    }
    impl NoCall for WriteTxn<'_> {}

    trait NoBatchCall {
        fn skip_edge_ids_to(&mut self, _: u64) -> Absent {
            Absent
        }
    }
    impl NoBatchCall for Batch<'_, '_> {}

    fn witness(write: &WriteTxn<'_>, batch: &mut Batch<'_, '_>) {
        let Absent = write.skip_edge_ids_to(0);
        let Absent = batch.skip_edge_ids_to(0);
    }

    #[test]
    fn a_build_without_the_feature_has_no_call_that_skips_edge_ids() {
        let _: fn(&WriteTxn<'_>, &mut Batch<'_, '_>) = witness;
    }
}

#[cfg(all(test, feature = "edge-id-skip"))]
mod edge_id_skip_tests {
    use super::*;

    struct Store(std::path::PathBuf);

    impl Store {
        fn new(name: &str) -> Self {
            let name = format!("grax-edge-id-skip-{name}-{}", std::process::id());
            Store(std::env::temp_dir().join(name))
        }
    }

    impl Drop for Store {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// A store with one node and one relationship type, and no edge.
    fn seeded(store: &Store) -> (Database, NodeId, RelTypeId) {
        let database = Database::create(&store.0).unwrap();
        let write = database.begin_write().unwrap();
        let ty = write.intern_reltype("KNOWS").unwrap();
        let node = write.create_node(vec![], PropMap::new()).unwrap();
        write.commit().unwrap();
        (database, node, ty)
    }

    fn refused(skip: Result<(), StorageError>) {
        assert!(
            matches!(
                skip,
                Err(StorageError::InvalidArgument {
                    reason: "the next edge id only moves forward"
                })
            ),
            "{skip:?}"
        );
    }

    #[test]
    fn a_plain_write_and_an_ingest_batch_move_the_next_edge_id_forward_only() {
        let store = Store::new("forward");
        let (database, node, ty) = seeded(&store);
        let write = database.begin_write().unwrap();
        let edge = || write.create_edge(node, node, ty, PropMap::new()).unwrap();
        assert_eq!(edge(), EdgeId(0));
        write.skip_edge_ids_to(5).unwrap();
        refused(write.skip_edge_ids_to(4));
        write.skip_edge_ids_to(5).unwrap();
        assert_eq!(edge(), EdgeId(5));
        refused(write.skip_edge_ids_to(5));
        write
            .ingest(|batch| {
                batch.skip_edge_ids_to(9)?;
                refused(batch.skip_edge_ids_to(8));
                let first = batch.create_edge(node, node, ty, PropMap::new())?;
                batch.skip_edge_ids_to(12)?;
                let second = batch.create_edge(node, node, ty, PropMap::new())?;
                assert_eq!((first, second), (EdgeId(9), EdgeId(12)));
                batch.skip_edge_ids_to(20)
            })
            .unwrap();
        write.commit().unwrap();
        drop(database);

        let database = Database::open(&store.0).unwrap();
        assert_eq!(database.edge_count().unwrap(), 4);
        for id in 0..20 {
            let present = database.edge(EdgeId(id)).unwrap().is_some();
            assert_eq!(present, [0, 5, 9, 12].contains(&id), "edge {id}");
        }
        let write = database.begin_write().unwrap();
        let next = write.create_edge(node, node, ty, PropMap::new()).unwrap();
        assert_eq!(next, EdgeId(20));
    }

    #[test]
    fn a_skip_commits_alone_and_rolls_back_with_its_transaction() {
        let store = Store::new("rollback");
        let (database, node, ty) = seeded(&store);
        let write = database.begin_write().unwrap();
        write.skip_edge_ids_to(3).unwrap();
        write.commit().unwrap();
        let write = database.begin_write().unwrap();
        write.skip_edge_ids_to(7).unwrap();
        write.rollback();
        let write = database.begin_write().unwrap();
        let next = write.create_edge(node, node, ty, PropMap::new()).unwrap();
        assert_eq!(next, EdgeId(3));
    }

    #[test]
    fn a_skip_counts_against_the_write_limits() {
        let store = Store::new("limits");
        drop(seeded(&store));
        let limits = WriteLimits {
            max_write_mutations: 1,
            ..WriteLimits::default()
        };
        let database = Database::open_with_limits(&store.0, limits).unwrap();
        let write = database.begin_write().unwrap();
        write.skip_edge_ids_to(1).unwrap();
        too_large(write.skip_edge_ids_to(2));
        too_large(write.commit().map(drop));

        let write = database.begin_write().unwrap();
        too_large(write.ingest(|batch| {
            batch.skip_edge_ids_to(1)?;
            batch.skip_edge_ids_to(2)
        }));
        too_large(write.commit().map(drop));
    }

    fn too_large(result: Result<(), StorageError>) {
        assert!(
            matches!(result, Err(StorageError::WriteTooLarge { .. })),
            "{result:?}"
        );
    }
}
