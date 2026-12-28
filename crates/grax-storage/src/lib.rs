//! `grax-storage` seams (ADR-023): the `Catalog`/`Storage` traits and explicit read products
//! (backed by a `ReadTxn` snapshot **or** the current `WriteTxn`'s own-view, ADR-065), and the
//! shared write gate (crate-private since Slice 03 — the only controlled entrance is
//! `Database::begin_write`/`begin_write_controlled`). Records, dictionaries, and the Mutation
//! Coordinator land in P1; the `OrderKey` codec ([`order_key`]) lands in P3 (fixed in P1, ADR-023).
#![forbid(unsafe_code)]

mod backup;
mod bulk;
mod catalog;
mod commit_mark;
mod conformance;
mod db;
mod gate;
mod health;
mod kv;
mod lock;
mod machine;
mod maintenance;
mod memory_accounting;
mod open_files;
mod open_report;
pub mod order_key;
mod pressure;
pub mod prop_index;
mod read;
mod read_ranges;
mod record;
mod record_slots;
mod registry;
mod scan_nodes;
mod scheduler;
mod shutdown;
mod stats;
mod store_signals;
pub mod tables;

pub use backup::{BackupCost, BackupLimits, BackupReport};
#[doc(hidden)]
pub use bulk::largest_edge_record_bytes;
#[doc(hidden)]
pub use bulk::{bulk_work_folder, BulkCounters, BulkFailure, BulkLoad, BulkReport};
#[doc(hidden)]
pub use bulk::{
    AdjacencyGroup, AdjacencyWriter, BulkIndex, BulkRows, DegreeWriter, EdgeWriter, IndexWriter,
    LabelIndexWriter, LoopWriter, NodeWriter, PairWriter, RowsHandle, Stretch,
};
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub use bulk::{BulkHook, BulkStep};
pub use catalog::{DictCache, DictKind, RefCatalog, StoreCatalog};
#[doc(hidden)]
pub use commit_mark::{watch_commits, CommitMark, CommitWatch};
pub use conformance::{
    assess, resident_size, AssessOptions, ConformanceReport, ConformanceSample, EngineAbsence,
    EngineObservation, Finding, FindingKind, GovernorFigures, LifecycleOperation, Mismatch,
    ResidentSize, Row, RowOutcome, RowResult, SampleClasses, Verdict,
};
pub use db::index_summary::{
    CleanupBacklog, GenerationCounts, IndexSummary, IndexSummaryUnavailable, JobCounts,
};
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub use db::SegmentGateForTest;
pub use db::{
    Batch, CommitEffects, Database, EffectsSink, IndexStatement, LifecycleMeasurements,
    MemoryConfig, MemoryFigures, NoopEffectsSink, ReadTxn, RecoveryConfig, SegmentOutcome,
    SnapshotLease, SpaceReport, WriteLimits, WriteTxn,
};
pub use gate::{WriteGateTurns, WriteGateWaiters};
pub use health::{StallSignal, StorageHealth, StorageHealthState, StoreReadCheck, StoreWriteCheck};
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub use kv::fault::FaultSite;
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub use kv::fault::{CloseFaultPoint, CreateStep, FaultPlan, FaultStatusKind, OpenRecordStep};
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub use kv::fault::{
    FigureAnswer, FigureProperty, LiveTableFile, MaintenancePause, MaintenancePoint,
    MaintenanceStep,
};
pub use kv::identity::{
    CompatibilityMismatch, DetectedIdentity, EngineIdentity, IntendedIdentity, LayoutFinding,
    RecordedEngine,
};
pub use kv::lifecycle::{
    copy_database, database_physical_bytes, destroy_database,
    selected_database_accepts_existing_target_kind, DatabaseTargetKind, MaintenanceOutcome,
    MeasurementAvailability,
};
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub use kv::lifecycle::{
    copy_database_probed, AttemptStep, CopyProbe, PayloadStep, PublicationStep,
};
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub use kv::lifecycle::{BackupProbe, BackupStep, SpaceCheck, StepHook};
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub use kv::owner::TableSettingsForTest;
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub use kv::BulkEngineSettings;
#[doc(hidden)]
pub use kv::BULK_FILTER_KEYS;
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub use kv::{
    closed_store_fingerprint, fabricate_refused_store, mutate_closed_store, RefusedStore,
    StoreEdit, StoreFingerprint,
};
#[doc(hidden)]
#[cfg(any(test, feature = "fault-injection"))]
pub use kv::{FamilyPart, FamilyWriter};
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub use lock::path_is_claimed_for_test;
pub use lock::PathLock;
#[doc(hidden)]
pub use machine::machine_memory;
pub use maintenance::{
    CancellationBoundary, FilesChangedUnknown, MaintenanceBusy, MaintenanceCause, MaintenanceEnd,
    MaintenanceError, MaintenanceFigure, MaintenanceLimits, MaintenanceReport, MaintenanceStage,
    Observed, StoppedAt,
};
pub use memory_accounting::{
    Availability, BoundKind, BoundUnit, ClassBound, ClassContext, ClassUse, EngineMemory, Figure,
    MemoryAccounting, MemoryCategory, MemoryClass, MemoryClassName, NativeOverheadCondition,
    NativeOverheadEvidence, NativeOverheadFigure, SharedCacheFigures, WriteBufferFigures,
};
#[doc(hidden)]
pub use open_files::{open_file_limits, open_file_shortfall, raise_open_file_limit};
pub use open_report::{BudgetCheck, OpenPhase, OpenReport, OpenReportError, RecoveryBudget};
pub use pressure::{
    MemoryPressure, PressureKind, PressureSignal, PressureState, PressureThresholds, Unverified,
};
pub use prop_index::{
    CatalogRow, Generation, IndexDefinitionRow, IndexId, IndexJobId, IndexJobProjection,
    IndexRegistration, IndexState, JobKind, JobRecord, JobStatus,
};
pub use read::{LocalRead, SnapshotRead};
/// The codec of stored records, for the work files of an import.
#[doc(hidden)]
pub use record::{decode_whole as decode_record, encode_onto as encode_record};
pub use record::{EdgeRecord, NodeRecord};
pub use registry::{TxnKind, TxnRegistry};
pub use scan_nodes::{RangeTally, ScannedNodes};
#[cfg(any(test, feature = "fault-injection"))]
pub use scheduler::{arm_scheduler_start_fault_for_test, SchedulerStartFault};
pub use scheduler::{
    FailureSubject, IndexScheduler, RowKey, SchedulerConfig, SchedulerFailure, SchedulerFailures,
    SchedulerJoinError, SchedulerObservation, SchedulerState,
};
pub use shutdown::{Alive, CloseCause, CloseError, CloseLimits, CloseReport, CloseStep};
pub use stats::StoreGraphStats;
pub use store_signals::{StoreFileSignals, StoreSignals};

use crate::kv::{
    codec::{DecodedValue, LogicalValue},
    family::CfId,
    lifecycle::{DatabaseLifecycle, SelectedDatabaseLifecycle},
    traversal::{
        OwnedTraversal, SnapshotTraversal, TraversalBound, TraversalBounds, TraversalEntry,
    },
    SelectedLocalTraversal, SelectedOwnedTraversal,
};
use grax_core::{
    DatabaseId, EdgeId, EdgeSnapshot, LabelId, MemoryGovernor, MemoryOwner, NodeId, NodeSnapshot,
    PropKeyId, RelTypeId, Reservation, Value,
};

/// Storage-layer errors.
///
/// Each variant has a severity class. The variant itself carries it, so a consumer needs no
/// classifier, except for `Corrupt`, whose class depends on where it came from: the variant alone
/// does not say.
///
/// - **request-scoped**: the failing request fails; the store's ability to serve later requests is
///   unchanged.
/// - **store-degraded**: further writes may keep failing. Reads and reopening are unaffected unless
///   the variant says otherwise.
/// - **store-unusable**: the store cannot be relied on until it is repaired or restored.
///
/// | Class | Variants |
/// |---|---|
/// | request-scoped | `Io`, `Codec`, `UnsupportedFile`, `MigrationRequired`, `TargetExists`, `MissingEndpoint`, `MissingNode`, `MissingEdge`, `NodeHasEdges`, `CounterOverflow`, `DatabaseBusy`, `Busy`, `BulkIngestActive`, `Cancelled`, `DeadlineExceeded`, `SchedulerAlreadyRunning`, `MemoryConfigInvalid`, `WriteTooLarge`, `InvalidArgument`, `IndexEncodingError`, `IndexAlreadyExists`, `IndexNotFound`, `IndexJobNotFound`, `Resource` |
/// | store-degraded | `NoSpace`, `BackgroundFailure`, `WriteStopped`, `CommitSequenceExhausted` |
/// | the class of its cause | `WriteRefused`, `CommitUnknown` |
/// | by origin: store-unusable if the storage engine reported it, possibly one record only if a check Grax makes on its own rows did | `Corrupt` |
///
/// `PartialCompletion` is in the class of its cause.
///
/// `Io` is the fallback for a failure that carries no store-level signal, and never indicates a
/// degraded store by itself. `Codec` is request-scoped even when the undecodable bytes are a stored
/// record, so a store health signal must not be derived from it.
#[derive(Debug, Clone, thiserror::Error)]
pub enum StorageError {
    /// A maintenance call ([`Database::reclaim_failed_generations`],
    /// [`Database::prune_index_job_history`]) failed after it may have changed the store. `done`
    /// is the work confirmed durable and nothing else, so a caller may act on all of it; `outcome`
    /// says whether the step that failed may also have landed. [`StorageError::code`] gives the
    /// code of `cause`; several causes share one, so read `cause` itself for the exact failure or
    /// the store's health. On a store that is still usable, calling again is safe. A `cause` of
    /// [`StorageError::Corrupt`] that the engine reported means the store cannot be relied on; one
    /// from a check Grax makes on its own rows may concern one record.
    #[error("partial completion: {done} confirmed, {outcome}: {cause}")]
    PartialCompletion {
        done: MaintenanceProgress,
        outcome: CommitOutcome,
        cause: Box<StorageError>,
    },
    #[error("io error: {0}")]
    Io(String),
    #[error("codec error: {0}")]
    Codec(String),
    #[error("corrupt record for {0}")]
    Corrupt(String),
    #[error("hard-linked or unsupported database file (st_nlink > 1)")]
    UnsupportedFile,
    #[error("migration required: {compatibility}")]
    MigrationRequired {
        /// The detected schema, or `0` when the rejection read none (a target rejected by its
        /// shape or its layout); `compatibility.detected.schema` tells the two apart.
        found: u64,
        expected: u64,
        /// Both sides of the rejected open or create. `found` and `expected` are the schema numbers
        /// of this value, so the two views cannot disagree.
        compatibility: Box<CompatibilityMismatch>,
    },
    /// `create` met a target that already exists. Create never replaces, truncates, re-keys or
    /// adopts one. A target shaped like another engine's database is
    /// [`StorageError::MigrationRequired`] instead; this is every other existing target.
    /// `compatibility.detected` carries the target's kind and, when its shape names this build's
    /// engine, that engine; no schema is read.
    #[error("database target already exists; create never replaces or adopts an existing target")]
    TargetExists {
        compatibility: Box<CompatibilityMismatch>,
    },
    #[error("edge endpoint {0} does not exist")]
    MissingEndpoint(NodeId),
    #[error("node {0} does not exist")]
    MissingNode(NodeId),
    #[error("edge {0} does not exist")]
    MissingEdge(EdgeId),
    #[error("node {0} still has edges; use detach_delete")]
    NodeHasEdges(NodeId),
    /// A checked counter would overflow, or a deferred counter was never flushed. Producers:
    /// identifier and index counters, statistics counts, degree and self-loop arithmetic and
    /// aggregate sums; an incomplete deferred-counter flush (an ingest closure that unwound before
    /// its counters were written poisons the transaction with this variant although no arithmetic
    /// overflowed), and a write that unwound after it had staged a row. Exhaustion of the commit sequence counter is
    /// [`StorageError::CommitSequenceExhausted`] instead.
    #[error("checked counter overflow: {0}")]
    CounterOverflow(&'static str),
    #[error("database already open in this process: {}", path.display())]
    DatabaseBusy { path: std::path::PathBuf },
    /// A transient refusal that the storage layer never retries. Producers: refused admission to
    /// the write lane; read admission at the open-transaction cap or while maintenance runs;
    /// maintenance refused by another run, an index scheduler that did not pause within the bound,
    /// a write lane not acquired within its bound, a full write queue or an open read (the
    /// test-only exclusive route also while the handle is shared); and an engine commit refused as
    /// a write conflict or because it could not validate conflicts for lack of history.
    #[error("busy: {reason}")]
    Busy { reason: String },
    /// A nested [`WriteTxn::ingest`] call, or a transaction-local read attempted through
    /// [`WriteTxn::local_read`], while this transaction's active bulk-ingest interval is still open.
    /// Distinct from [`StorageError::Busy`]'s write-lane admission meaning; classified
    /// under the same [`grax_core::ErrorCode::Busy`] because both describe a transient,
    /// retry-after-the-interval-ends condition. Never converted to [`StorageError::Io`], and never
    /// implies `Cancelled`, `DeadlineExceeded`, an unknown commit outcome, or a rollback-only poison
    /// classification — the active-ingest interval is separate, interval-scoped state, not a
    /// permanent transaction-invalidating failure.
    #[error("a bulk ingest is already active on this transaction; retry after it completes")]
    BulkIngestActive,
    /// The call was cancelled before it took effect: its [`grax_core::CancellationToken`] was
    /// cancelled, or the database sealed for shutdown, before a controlled write acquired the
    /// shared write lane, before a compaction's run began or before a backup was published (Phase 5
    /// Slice 03, ADR-037). Distinct typed variant so callers need not parse strings; never
    /// converted to [`StorageError::Io`]. For a write, cancellation is a *pre-commit* boundary —
    /// one already inside durable commit is never turned into this (durability.md §2, ADR-049).
    #[error("cancelled before it took effect")]
    Cancelled,
    /// A controlled write's [`grax_core::Deadline`] expired before it acquired the shared write lane
    /// (Phase 5 Slice 03, ADR-049). The deadline bounds queueing + pre-commit only; it never
    /// interrupts an fsync already in progress.
    #[error("write deadline exceeded before commit")]
    DeadlineExceeded,
    /// A second index scheduler was started for a backend that already has one live (Slice 02
    /// singleton claim, ADR-060). The claim is taken atomically before any thread spawn or governor
    /// reservation, so a refused start creates no worker and no reservation.
    #[error("an index scheduler is already running for this database backend")]
    SchedulerAlreadyRunning,
    /// A memory budget or a store option (the WAL flush trigger) that is refused before anything is
    /// created or opened.
    #[error("invalid memory config: {reason}")]
    MemoryConfigInvalid { reason: String },
    #[error("write too large: {reason}")]
    WriteTooLarge { reason: String },
    /// A request argument that can never be valid, whatever the store holds (for example a zero
    /// segment size). Refused before anything is read or written. Also a write or a backup begun
    /// from inside a method of the [`EffectsSink`], on the thread that called it, and a compaction
    /// begun from its `consume`. A compaction begun from `quiesce` or `resume` is refused as
    /// already running instead.
    #[error("invalid argument: {reason}")]
    InvalidArgument { reason: &'static str },
    /// An `Online` generation must remain exact (ADR-030): a `SET`/create that would make
    /// `(label, prop)`'s indexed value unencodable is refused, before it stages anything, rather
    /// than silently skipping or staling the index entry. The transaction can go on and commit what
    /// it had staged before. A refused create reserves no id: `node` is the one the next node takes.
    /// A `Building` generation's own encoding failure instead records `Failed` in the same commit
    /// and does **not** produce this error — the write proceeds.
    #[error("indexed property (label={label:?}, prop={prop:?}) on node {node} is not encodable: {reason}")]
    IndexEncodingError {
        label: LabelId,
        prop: PropKeyId,
        node: NodeId,
        reason: String,
    },
    /// `CREATE INDEX` against a `(label, prop)` that already has a `Building` or `Online`
    /// generation (ADR-060): a duplicate create errors rather than silently coalescing with, or
    /// clobbering, the existing one. Retrying a `Failed` generation is not this — that succeeds,
    /// registering a fresh `IndexId`/`Generation`.
    #[error("index already exists for (label={label:?}, prop={prop:?})")]
    IndexAlreadyExists { label: LabelId, prop: PropKeyId },
    /// `DROP INDEX` against a `(label, prop)` with no current logical definition.
    #[error("no index exists for (label={label:?}, prop={prop:?})")]
    IndexNotFound { label: LabelId, prop: PropKeyId },
    /// A backfill/cleanup segment ([`Database::run_index_job_segment`]) named a job id that has no
    /// durable `index_jobs` row: the id was never allocated, or it names a finished job whose row
    /// history pruning (`max_index_job_history`) has since removed.
    #[error("index job {job_id:?} does not exist")]
    IndexJobNotFound { job_id: IndexJobId },
    #[error(transparent)]
    Resource(#[from] grax_core::ResourceLimit),
    /// The storage device has no space left. Store-degraded: writes on this handle are refused until
    /// the store is reopened, and space must be freed first.
    #[error("the storage device has no space left")]
    NoSpace,
    /// A flush or compaction failed in the engine. The payload names the operation.
    #[error("a storage background {0} failed")]
    BackgroundFailure(&'static str),
    /// The engine refused a write because it has stopped writes after a background error.
    #[error("the storage engine is refusing writes because of a background error")]
    WriteStopped,
    /// The commit sequence counter has reached its maximum, so no further commit can succeed.
    /// Reopening the store does not clear it. The write session's commit returns this outcome
    /// before it stages the new counter value, so nothing is applied.
    #[error("the commit sequence counter is exhausted; no further commit can succeed")]
    CommitSequenceExhausted,
    /// A write refused because an earlier failure, `cause`, said the store can no longer write. The
    /// refused transaction, or the refused chunk of a maintenance call, did not reach the engine.
    /// Only reopening the store admits writes again, though after
    /// [`StorageError::CommitSequenceExhausted`] the admitted write's commit fails the same way.
    /// `cause` is never itself `WriteRefused`. [`StorageError::code`] gives
    /// [`grax_core::ErrorCode::StorageUnavailable`] whatever the cause, so read `cause` for why.
    #[error("writes are refused after an earlier failure: {cause}")]
    WriteRefused { cause: Box<StorageError> },
    /// A commit failed in a way that does not prove nothing was written: the writes may or may not
    /// be durable, so check before repeating them. Only [`WriteTxn::commit`] and its variants, and
    /// what commits through them, return it; `cause` is the failure the commit reported and is
    /// never itself `CommitUnknown`. A maintenance call says the same with
    /// [`CommitOutcome::Unknown`] instead.
    #[error("commit outcome unknown: {cause}")]
    CommitUnknown { cause: Box<StorageError> },
}

/// The work a failed maintenance call had confirmed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MaintenanceProgress {
    /// The cleanup jobs the call's committed transactions created for retired generations. Those of
    /// a transaction whose commit failed are not listed, even if its writes landed.
    Reclaimed(Vec<IndexJobId>),
    /// The number of job records the call's committed chunks deleted.
    Pruned(u64),
}

impl std::fmt::Display for MaintenanceProgress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MaintenanceProgress::Reclaimed(jobs) => {
                write!(f, "{} reclaimed generation(s)", jobs.len())
            }
            MaintenanceProgress::Pruned(count) => write!(f, "{count} pruned job record(s)"),
        }
    }
}

/// Whether the step that failed can have changed the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitOutcome {
    /// It changed nothing.
    Definite,
    /// The engine's commit itself failed, so its writes may or may not be durable.
    Unknown,
}

impl std::fmt::Display for CommitOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            CommitOutcome::Definite => "nothing further applied",
            CommitOutcome::Unknown => "outcome of the last commit unknown",
        })
    }
}

impl StorageError {
    /// A rejected open or create whose cause is a compatibility mismatch. `found` is the detected
    /// schema, or `0` when the rejection read none; `expected` is the schema the build intended.
    pub(crate) fn migration_required(mismatch: CompatibilityMismatch) -> Self {
        StorageError::MigrationRequired {
            found: mismatch.detected.schema.unwrap_or(0),
            expected: mismatch.intended.schema,
            compatibility: Box::new(mismatch),
        }
    }

    /// A rejected create whose target already exists and is not another engine's database.
    pub(crate) fn target_exists(mismatch: CompatibilityMismatch) -> Self {
        StorageError::TargetExists {
            compatibility: Box::new(mismatch),
        }
    }

    /// An existing-target refusal for the selected engine, for callers (tests in other crates)
    /// that must build `TargetExists` without naming an engine.
    #[doc(hidden)]
    pub fn target_exists_for_test() -> Self {
        Self::target_exists(CompatibilityMismatch {
            intended: IntendedIdentity {
                engine: SelectedDatabaseLifecycle::ENGINE,
                schema: u64::from(tables::SCHEMA_VERSION),
            },
            detected: DetectedIdentity {
                target_kind: Some(DatabaseTargetKind::File),
                engine: RecordedEngine::NotRead,
                schema: None,
                layout: LayoutFinding::NotInspected,
            },
        })
    }

    /// A schema-only mismatch for the selected engine, for callers (tests in other crates) that
    /// must build `MigrationRequired` without naming an engine.
    #[doc(hidden)]
    pub fn migration_required_for_test(found: u64, expected: u64) -> Self {
        Self::migration_required(CompatibilityMismatch {
            intended: IntendedIdentity {
                engine: SelectedDatabaseLifecycle::ENGINE,
                schema: expected,
            },
            detected: DetectedIdentity {
                target_kind: None,
                engine: RecordedEngine::NotRecorded,
                schema: Some(found),
                layout: LayoutFinding::NotInspected,
            },
        })
    }

    /// Exhaustive, no wildcard: a future `StorageError` variant must be classified here to compile.
    /// Never inspects `Display`/payload text (e.g. `Io(String)`'s OS-provided detail) — classification
    /// is by discriminant only, per [`grax_core::ErrorCode`]'s own contract.
    pub const fn code(&self) -> grax_core::ErrorCode {
        match self {
            // Part of the call's work may be stored, so a refusal inside it does not say
            // "not applied": it keeps the code of the failure that led to it.
            StorageError::PartialCompletion { cause, .. } => match &**cause {
                StorageError::WriteRefused { cause } => cause.code(),
                other => other.code(),
            },
            StorageError::WriteRefused { .. } => grax_core::ErrorCode::StorageUnavailable,
            StorageError::CommitUnknown { .. } => grax_core::ErrorCode::OutcomeUnknown,
            StorageError::Io(_) => grax_core::ErrorCode::IoError,
            StorageError::Codec(_) => grax_core::ErrorCode::CodecError,
            StorageError::Corrupt(_) => grax_core::ErrorCode::Corruption,
            StorageError::UnsupportedFile => grax_core::ErrorCode::UnsupportedFile,
            StorageError::MigrationRequired { .. } => grax_core::ErrorCode::MigrationRequired,
            StorageError::TargetExists { .. } => grax_core::ErrorCode::InvalidArgument,
            StorageError::MissingEndpoint(_) => grax_core::ErrorCode::MissingEndpoint,
            StorageError::MissingNode(_) => grax_core::ErrorCode::NodeNotFound,
            StorageError::MissingEdge(_) => grax_core::ErrorCode::EdgeNotFound,
            StorageError::NodeHasEdges(_) => grax_core::ErrorCode::NodeHasEdges,
            StorageError::CounterOverflow(_) => grax_core::ErrorCode::CapacityError,
            StorageError::DatabaseBusy { .. } => grax_core::ErrorCode::DatabaseBusy,
            StorageError::Busy { .. } => grax_core::ErrorCode::Busy,
            StorageError::BulkIngestActive => grax_core::ErrorCode::Busy,
            StorageError::Cancelled => grax_core::ErrorCode::Cancelled,
            StorageError::DeadlineExceeded => grax_core::ErrorCode::DeadlineExceeded,
            StorageError::SchedulerAlreadyRunning => grax_core::ErrorCode::SchedulerAlreadyRunning,
            StorageError::MemoryConfigInvalid { .. } => grax_core::ErrorCode::InvalidConfiguration,
            StorageError::WriteTooLarge { .. } => grax_core::ErrorCode::WriteTooLarge,
            StorageError::InvalidArgument { .. } => grax_core::ErrorCode::InvalidArgument,
            StorageError::IndexEncodingError { .. } => grax_core::ErrorCode::IndexEncodingError,
            StorageError::IndexAlreadyExists { .. } => grax_core::ErrorCode::IndexAlreadyExists,
            StorageError::IndexNotFound { .. } => grax_core::ErrorCode::IndexNotFound,
            StorageError::IndexJobNotFound { .. } => grax_core::ErrorCode::IndexJobNotFound,
            StorageError::Resource(r) => r.code(),
            StorageError::NoSpace => grax_core::ErrorCode::IoError,
            StorageError::BackgroundFailure(_) => grax_core::ErrorCode::IoError,
            StorageError::WriteStopped => grax_core::ErrorCode::IoError,
            StorageError::CommitSequenceExhausted => grax_core::ErrorCode::CapacityError,
        }
    }
}

impl From<crate::gate::GateError> for StorageError {
    /// Map write-lane acquisition failures to stable typed variants (Slice 03) — never through the
    /// I/O string path. Capacity failures become [`StorageError::Busy`] (matching the admission-Busy
    /// surface in `errors.json`), carrying the hit bound in the reason; cancellation and deadline get
    /// their own dedicated variants; a governor refusal preserves the [`grax_core::ResourceLimit`].
    fn from(e: crate::gate::GateError) -> Self {
        match e {
            crate::gate::GateError::Busy { max } => StorageError::Busy {
                reason: format!("write lane: {max} waiter(s) already queued"),
            },
            crate::gate::GateError::DeadlineExceeded => StorageError::DeadlineExceeded,
            crate::gate::GateError::Cancelled => StorageError::Cancelled,
            crate::gate::GateError::Resource(r) => StorageError::Resource(r),
            crate::gate::GateError::Reentrant => StorageError::InvalidArgument {
                reason: "an effects sink must not write from inside consume, quiesce or resume",
            },
        }
    }
}

mod index_read_private {
    pub trait Sealed {}
}

mod topology_read_private {
    pub trait Sealed {}
}

mod traversal_scan_private {
    pub trait Sealed {}
}

mod local_traversal_read_private {
    pub trait Sealed {}
}

mod query_read_private {
    pub trait Sealed {}
}

/// Static index-read capability shared by the two explicit read products.
///
/// `Sized` and sealing deliberately rule out trait objects and external implementations; this
/// trait makes no worker-mobility or sharing promise.
pub trait IndexReadProduct: index_read_private::Sealed + Sized {
    type LabelCursor<'read>: Iterator<Item = Result<u64, StorageError>> + 'read
    where
        Self: 'read;
    type PropIndexCursor<'read>: Iterator<Item = Result<u64, StorageError>> + 'read
    where
        Self: 'read;

    fn label_cursor(
        &self,
        label: u32,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::LabelCursor<'_>, StorageError> {
        self.label_cursor_from(label, 0, governor)
    }

    /// The nodes of `label` with ids from `first` up.
    fn label_cursor_from(
        &self,
        label: u32,
        first: u64,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::LabelCursor<'_>, StorageError>;

    fn index_definition(
        &self,
        label: u32,
        prop: u32,
    ) -> Result<Option<(IndexId, Generation)>, StorageError>;

    fn index_catalog(
        &self,
        index_id: u32,
        generation: u32,
    ) -> Result<Option<CatalogRow>, StorageError>;

    fn index_entry_count(&self, index_id: u32, generation: u32) -> Result<u64, StorageError>;

    fn index_distinct_count(&self, index_id: u32, generation: u32) -> Result<u64, StorageError>;

    /// The entries an index holds under one encoded value; `None` when no usable count is stored.
    fn index_value_count(
        &self,
        index_id: u32,
        generation: u32,
        order_key: &[u8],
    ) -> Result<Option<u64>, StorageError>;

    fn prop_index_cursor(
        &self,
        lo: std::ops::Bound<&[u8]>,
        hi: std::ops::Bound<&[u8]>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::PropIndexCursor<'_>, StorageError>;
}

/// Static topology-read capability shared by the two explicit read products.
///
/// Snapshot adjacency cursors use the selected owned traversal adapter and may move between worker
/// threads. Transaction-local cursors borrow their live write owner and remain worker-local.
/// Sealing and `Sized` prohibit external implementations and trait objects.
pub trait TopologyReadProduct: topology_read_private::Sealed + Sized {
    type AdjCursor<'read>: Iterator<Item = Result<(u64, u64, u32), StorageError>> + 'read
    where
        Self: 'read;

    fn out_cursor(
        &self,
        node: u64,
        ty: Option<u32>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::AdjCursor<'_>, StorageError>;

    fn in_cursor(
        &self,
        node: u64,
        ty: Option<u32>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::AdjCursor<'_>, StorageError>;

    /// As [`Self::out_cursor`] or [`Self::in_cursor`], for one source of an expansion that holds
    /// `share` for this direction. A snapshot may read the sources after the first through one
    /// iterator; a write transaction reads each as usual.
    ///
    /// A snapshot's cursor is charged to `share`, not to itself: one cursor at a time per share,
    /// and `share` outlives it. A share belongs to one governor, that of its first cursor, which
    /// keeps what it charged: every call is to pass it.
    fn shared_cursor(
        &self,
        share: &mut AdjShare,
        outgoing: bool,
        node: u64,
        ty: Option<u32>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::AdjCursor<'_>, StorageError> {
        let _ = share;
        if outgoing {
            self.out_cursor(node, ty, governor)
        } else {
            self.in_cursor(node, ty, governor)
        }
    }

    fn pair(
        &self,
        a: u64,
        b: u64,
        ty: Option<u32>,
        outgoing: bool,
    ) -> Result<Vec<(u64, u32)>, StorageError>;

    /// [`TopologyReadProduct::pair`] as a stream of `(edge, b, type)`, charged like an adjacency
    /// cursor.
    fn pair_cursor(
        &self,
        a: u64,
        b: u64,
        ty: Option<u32>,
        outgoing: bool,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::AdjCursor<'_>, StorageError>;

    fn degree(&self, node: u64, dir: u8, ty: Option<u32>) -> Result<u64, StorageError>;

    fn self_loop_degree(&self, node: u64, ty: Option<u32>) -> Result<u64, StorageError>;
}

/// Static node-scan capability for traversal source operators.
///
/// Label scans reuse [`IndexReadProduct::label_cursor`]; this extension adds only full live-node
/// enumeration. Snapshot scans use the selected owned traversal adapter; transaction-local scans
/// use lifetime-bound borrowing cursors over the live write owner.
pub trait TraversalScanProduct: traversal_scan_private::Sealed + IndexReadProduct + Sized {
    type NodeCursor<'read>: Iterator<Item = Result<u64, StorageError>> + 'read
    where
        Self: 'read;

    fn all_nodes_cursor(
        &self,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::NodeCursor<'_>, StorageError>;

    type ScanCursor<'read>: Iterator<Item = Result<u64, StorageError>> + 'read
    where
        Self: 'read;

    /// The nodes of `label` for a scan operator, ascending, as `label_cursor` gives them. A
    /// snapshot may read them from the node records ([`ScannedNodes`]).
    fn scan_cursor(
        &self,
        label: u32,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::ScanCursor<'_>, StorageError>;
}

/// Transaction-local point reads required by traversal write operators.
///
/// Its one implementor is [`LocalRead`], never [`SnapshotRead`], by design: an operator mutating one
/// write owner must inspect that owner's pending state, not a detached snapshot.
pub trait LocalTraversalReadProduct: local_traversal_read_private::Sealed + Sized {
    fn node(&self, id: NodeId, db: DatabaseId) -> Result<Option<NodeSnapshot>, StorageError>;
    fn edge(&self, id: EdgeId, db: DatabaseId) -> Result<Option<EdgeSnapshot>, StorageError>;
}

/// Static read capability used while composing query preparation, evaluation, and hydration.
///
/// This extends the already-migrated index, topology, and traversal scan capabilities with the
/// remaining point/statistics/dictionary reads query needs. It is sealed and statically dispatched;
/// it deliberately makes no worker-mobility or sharing promise.
pub trait QueryReadProduct:
    query_read_private::Sealed + TraversalScanProduct + TopologyReadProduct + Sized
{
    fn node(&self, id: NodeId, db: DatabaseId) -> Result<Option<NodeSnapshot>, StorageError>;
    fn edge(&self, id: EdgeId, db: DatabaseId) -> Result<Option<EdgeSnapshot>, StorageError>;
    /// Drops the records a read kept for the statement that is ending.
    fn forget_records(&self);
    /// A node scan has no more nodes: whatever was held open to follow it is let go.
    fn scan_ended(&self);
    /// Whether every read sees one committed snapshot, with no writes of its own.
    fn reads_one_snapshot(&self) -> bool {
        false
    }
    /// This product as a committed snapshot, which alone can be forked and read by id ranges.
    fn as_snapshot(&self) -> Option<&SnapshotRead> {
        None
    }
    /// Whether a node has `label`: `None` when the node is absent. A snapshot keeps the record
    /// for the property reads that follow.
    fn node_has_label(&self, id: NodeId, label: LabelId) -> Result<Option<bool>, StorageError>;
    /// One property of a node: `None` when the node is absent, `Some(None)` when it has no such
    /// property.
    fn node_property(
        &self,
        id: NodeId,
        key: PropKeyId,
    ) -> Result<Option<Option<Value>>, StorageError>;
    fn edge_property(
        &self,
        id: EdgeId,
        key: PropKeyId,
    ) -> Result<Option<Option<Value>>, StorageError>;
    fn peek_node_extra_bytes(
        &self,
        id: NodeId,
        db: DatabaseId,
    ) -> Result<Option<usize>, StorageError>;
    fn peek_edge_extra_bytes(
        &self,
        id: EdgeId,
        db: DatabaseId,
    ) -> Result<Option<usize>, StorageError>;
    fn node_count(&self) -> Result<u64, StorageError>;
    fn edge_count(&self) -> Result<u64, StorageError>;
    fn label_cardinality(&self, label: LabelId) -> Result<u64, StorageError>;
    fn reltype_count(&self, ty: RelTypeId) -> Result<u64, StorageError>;
    fn max_degree_upper_bound(&self) -> Result<u64, StorageError>;
    fn dict_id_raw(&self, kind: DictKind, name: &str) -> Result<Option<u32>, StorageError>;
    fn dict_name_raw(&self, kind: DictKind, id: u32) -> Result<Option<String>, StorageError>;
}

impl index_read_private::Sealed for SnapshotRead {}
impl index_read_private::Sealed for LocalRead<'_> {}
impl topology_read_private::Sealed for SnapshotRead {}
impl topology_read_private::Sealed for LocalRead<'_> {}
impl traversal_scan_private::Sealed for SnapshotRead {}
impl traversal_scan_private::Sealed for LocalRead<'_> {}
impl local_traversal_read_private::Sealed for LocalRead<'_> {}
impl query_read_private::Sealed for SnapshotRead {}
impl query_read_private::Sealed for LocalRead<'_> {}

/// Snapshot-only administration reads used by the migrated facade projection paths.
///
/// These retain the exact reserve-before-allocation and corruption behavior of the original
/// administration reads while keeping facade consumers on the explicit snapshot product.
impl SnapshotRead {
    fn charged_dict_name(
        &self,
        kind: DictKind,
        id: u32,
        reservation: &mut Reservation,
    ) -> Result<Option<String>, StorageError> {
        read::charged_string(
            self.lease(),
            read::dict_reverse(kind),
            LogicalValue::U32(id),
            reservation,
        )
    }

    /// Resolve one label name while charging the returned allocation to `reservation`.
    pub fn charged_label_name(
        &self,
        id: LabelId,
        reservation: &mut Reservation,
    ) -> Result<Option<String>, StorageError> {
        self.charged_dict_name(DictKind::Label, id.get(), reservation)
    }

    /// Resolve one property-key name while charging the returned allocation to `reservation`.
    pub fn charged_property_name(
        &self,
        id: PropKeyId,
        reservation: &mut Reservation,
    ) -> Result<Option<String>, StorageError> {
        self.charged_dict_name(DictKind::PropKey, id.get(), reservation)
    }

    fn charged_index_state(
        &self,
        index_id: IndexId,
        generation: Generation,
        reservation: &mut Reservation,
    ) -> Result<Option<IndexState>, StorageError> {
        let key = tables::k_gen(index_id.get(), generation.get());
        read::charged_record::<CatalogRow, IndexState>(
            self.lease(),
            CfId::IndexCatalog,
            LogicalValue::Bytes(&key),
            reservation,
            // Only `state` (a `Copy` enum) is projected out; the whole row -- including its own
            // `error` string heap -- drops here, inside the projection, before the caller shrinks
            // the reservation, so nothing beyond the transient decode charge is ever retained.
            |row| (row.state, 0),
        )
    }

    /// Enumerate current logical index definitions through this snapshot with full accounting.
    pub fn list_index_definitions(
        &self,
        reservation: &mut Reservation,
    ) -> Result<Vec<IndexDefinitionRow>, StorageError> {
        let defs = collect_index_defs(self.lease(), reservation)?;
        let quad_bytes = defs.len().saturating_mul(std::mem::size_of::<IndexDef>());
        let rows_bytes = defs
            .len()
            .saturating_mul(std::mem::size_of::<IndexDefinitionRow>());
        reservation.try_grow(rows_bytes)?;
        let mut out = Vec::with_capacity(defs.len());
        for def in &defs {
            let state = self
                .charged_index_state(IndexId(def.index_id), Generation(def.generation), reservation)?
                .ok_or_else(|| {
                    StorageError::Corrupt(format!(
                        "index definition (label={}, prop={}) points to generation ({}, {}) with no \
                         catalog row",
                        def.label, def.prop, def.index_id, def.generation
                    ))
                })?;
            out.push(IndexDefinitionRow {
                label: LabelId(def.label),
                prop: PropKeyId(def.prop),
                index_id: IndexId(def.index_id),
                generation: Generation(def.generation),
                state,
            });
        }
        drop(defs);
        reservation.shrink(quad_bytes);
        Ok(out)
    }

    /// Enumerate label names in their persisted dictionary order with full accounting.
    pub fn list_labels(&self, reservation: &mut Reservation) -> Result<Vec<String>, StorageError> {
        charged_name_list(self.lease(), CfId::LabelRev, reservation)
    }

    /// Enumerate relationship-type names in their persisted dictionary order with full accounting.
    pub fn list_relationship_types(
        &self,
        reservation: &mut Reservation,
    ) -> Result<Vec<String>, StorageError> {
        charged_name_list(self.lease(), CfId::ReltypeRev, reservation)
    }

    /// Enumerate property-key names in their persisted dictionary order with full accounting.
    pub fn list_property_keys(
        &self,
        reservation: &mut Reservation,
    ) -> Result<Vec<String>, StorageError> {
        charged_name_list(self.lease(), CfId::PropkeyRev, reservation)
    }

    /// Project one index job and its dictionary names through this same snapshot.
    pub fn index_job_projection(
        &self,
        job_id: u32,
        reservation: &mut Reservation,
    ) -> Result<Option<IndexJobProjection>, StorageError> {
        let record: Option<JobRecord> = read::charged_record(
            self.lease(),
            CfId::IndexJobs,
            LogicalValue::U32(job_id),
            reservation,
            // The whole decoded record is kept (projected back out unchanged), so only its own
            // owned heap (the optional `error` string) is retained beyond the transient decode
            // charge -- computed from a borrow before `record` moves into the returned tuple.
            |record: JobRecord| {
                let retained = record.error.as_ref().map_or(0, |e| e.len());
                (record, retained)
            },
        )?;
        let Some(record) = record else {
            return Ok(None);
        };
        let label_name = self
            .charged_dict_name(DictKind::Label, record.label.get(), reservation)?
            .ok_or_else(|| {
                StorageError::Corrupt(format!(
                    "index job {job_id} references label {:?} with no dictionary name",
                    record.label
                ))
            })?;
        let property_name = self
            .charged_dict_name(DictKind::PropKey, record.prop.get(), reservation)?
            .ok_or_else(|| {
                StorageError::Corrupt(format!(
                    "index job {job_id} references property key {:?} with no dictionary name",
                    record.prop
                ))
            })?;
        Ok(Some(IndexJobProjection {
            record,
            label_name,
            property_name,
        }))
    }
}

impl IndexReadProduct for SnapshotRead {
    type LabelCursor<'read> = LabelCursor;
    type PropIndexCursor<'read> = PropIndexCursor;

    fn label_cursor_from(
        &self,
        label: u32,
        first: u64,
        governor: Option<&MemoryGovernor>,
    ) -> Result<LabelCursor, StorageError> {
        snapshot_label_cursor(self.lease(), label, first..=u64::MAX, governor)
    }

    fn index_definition(
        &self,
        label: u32,
        prop: u32,
    ) -> Result<Option<(IndexId, Generation)>, StorageError> {
        read::index_definition(self.lease(), label, prop)
    }

    fn index_catalog(
        &self,
        index_id: u32,
        generation: u32,
    ) -> Result<Option<CatalogRow>, StorageError> {
        read::index_catalog(self.lease(), index_id, generation)
    }

    fn index_entry_count(&self, index_id: u32, generation: u32) -> Result<u64, StorageError> {
        read::index_count(
            self.lease(),
            CfId::StatIndexEntryCount,
            index_id,
            generation,
        )
    }

    fn index_distinct_count(&self, index_id: u32, generation: u32) -> Result<u64, StorageError> {
        read::index_count(
            self.lease(),
            CfId::StatIndexDistinctCount,
            index_id,
            generation,
        )
    }

    fn index_value_count(
        &self,
        index_id: u32,
        generation: u32,
        order_key: &[u8],
    ) -> Result<Option<u64>, StorageError> {
        read::index_value_count(self.lease(), index_id, generation, order_key)
    }

    fn prop_index_cursor(
        &self,
        lo: std::ops::Bound<&[u8]>,
        hi: std::ops::Bound<&[u8]>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<PropIndexCursor, StorageError> {
        snapshot_prop_index_cursor(self.lease(), lo, hi, governor)
    }
}

impl IndexReadProduct for LocalRead<'_> {
    type LabelCursor<'read>
        = LocalLabelCursor<'read>
    where
        Self: 'read;
    type PropIndexCursor<'read>
        = LocalPropIndexCursor<'read>
    where
        Self: 'read;

    fn label_cursor_from(
        &self,
        label: u32,
        first: u64,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::LabelCursor<'_>, StorageError> {
        self.check_ingest_policy()?;
        local_label_cursor(self, label, first, governor)
    }

    fn index_definition(
        &self,
        label: u32,
        prop: u32,
    ) -> Result<Option<(IndexId, Generation)>, StorageError> {
        self.check_ingest_policy()?;
        read::index_definition(self.selected(), label, prop)
    }

    fn index_catalog(
        &self,
        index_id: u32,
        generation: u32,
    ) -> Result<Option<CatalogRow>, StorageError> {
        self.check_ingest_policy()?;
        read::index_catalog(self.selected(), index_id, generation)
    }

    fn index_entry_count(&self, index_id: u32, generation: u32) -> Result<u64, StorageError> {
        self.check_ingest_policy()?;
        read::index_count(
            self.selected(),
            CfId::StatIndexEntryCount,
            index_id,
            generation,
        )
    }

    fn index_distinct_count(&self, index_id: u32, generation: u32) -> Result<u64, StorageError> {
        self.check_ingest_policy()?;
        read::index_count(
            self.selected(),
            CfId::StatIndexDistinctCount,
            index_id,
            generation,
        )
    }

    fn index_value_count(
        &self,
        index_id: u32,
        generation: u32,
        order_key: &[u8],
    ) -> Result<Option<u64>, StorageError> {
        self.check_ingest_policy()?;
        read::index_value_count(self.selected(), index_id, generation, order_key)
    }

    fn prop_index_cursor(
        &self,
        lo: std::ops::Bound<&[u8]>,
        hi: std::ops::Bound<&[u8]>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::PropIndexCursor<'_>, StorageError> {
        self.check_ingest_policy()?;
        local_prop_index_cursor(self, lo, hi, governor)
    }
}

impl TopologyReadProduct for SnapshotRead {
    type AdjCursor<'read> = AdjCursor;

    fn shared_cursor(
        &self,
        share: &mut AdjShare,
        outgoing: bool,
        node: u64,
        ty: Option<u32>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<AdjCursor, StorageError> {
        // One charge for the iterator kept between sources, which the second source opens, and
        // one for the cursor, which the first takes and every later one goes on under.
        let kept = if share.charge.is_none() && share.iterator.used() {
            reserve_cursor(governor, NEIGHBOR_CURSOR_BYTES)?
        } else {
            None
        };
        let own = match share.cursor {
            None => reserve_cursor(governor, NEIGHBOR_CURSOR_BYTES)?,
            Some(_) => None,
        };
        let family = if outgoing { CfId::OutAdj } else { CfId::InAdj };
        let lo = tables::k_out(node, ty.unwrap_or(0), 0);
        let hi = tables::k_out(node, ty.unwrap_or(u32::MAX), u64::MAX);
        let cursor = self
            .lease()
            .traverse_shared(&share.iterator, family, &lo, &hi)?;
        share.charge = share.charge.take().or(kept);
        share.cursor = share.cursor.take().or(own);
        Ok(AdjCursor::stream(cursor, None, decode_adj_entry))
    }

    fn out_cursor(
        &self,
        node: u64,
        ty: Option<u32>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<AdjCursor, StorageError> {
        snapshot_adj_cursor(self.lease(), true, node, ty, governor)
    }

    fn in_cursor(
        &self,
        node: u64,
        ty: Option<u32>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<AdjCursor, StorageError> {
        snapshot_adj_cursor(self.lease(), false, node, ty, governor)
    }

    fn pair(
        &self,
        a: u64,
        b: u64,
        ty: Option<u32>,
        outgoing: bool,
    ) -> Result<Vec<(u64, u32)>, StorageError> {
        snapshot_pair(self.lease(), a, b, ty, outgoing)
    }

    fn pair_cursor(
        &self,
        a: u64,
        b: u64,
        ty: Option<u32>,
        outgoing: bool,
        governor: Option<&MemoryGovernor>,
    ) -> Result<AdjCursor, StorageError> {
        snapshot_pair_cursor(self.lease(), a, b, ty, outgoing, governor)
    }

    fn degree(&self, node: u64, dir: u8, ty: Option<u32>) -> Result<u64, StorageError> {
        snapshot_degree(self.lease(), node, dir, ty)
    }

    fn self_loop_degree(&self, node: u64, ty: Option<u32>) -> Result<u64, StorageError> {
        snapshot_self_loop_degree(self.lease(), node, ty)
    }
}

impl TopologyReadProduct for LocalRead<'_> {
    type AdjCursor<'read>
        = LocalAdjCursor<'read>
    where
        Self: 'read;

    fn out_cursor(
        &self,
        node: u64,
        ty: Option<u32>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::AdjCursor<'_>, StorageError> {
        self.check_ingest_policy()?;
        local_adj_cursor(self, true, node, ty, governor)
    }

    fn in_cursor(
        &self,
        node: u64,
        ty: Option<u32>,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::AdjCursor<'_>, StorageError> {
        self.check_ingest_policy()?;
        local_adj_cursor(self, false, node, ty, governor)
    }

    fn pair(
        &self,
        a: u64,
        b: u64,
        ty: Option<u32>,
        outgoing: bool,
    ) -> Result<Vec<(u64, u32)>, StorageError> {
        self.check_ingest_policy()?;
        local_pair(self, a, b, ty, outgoing)
    }

    fn pair_cursor(
        &self,
        a: u64,
        b: u64,
        ty: Option<u32>,
        outgoing: bool,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::AdjCursor<'_>, StorageError> {
        self.check_ingest_policy()?;
        local_pair_cursor(self, a, b, ty, outgoing, governor)
    }

    fn degree(&self, node: u64, dir: u8, ty: Option<u32>) -> Result<u64, StorageError> {
        self.check_ingest_policy()?;
        local_degree(self, node, dir, ty)
    }

    fn self_loop_degree(&self, node: u64, ty: Option<u32>) -> Result<u64, StorageError> {
        self.check_ingest_policy()?;
        local_self_loop_degree(self, node, ty)
    }
}

impl TraversalScanProduct for SnapshotRead {
    type NodeCursor<'read> = NodeCursor;

    fn all_nodes_cursor(
        &self,
        governor: Option<&MemoryGovernor>,
    ) -> Result<NodeCursor, StorageError> {
        snapshot_all_nodes_cursor(self.lease(), TraversalBounds::UNBOUNDED, governor)
    }

    type ScanCursor<'read> = ScannedNodes<'read>;

    fn scan_cursor(
        &self,
        label: u32,
        governor: Option<&MemoryGovernor>,
    ) -> Result<ScannedNodes<'_>, StorageError> {
        self.scan_nodes(label, governor)
    }
}

impl TraversalScanProduct for LocalRead<'_> {
    type NodeCursor<'read>
        = LocalNodeCursor<'read>
    where
        Self: 'read;

    fn all_nodes_cursor(
        &self,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::NodeCursor<'_>, StorageError> {
        self.check_ingest_policy()?;
        local_all_nodes_cursor(self, governor)
    }

    type ScanCursor<'read>
        = LocalLabelCursor<'read>
    where
        Self: 'read;

    fn scan_cursor(
        &self,
        label: u32,
        governor: Option<&MemoryGovernor>,
    ) -> Result<Self::ScanCursor<'_>, StorageError> {
        self.label_cursor(label, governor)
    }
}

impl LocalTraversalReadProduct for LocalRead<'_> {
    fn node(&self, id: NodeId, db: DatabaseId) -> Result<Option<NodeSnapshot>, StorageError> {
        LocalRead::node(self, id, db)
    }

    fn edge(&self, id: EdgeId, db: DatabaseId) -> Result<Option<EdgeSnapshot>, StorageError> {
        LocalRead::edge(self, id, db)
    }
}

impl QueryReadProduct for SnapshotRead {
    fn reads_one_snapshot(&self) -> bool {
        true
    }

    fn as_snapshot(&self) -> Option<&SnapshotRead> {
        Some(self)
    }

    fn node(&self, id: NodeId, db: DatabaseId) -> Result<Option<NodeSnapshot>, StorageError> {
        SnapshotRead::node(self, id, db)
    }

    fn edge(&self, id: EdgeId, db: DatabaseId) -> Result<Option<EdgeSnapshot>, StorageError> {
        SnapshotRead::edge(self, id, db)
    }

    fn forget_records(&self) {
        SnapshotRead::forget_records(self);
    }

    fn scan_ended(&self) {
        SnapshotRead::scan_ended(self);
    }

    fn node_has_label(&self, id: NodeId, label: LabelId) -> Result<Option<bool>, StorageError> {
        read::read_node_has_label(&self.records(), id, label)
    }

    fn node_property(
        &self,
        id: NodeId,
        key: PropKeyId,
    ) -> Result<Option<Option<Value>>, StorageError> {
        read::read_node_property(&self.records(), id, key)
    }

    fn edge_property(
        &self,
        id: EdgeId,
        key: PropKeyId,
    ) -> Result<Option<Option<Value>>, StorageError> {
        read::read_edge_property(&self.records(), id, key)
    }

    fn peek_node_extra_bytes(
        &self,
        id: NodeId,
        _db: DatabaseId,
    ) -> Result<Option<usize>, StorageError> {
        read::peek_node_extra_bytes(self.lease(), id)
    }

    fn peek_edge_extra_bytes(
        &self,
        id: EdgeId,
        _db: DatabaseId,
    ) -> Result<Option<usize>, StorageError> {
        read::peek_edge_extra_bytes(self.lease(), id)
    }

    fn node_count(&self) -> Result<u64, StorageError> {
        SnapshotRead::node_count(self)
    }

    fn edge_count(&self) -> Result<u64, StorageError> {
        SnapshotRead::edge_count(self)
    }

    fn label_cardinality(&self, label: LabelId) -> Result<u64, StorageError> {
        SnapshotRead::label_cardinality(self, label)
    }

    fn reltype_count(&self, ty: RelTypeId) -> Result<u64, StorageError> {
        SnapshotRead::reltype_count(self, ty)
    }

    fn max_degree_upper_bound(&self) -> Result<u64, StorageError> {
        SnapshotRead::max_degree_upper_bound(self)
    }

    fn dict_id_raw(&self, kind: DictKind, name: &str) -> Result<Option<u32>, StorageError> {
        SnapshotRead::dict_id_raw(self, kind, name)
    }

    fn dict_name_raw(&self, kind: DictKind, id: u32) -> Result<Option<String>, StorageError> {
        SnapshotRead::dict_name_raw(self, kind, id)
    }
}

impl QueryReadProduct for LocalRead<'_> {
    fn node(&self, id: NodeId, db: DatabaseId) -> Result<Option<NodeSnapshot>, StorageError> {
        LocalRead::node(self, id, db)
    }

    fn edge(&self, id: EdgeId, db: DatabaseId) -> Result<Option<EdgeSnapshot>, StorageError> {
        LocalRead::edge(self, id, db)
    }

    fn forget_records(&self) {}

    fn scan_ended(&self) {}

    fn node_has_label(&self, id: NodeId, label: LabelId) -> Result<Option<bool>, StorageError> {
        self.check_ingest_policy()?;
        read::read_node_has_label(self.selected(), id, label)
    }

    fn node_property(
        &self,
        id: NodeId,
        key: PropKeyId,
    ) -> Result<Option<Option<Value>>, StorageError> {
        self.check_ingest_policy()?;
        read::read_node_property(self.selected(), id, key)
    }

    fn edge_property(
        &self,
        id: EdgeId,
        key: PropKeyId,
    ) -> Result<Option<Option<Value>>, StorageError> {
        self.check_ingest_policy()?;
        read::read_edge_property(self.selected(), id, key)
    }

    fn peek_node_extra_bytes(
        &self,
        id: NodeId,
        _db: DatabaseId,
    ) -> Result<Option<usize>, StorageError> {
        self.check_ingest_policy()?;
        read::peek_node_extra_bytes(self.selected(), id)
    }

    fn peek_edge_extra_bytes(
        &self,
        id: EdgeId,
        _db: DatabaseId,
    ) -> Result<Option<usize>, StorageError> {
        self.check_ingest_policy()?;
        read::peek_edge_extra_bytes(self.selected(), id)
    }

    fn node_count(&self) -> Result<u64, StorageError> {
        LocalRead::node_count(self)
    }

    fn edge_count(&self) -> Result<u64, StorageError> {
        LocalRead::edge_count(self)
    }

    fn label_cardinality(&self, label: LabelId) -> Result<u64, StorageError> {
        LocalRead::label_cardinality(self, label)
    }

    fn reltype_count(&self, ty: RelTypeId) -> Result<u64, StorageError> {
        LocalRead::reltype_count(self, ty)
    }

    fn max_degree_upper_bound(&self) -> Result<u64, StorageError> {
        self.check_ingest_policy()?;
        read::max_degree_upper_bound(self.selected())
    }

    fn dict_id_raw(&self, kind: DictKind, name: &str) -> Result<Option<u32>, StorageError> {
        LocalRead::dict_id_raw(self, kind, name)
    }

    fn dict_name_raw(&self, kind: DictKind, id: u32) -> Result<Option<String>, StorageError> {
        LocalRead::dict_name_raw(self, kind, id)
    }
}

fn snapshot_all_nodes_cursor(
    lease: &SnapshotLease,
    bounds: TraversalBounds<'_>,
    governor: Option<&MemoryGovernor>,
) -> Result<NodeCursor, StorageError> {
    let charge = reserve_cursor(governor, NEIGHBOR_CURSOR_BYTES)?;
    let cursor = lease.traverse(CfId::Nodes, bounds)?;
    Ok(NodeCursor::stream(cursor, charge))
}

fn local_all_nodes_cursor<'read>(
    read: &'read LocalRead<'_>,
    governor: Option<&MemoryGovernor>,
) -> Result<LocalNodeCursor<'read>, StorageError> {
    let charge = reserve_cursor(governor, NEIGHBOR_CURSOR_BYTES)?;
    let cursor = read
        .selected()
        .borrowing_traversal(CfId::Nodes, TraversalBounds::UNBOUNDED)?;
    Ok(LocalNodeCursor::new(cursor, charge))
}

fn snapshot_adj_cursor(
    lease: &SnapshotLease,
    outgoing: bool,
    node: u64,
    ty: Option<u32>,
    governor: Option<&MemoryGovernor>,
) -> Result<AdjCursor, StorageError> {
    let charge = reserve_cursor(governor, NEIGHBOR_CURSOR_BYTES)?;
    let family = if outgoing { CfId::OutAdj } else { CfId::InAdj };
    let lo = tables::k_out(node, ty.unwrap_or(0), 0);
    let hi = tables::k_out(node, ty.unwrap_or(u32::MAX), u64::MAX);
    let cursor = lease.traverse(
        family,
        TraversalBounds {
            start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
            end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
        },
    )?;
    Ok(AdjCursor::stream(cursor, charge, decode_adj_entry))
}

fn local_adj_cursor<'read>(
    read: &'read LocalRead<'_>,
    outgoing: bool,
    node: u64,
    ty: Option<u32>,
    governor: Option<&MemoryGovernor>,
) -> Result<LocalAdjCursor<'read>, StorageError> {
    let charge = reserve_cursor(governor, NEIGHBOR_CURSOR_BYTES)?;
    let family = if outgoing { CfId::OutAdj } else { CfId::InAdj };
    let lo = tables::k_out(node, ty.unwrap_or(0), 0);
    let hi = tables::k_out(node, ty.unwrap_or(u32::MAX), u64::MAX);
    let cursor = read.selected().borrowing_traversal(
        family,
        TraversalBounds {
            start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
            end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
        },
    )?;
    Ok(LocalAdjCursor::new(cursor, charge, decode_adj_entry))
}

fn pair_bounds(a: u64, b: u64, ty: Option<u32>) -> ([u8; 28], [u8; 28]) {
    (
        tables::k_pair(a, b, ty.unwrap_or(0), 0),
        tables::k_pair(a, b, ty.unwrap_or(u32::MAX), u64::MAX),
    )
}

/// An `OutPair` key is `(src, dst, type, edge)`; an outgoing lookup's other end is `dst`.
fn decode_outgoing_pair_entry(entry: TraversalEntry<'_>) -> Result<(u64, u64, u32), StorageError> {
    let kb: &[u8; 28] = fixed_key(CfId::OutPair, entry.key())?;
    let other = u64::from_be_bytes(kb[8..16].try_into().unwrap());
    let ty = u32::from_be_bytes(kb[16..20].try_into().unwrap());
    let edge = u64::from_be_bytes(kb[20..28].try_into().unwrap());
    Ok((edge, other, ty))
}

/// An incoming lookup scans `(b, a)`, so its other end is `src`.
fn decode_incoming_pair_entry(entry: TraversalEntry<'_>) -> Result<(u64, u64, u32), StorageError> {
    let kb: &[u8; 28] = fixed_key(CfId::OutPair, entry.key())?;
    let other = u64::from_be_bytes(kb[0..8].try_into().unwrap());
    let ty = u32::from_be_bytes(kb[16..20].try_into().unwrap());
    let edge = u64::from_be_bytes(kb[20..28].try_into().unwrap());
    Ok((edge, other, ty))
}

fn snapshot_pair_cursor(
    lease: &SnapshotLease,
    a: u64,
    b: u64,
    ty: Option<u32>,
    outgoing: bool,
    governor: Option<&MemoryGovernor>,
) -> Result<AdjCursor, StorageError> {
    let charge = reserve_cursor(governor, NEIGHBOR_CURSOR_BYTES)?;
    let (src, dst, decode): (_, _, AdjDecoder) = if outgoing {
        (a, b, decode_outgoing_pair_entry)
    } else {
        (b, a, decode_incoming_pair_entry)
    };
    let (lo, hi) = pair_bounds(src, dst, ty);
    let cursor = lease.traverse(
        CfId::OutPair,
        TraversalBounds {
            start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
            end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
        },
    )?;
    Ok(AdjCursor::stream(cursor, charge, decode))
}

fn local_pair_cursor<'read>(
    read: &'read LocalRead<'_>,
    a: u64,
    b: u64,
    ty: Option<u32>,
    outgoing: bool,
    governor: Option<&MemoryGovernor>,
) -> Result<LocalAdjCursor<'read>, StorageError> {
    let charge = reserve_cursor(governor, NEIGHBOR_CURSOR_BYTES)?;
    let (src, dst, decode): (_, _, AdjDecoder) = if outgoing {
        (a, b, decode_outgoing_pair_entry)
    } else {
        (b, a, decode_incoming_pair_entry)
    };
    let (lo, hi) = pair_bounds(src, dst, ty);
    let cursor = read.selected().borrowing_traversal(
        CfId::OutPair,
        TraversalBounds {
            start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
            end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
        },
    )?;
    Ok(LocalAdjCursor::new(cursor, charge, decode))
}

fn decode_pair_entry(entry: TraversalEntry<'_>) -> Result<(u64, u32), StorageError> {
    let kb: &[u8; 28] = fixed_key(CfId::OutPair, entry.key())?;
    let ty = u32::from_be_bytes(kb[16..20].try_into().unwrap());
    let edge = u64::from_be_bytes(kb[20..28].try_into().unwrap());
    Ok((edge, ty))
}

/// A stored key of a fixed-width family, checked against that family's key codec so a short or long
/// persisted key is a typed error instead of an out-of-range slice.
pub(crate) fn fixed_key<const N: usize>(
    family: CfId,
    key: &[u8],
) -> Result<&[u8; N], StorageError> {
    match family
        .descriptor()
        .key
        .decode(key)
        .map_err(|error| StorageError::Codec(format!("{error:?}")))?
    {
        DecodedValue::Bytes(bytes) => <&[u8; N]>::try_from(bytes).map_err(|_| {
            StorageError::Codec(format!("{family:?} key codec returned an invalid width"))
        }),
        _ => Err(StorageError::Codec(format!(
            "{family:?} key codec returned another logical kind"
        ))),
    }
}

/// Decode one `Degree`/`SelfLoopDegree` traversal entry's `u64` counter value (both families share
/// the same big-endian `u64` value shape).
fn decode_counter_value(entry: &TraversalEntry<'_>) -> Result<u64, StorageError> {
    let bytes: [u8; 8] = entry
        .value()
        .try_into()
        .map_err(|_| StorageError::Codec("counter family decoded a non-u64 value".to_string()))?;
    Ok(u64::from_be_bytes(bytes))
}

fn decode_degree_entry(entry: TraversalEntry<'_>) -> Result<u64, StorageError> {
    fixed_key::<13>(CfId::Degree, entry.key())?;
    decode_counter_value(&entry)
}

fn decode_self_loop_degree_entry(entry: TraversalEntry<'_>) -> Result<u64, StorageError> {
    fixed_key::<12>(CfId::SelfLoopDegree, entry.key())?;
    decode_counter_value(&entry)
}

fn snapshot_pair(
    lease: &SnapshotLease,
    a: u64,
    b: u64,
    ty: Option<u32>,
    outgoing: bool,
) -> Result<Vec<(u64, u32)>, StorageError> {
    let (src, dst) = if outgoing { (a, b) } else { (b, a) };
    let (lo, hi) = pair_bounds(src, dst, ty);
    let mut cursor = lease.traverse(
        CfId::OutPair,
        TraversalBounds {
            start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
            end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
        },
    )?;
    let mut out = Vec::new();
    while let Some(entry) = cursor.next_entry()? {
        out.push(decode_pair_entry(entry)?);
    }
    Ok(out)
}

fn local_pair(
    read: &LocalRead<'_>,
    a: u64,
    b: u64,
    ty: Option<u32>,
    outgoing: bool,
) -> Result<Vec<(u64, u32)>, StorageError> {
    let (src, dst) = if outgoing { (a, b) } else { (b, a) };
    let (lo, hi) = pair_bounds(src, dst, ty);
    let mut cursor = read.selected().borrowing_traversal(
        CfId::OutPair,
        TraversalBounds {
            start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
            end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
        },
    )?;
    let mut out = Vec::new();
    while let Some(pair) = cursor.next_decoded(decode_pair_entry)? {
        out.push(pair);
    }
    Ok(out)
}

fn snapshot_degree(
    lease: &SnapshotLease,
    node: u64,
    dir: u8,
    ty: Option<u32>,
) -> Result<u64, StorageError> {
    match ty {
        Some(ty2) => read::read_u64(
            lease,
            CfId::Degree,
            LogicalValue::Bytes(&tables::k_degree(node, dir, ty2)),
        ),
        None => {
            let lo = tables::k_degree(node, dir, 0);
            let hi = tables::k_degree(node, dir, u32::MAX);
            let mut cursor = lease.traverse(
                CfId::Degree,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
                    end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
                },
            )?;
            let mut sum = 0u64;
            while let Some(entry) = cursor.next_entry()? {
                sum = sum
                    .checked_add(decode_degree_entry(entry)?)
                    .ok_or(StorageError::CounterOverflow("degree_sum"))?;
            }
            Ok(sum)
        }
    }
}

fn local_degree(
    read: &LocalRead<'_>,
    node: u64,
    dir: u8,
    ty: Option<u32>,
) -> Result<u64, StorageError> {
    match ty {
        Some(ty2) => read::read_u64(
            read.selected(),
            CfId::Degree,
            LogicalValue::Bytes(&tables::k_degree(node, dir, ty2)),
        ),
        None => {
            let lo = tables::k_degree(node, dir, 0);
            let hi = tables::k_degree(node, dir, u32::MAX);
            let mut cursor = read.selected().borrowing_traversal(
                CfId::Degree,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
                    end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
                },
            )?;
            let mut sum = 0u64;
            while let Some(value) = cursor.next_decoded(decode_degree_entry)? {
                sum = sum
                    .checked_add(value)
                    .ok_or(StorageError::CounterOverflow("degree_sum"))?;
            }
            Ok(sum)
        }
    }
}

fn snapshot_self_loop_degree(
    lease: &SnapshotLease,
    node: u64,
    ty: Option<u32>,
) -> Result<u64, StorageError> {
    match ty {
        Some(ty2) => read::read_u64(
            lease,
            CfId::SelfLoopDegree,
            LogicalValue::Bytes(&tables::k_node_ty(node, ty2)),
        ),
        None => {
            let lo = tables::k_node_ty(node, 0);
            let hi = tables::k_node_ty(node, u32::MAX);
            let mut cursor = lease.traverse(
                CfId::SelfLoopDegree,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
                    end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
                },
            )?;
            let mut sum = 0u64;
            while let Some(entry) = cursor.next_entry()? {
                sum = sum
                    .checked_add(decode_self_loop_degree_entry(entry)?)
                    .ok_or(StorageError::CounterOverflow("self_loop_sum"))?;
            }
            Ok(sum)
        }
    }
}

fn local_self_loop_degree(
    read: &LocalRead<'_>,
    node: u64,
    ty: Option<u32>,
) -> Result<u64, StorageError> {
    match ty {
        Some(ty2) => read::read_u64(
            read.selected(),
            CfId::SelfLoopDegree,
            LogicalValue::Bytes(&tables::k_node_ty(node, ty2)),
        ),
        None => {
            let lo = tables::k_node_ty(node, 0);
            let hi = tables::k_node_ty(node, u32::MAX);
            let mut cursor = read.selected().borrowing_traversal(
                CfId::SelfLoopDegree,
                TraversalBounds {
                    start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
                    end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
                },
            )?;
            let mut sum = 0u64;
            while let Some(value) = cursor.next_decoded(decode_self_loop_degree_entry)? {
                sum = sum
                    .checked_add(value)
                    .ok_or(StorageError::CounterOverflow("self_loop_sum"))?;
            }
            Ok(sum)
        }
    }
}

fn snapshot_label_cursor(
    lease: &SnapshotLease,
    label: u32,
    ids: std::ops::RangeInclusive<u64>,
    governor: Option<&MemoryGovernor>,
) -> Result<LabelCursor, StorageError> {
    let charge = reserve_cursor(governor, NEIGHBOR_CURSOR_BYTES)?;
    let lo = tables::k_label(label, *ids.start());
    let hi = tables::k_label(label, *ids.end());
    // An exhausted range still has its endpoints.
    let end = if ids.is_empty() {
        TraversalBound::Excluded(LogicalValue::Bytes(&lo))
    } else {
        TraversalBound::Included(LogicalValue::Bytes(&hi))
    };
    let cursor = lease.traverse(
        CfId::LabelIndex,
        TraversalBounds {
            start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
            end,
        },
    )?;
    Ok(LabelCursor::stream(cursor, charge))
}

fn local_label_cursor<'read>(
    read: &'read LocalRead<'_>,
    label: u32,
    first: u64,
    governor: Option<&MemoryGovernor>,
) -> Result<LocalLabelCursor<'read>, StorageError> {
    let charge = reserve_cursor(governor, NEIGHBOR_CURSOR_BYTES)?;
    let lo = tables::k_label(label, first);
    let hi = tables::k_label(label, u64::MAX);
    let cursor = read.selected().borrowing_traversal(
        CfId::LabelIndex,
        TraversalBounds {
            start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
            end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
        },
    )?;
    Ok(LocalLabelCursor::new(cursor, charge))
}

fn snapshot_prop_index_cursor(
    lease: &SnapshotLease,
    lo: std::ops::Bound<&[u8]>,
    hi: std::ops::Bound<&[u8]>,
    governor: Option<&MemoryGovernor>,
) -> Result<PropIndexCursor, StorageError> {
    let charge = reserve_endpoint_cursor(governor, lo, hi)?;
    let cursor = lease.traverse(
        CfId::PropIndex,
        TraversalBounds {
            start: traversal_bound(lo),
            end: traversal_bound(hi),
        },
    )?;
    Ok(PropIndexCursor::stream(cursor, charge))
}

fn traversal_bound(bound: std::ops::Bound<&[u8]>) -> TraversalBound<'_> {
    match bound {
        std::ops::Bound::Included(value) => TraversalBound::Included(LogicalValue::Bytes(value)),
        std::ops::Bound::Excluded(value) => TraversalBound::Excluded(LogicalValue::Bytes(value)),
        std::ops::Bound::Unbounded => TraversalBound::Unbounded,
    }
}

fn local_prop_index_cursor<'read>(
    read: &'read LocalRead<'_>,
    lo: std::ops::Bound<&[u8]>,
    hi: std::ops::Bound<&[u8]>,
    governor: Option<&MemoryGovernor>,
) -> Result<LocalPropIndexCursor<'read>, StorageError> {
    let charge = reserve_endpoint_cursor(governor, lo, hi)?;
    let cursor = read.selected().borrowing_traversal(
        CfId::PropIndex,
        TraversalBounds {
            start: traversal_bound(lo),
            end: traversal_bound(hi),
        },
    )?;
    Ok(LocalPropIndexCursor::new(cursor, charge))
}

fn snapshot_out_raw(
    lease: &SnapshotLease,
    node: u64,
    ty: Option<u32>,
) -> Result<Vec<(u64, u64, u32)>, StorageError> {
    let lo = tables::k_out(node, ty.unwrap_or(0), 0);
    let hi = tables::k_out(node, ty.unwrap_or(u32::MAX), u64::MAX);
    let family = CfId::OutAdj;
    let mut cursor = lease.traverse(
        family,
        TraversalBounds {
            start: TraversalBound::Included(LogicalValue::Bytes(&lo)),
            end: TraversalBound::Included(LogicalValue::Bytes(&hi)),
        },
    )?;
    let descriptor = family.descriptor();
    let mut out = Vec::new();
    while let Some(entry) = cursor.next_entry()? {
        let key = match descriptor
            .key
            .decode(entry.key())
            .map_err(|error| StorageError::Codec(format!("{error:?}")))?
        {
            DecodedValue::Bytes(bytes) => <&[u8; 20]>::try_from(bytes).map_err(|_| {
                StorageError::Codec("OutAdj key codec returned an invalid width".to_owned())
            })?,
            _ => {
                return Err(StorageError::Codec(
                    "OutAdj key codec returned another logical kind".to_owned(),
                ));
            }
        };
        let neighbor = match descriptor
            .value
            .decode(entry.value())
            .map_err(|error| StorageError::Codec(format!("{error:?}")))?
        {
            DecodedValue::U64(value) => value,
            _ => {
                return Err(StorageError::Codec(
                    "OutAdj value codec returned another logical kind".to_owned(),
                ));
            }
        };
        let (edge_type, edge) = tables::split_out(key);
        out.push((edge, neighbor, edge_type));
    }
    Ok(out)
}

/// Fixed per-open-cursor governor charge. An owned snapshot cursor holds it until its traversal
/// finishes (exhaustion or first error) or the cursor drops, so a finished snapshot wrapper that is
/// still alive holds no charge. A transaction-local cursor wrapper holds it until the wrapper
/// drops, even after its traversal is exhausted. A property-index cursor adds the bytes of the
/// endpoints it copies and owns, one more for an included upper one (see [`charge_for`]). Native block-cache pages are not part of it:
/// they are charged to the engine's shared cache, which the fixed store reservation covers.
const NEIGHBOR_CURSOR_BYTES: usize = 4096;

/// The payload length of one endpoint: only `Included` and `Excluded` bounds are copied.
fn endpoint_len(bound: std::ops::Bound<&[u8]>) -> usize {
    match bound {
        std::ops::Bound::Included(value) | std::ops::Bound::Excluded(value) => value.len(),
        std::ops::Bound::Unbounded => 0,
    }
}

/// The governor charge for one cursor owning endpoints of the given lengths: the fixed charge plus
/// both lengths, each addition checked. An unrepresentable charge is a typed refusal, so a governor
/// with a huge ceiling is never handed a wrapped or clamped figure.
fn charge_for(
    lo_len: usize,
    hi_len: usize,
    governor: &MemoryGovernor,
) -> Result<usize, StorageError> {
    lo_len
        .checked_add(hi_len)
        .and_then(|endpoints| endpoints.checked_add(NEIGHBOR_CURSOR_BYTES))
        .ok_or_else(|| {
            StorageError::Resource(grax_core::ResourceLimit {
                owner: MemoryOwner::Query,
                requested: usize::MAX,
                in_use: governor.in_use(),
                cap: governor.cap(),
            })
        })
}

/// Reserves the charge of a cursor over `lo`..`hi` before anything is copied or opened. With no
/// governor nothing is computed.
fn reserve_endpoint_cursor(
    governor: Option<&MemoryGovernor>,
    lo: std::ops::Bound<&[u8]>,
    hi: std::ops::Bound<&[u8]>,
) -> Result<Option<Reservation>, StorageError> {
    match governor {
        Some(g) => {
            // The engine's bound for an included end is that end and one more byte.
            let widened = usize::from(matches!(hi, std::ops::Bound::Included(_)));
            let bytes = charge_for(endpoint_len(lo), endpoint_len(hi) + widened, g)?;
            reserve_cursor(governor, bytes)
        }
        None => Ok(None),
    }
}

fn reserve_cursor(
    governor: Option<&MemoryGovernor>,
    bytes: usize,
) -> Result<Option<Reservation>, StorageError> {
    match governor {
        Some(g) => Ok(Some(g.try_reserve(MemoryOwner::Query, bytes)?)),
        None => Ok(None),
    }
}

/// The transaction-local counterpart. It keeps its reservation until the wrapper is dropped, even
/// after exhaustion or an error: release at a terminal result belongs to the owned snapshot cursors.
struct LocalCursorCore<'txn> {
    cursor: Option<SelectedLocalTraversal<'txn>>,
    _charge: Option<Reservation>,
}

impl<'txn> LocalCursorCore<'txn> {
    fn new(cursor: SelectedLocalTraversal<'txn>, charge: Option<Reservation>) -> Self {
        Self {
            cursor: Some(cursor),
            _charge: charge,
        }
    }

    fn next<T>(
        &mut self,
        decode: impl FnOnce(TraversalEntry<'_>) -> Result<T, StorageError>,
    ) -> Option<Result<T, StorageError>> {
        let result = self.cursor.as_mut()?.next_decoded(decode);
        match result {
            Ok(Some(value)) => Some(Ok(value)),
            Ok(None) => {
                self.cursor = None;
                None
            }
            Err(error) => {
                self.cursor = None;
                Some(Err(error))
            }
        }
    }
}

/// What an expansion keeps from one source to the next, for one direction: an iterator and the
/// charges. Dropping it lets all of it go.
#[derive(Default)]
pub struct AdjShare {
    iterator: kv::owner::SharedIterator,
    /// For the kept iterator.
    charge: Option<Reservation>,
    /// For the source's cursor, taken once and not again for each source.
    cursor: Option<Reservation>,
}

/// How an adjacency-shaped cursor reads one entry of its family into `(edge, other, type)`.
type AdjDecoder = fn(TraversalEntry<'_>) -> Result<(u64, u64, u32), StorageError>;

/// A transaction-local streaming adjacency cursor tied to one live write product.
pub struct LocalAdjCursor<'txn> {
    core: LocalCursorCore<'txn>,
    decode: AdjDecoder,
}

impl<'txn> LocalAdjCursor<'txn> {
    fn new(
        cursor: SelectedLocalTraversal<'txn>,
        charge: Option<Reservation>,
        decode: AdjDecoder,
    ) -> Self {
        Self {
            core: LocalCursorCore::new(cursor, charge),
            decode,
        }
    }
}

impl Iterator for LocalAdjCursor<'_> {
    type Item = Result<(u64, u64, u32), StorageError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.core.next(self.decode)
    }
}

/// A transaction-local streaming label cursor tied to one live write product.
pub struct LocalLabelCursor<'txn>(LocalCursorCore<'txn>);

impl<'txn> LocalLabelCursor<'txn> {
    fn new(cursor: SelectedLocalTraversal<'txn>, charge: Option<Reservation>) -> Self {
        Self(LocalCursorCore::new(cursor, charge))
    }
}

impl Iterator for LocalLabelCursor<'_> {
    type Item = Result<u64, StorageError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next(decode_label_entry)
    }
}

/// A transaction-local streaming property-index cursor tied to one live write product.
pub struct LocalPropIndexCursor<'txn>(LocalCursorCore<'txn>);

impl<'txn> LocalPropIndexCursor<'txn> {
    fn new(cursor: SelectedLocalTraversal<'txn>, charge: Option<Reservation>) -> Self {
        Self(LocalCursorCore::new(cursor, charge))
    }
}

impl Iterator for LocalPropIndexCursor<'_> {
    type Item = Result<u64, StorageError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next(decode_prop_index_entry)
    }
}

/// A transaction-local streaming node cursor tied to one live write product.
pub struct LocalNodeCursor<'txn>(LocalCursorCore<'txn>);

impl<'txn> LocalNodeCursor<'txn> {
    fn new(cursor: SelectedLocalTraversal<'txn>, charge: Option<Reservation>) -> Self {
        Self(LocalCursorCore::new(cursor, charge))
    }
}

impl Iterator for LocalNodeCursor<'_> {
    type Item = Result<u64, StorageError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next(decode_node_entry)
    }
}

/// The owned traversal and governor charge behind one public snapshot cursor. Both are given up
/// when the cursor is exhausted or returns its first error, the traversal first, so a finished
/// cursor that is still held pins nothing and holds no charge.
struct OwnedCursorCore {
    cursor: Option<Box<SelectedOwnedTraversal>>,
    charge: Option<Reservation>,
}

impl OwnedCursorCore {
    fn new(cursor: SelectedOwnedTraversal, charge: Option<Reservation>) -> Self {
        Self {
            cursor: Some(Box::new(cursor)),
            charge,
        }
    }

    fn next<T>(
        &mut self,
        decode: impl FnOnce(TraversalEntry<'_>) -> Result<T, StorageError>,
    ) -> Option<Result<T, StorageError>> {
        let item = self
            .cursor
            .as_mut()?
            .next_entry()
            .transpose()
            .map(|result| result.and_then(decode));
        if !matches!(item, Some(Ok(_))) {
            self.cursor = None;
            self.charge = None;
        }
        item
    }
}

/// A streaming cursor over a node's base-adjacency entries, or the pair entries joining two nodes,
/// yielding `(edge, other, type)`. On a
/// snapshot backing it is a live owned selected-engine range (no full materialization on the
/// traversal hot path). Transaction-local products use the distinct lifetime-bound
/// [`LocalAdjCursor`].
///
/// **Opaque + pinned.** The snapshot backing owns the compile-time-selected neutral traversal,
/// whose private adapter retains its range and a share of the source snapshot's pin until the
/// traversal reaches its own terminal result (exhaustion or its first engine or range error) or
/// drops. The one registry slot therefore remains occupied while that traversal is unfinished, even
/// after its source product drops. When the cursor is exhausted, polling it again returns `None` and
/// it has already given up its traversal and any governor reservation, so a finished cursor that is
/// still held pins nothing. The first error, an engine failure or an entry that fails to decode, is
/// returned once and finishes the cursor the same way: nothing further is yielded and the same things
/// are released. An early drop releases them too. `std::mem::forget` on a cursor while its
/// underlying traversal is unfinished leaks the traversal and the reservation together and leaves
/// the slot occupied forever (fail **closed**).
pub struct AdjCursor {
    inner: OwnedCursorCore,
    decode: AdjDecoder,
}

impl AdjCursor {
    fn stream(
        cursor: SelectedOwnedTraversal,
        charge: Option<Reservation>,
        decode: AdjDecoder,
    ) -> Self {
        AdjCursor {
            inner: OwnedCursorCore::new(cursor, charge),
            decode,
        }
    }
}

impl Iterator for AdjCursor {
    /// `(edge, other, type)` — `other` is `dst` for an outgoing cursor, `src` for an incoming one.
    type Item = Result<(u64, u64, u32), StorageError>;
    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next(self.decode)
    }
}

/// A streaming cursor over `label_index`'s prefix range for one label, yielding node ids. Opaque
/// (private backing) and pin-sharing — see [`AdjCursor`].
pub struct LabelCursor {
    inner: OwnedCursorCore,
}

impl LabelCursor {
    fn stream(cursor: SelectedOwnedTraversal, charge: Option<Reservation>) -> Self {
        LabelCursor {
            inner: OwnedCursorCore::new(cursor, charge),
        }
    }
}

impl Iterator for LabelCursor {
    type Item = Result<u64, StorageError>;
    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next(decode_label_entry)
    }
}

/// A streaming cursor over an explicit `prop_index` byte range, yielding node ids. Opaque (private
/// backing) and pin-sharing — see [`AdjCursor`].
pub struct PropIndexCursor {
    inner: OwnedCursorCore,
}

impl PropIndexCursor {
    fn stream(cursor: SelectedOwnedTraversal, charge: Option<Reservation>) -> Self {
        PropIndexCursor {
            inner: OwnedCursorCore::new(cursor, charge),
        }
    }
}

impl Iterator for PropIndexCursor {
    type Item = Result<u64, StorageError>;
    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next(decode_prop_index_entry)
    }
}

/// A streaming full-table cursor over the `nodes` table's keys — see
/// [`TraversalScanProduct::all_nodes_cursor`].
/// Opaque (private backing) and pin-sharing — see [`AdjCursor`].
pub struct NodeCursor {
    inner: OwnedCursorCore,
}

impl NodeCursor {
    fn stream(cursor: SelectedOwnedTraversal, charge: Option<Reservation>) -> Self {
        NodeCursor {
            inner: OwnedCursorCore::new(cursor, charge),
        }
    }
}

impl Iterator for NodeCursor {
    type Item = Result<u64, StorageError>;
    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next(decode_node_entry)
    }
}

fn decode_adj_entry(entry: TraversalEntry<'_>) -> Result<(u64, u64, u32), StorageError> {
    let descriptor = CfId::OutAdj.descriptor();
    let key = match descriptor
        .key
        .decode(entry.key())
        .map_err(|error| StorageError::Codec(format!("{error:?}")))?
    {
        DecodedValue::Bytes(bytes) => <&[u8; 20]>::try_from(bytes).map_err(|_| {
            StorageError::Codec("adjacency key codec returned an invalid width".to_owned())
        })?,
        _ => {
            return Err(StorageError::Codec(
                "adjacency key codec returned another logical kind".to_owned(),
            ));
        }
    };
    let other = match descriptor
        .value
        .decode(entry.value())
        .map_err(|error| StorageError::Codec(format!("{error:?}")))?
    {
        DecodedValue::U64(value) => value,
        _ => {
            return Err(StorageError::Codec(
                "adjacency value codec returned another logical kind".to_owned(),
            ));
        }
    };
    let (ty, edge) = tables::split_out(key);
    Ok((edge, other, ty))
}

fn decode_label_entry(entry: TraversalEntry<'_>) -> Result<u64, StorageError> {
    match CfId::LabelIndex
        .descriptor()
        .key
        .decode(entry.key())
        .map_err(|error| StorageError::Codec(format!("{error:?}")))?
    {
        DecodedValue::Bytes(bytes) => <&[u8; 12]>::try_from(bytes)
            .map(tables::split_label)
            .map_err(|_| {
                StorageError::Codec("label key codec returned an invalid width".to_owned())
            }),
        _ => Err(StorageError::Codec(
            "label key codec returned another logical kind".to_owned(),
        )),
    }
}

fn decode_node_entry(entry: TraversalEntry<'_>) -> Result<u64, StorageError> {
    match CfId::Nodes
        .descriptor()
        .key
        .decode(entry.key())
        .map_err(|error| StorageError::Codec(format!("{error:?}")))?
    {
        DecodedValue::U64(value) => Ok(value),
        _ => Err(StorageError::Codec(
            "node key codec returned another logical kind".to_owned(),
        )),
    }
}

fn decode_prop_index_entry(entry: TraversalEntry<'_>) -> Result<u64, StorageError> {
    match CfId::PropIndex
        .descriptor()
        .key
        .decode(entry.key())
        .map_err(|error| StorageError::Codec(format!("{error:?}")))?
    {
        DecodedValue::Bytes(bytes) => tables::try_split_prop_index_node(bytes).ok_or_else(|| {
            StorageError::Codec("property-index key shorter than its fixed parts".to_owned())
        }),
        _ => Err(StorageError::Codec(
            "property-index key codec returned another logical kind".to_owned(),
        )),
    }
}

/// A transient `(label, prop) -> (index_id, generation)` quad collected from `index_by_definition`
/// (Phase 5 Slice 18.2) — fixed-size, no heap.
struct IndexDef {
    label: u32,
    prop: u32,
    index_id: u32,
    generation: u32,
}

/// CHARGED collection of every CURRENT `index_by_definition` mapping in ascending key order (Phase 5
/// Slice 18.2): the key is `[label BE][prop BE]`, so the raw range is ascending `(label, prop)`; the
/// value is `k_gen(index_id, generation)`.
///
/// Reserve-before-grow (A9): the entry COUNT is preflighted via the neutral
/// [`SnapshotTraversal::entry_count`] and the COMPLETE backing capacity
/// (`count * size_of::<IndexDef>()`) is charged BEFORE the `Vec` is allocated with exactly that
/// capacity — so the charge equals the real allocation and `Vec::push` never doubles capacity
/// beyond what was accounted.
fn collect_index_defs(
    lease: &SnapshotLease,
    res: &mut Reservation,
) -> Result<Vec<IndexDef>, StorageError> {
    let count = lease.entry_count(CfId::IndexByDefinition)? as usize;
    res.try_grow(count.saturating_mul(std::mem::size_of::<IndexDef>()))?;
    let mut out = Vec::with_capacity(count);
    let mut cursor = lease.traverse(CfId::IndexByDefinition, TraversalBounds::UNBOUNDED)?;
    while let Some(entry) = cursor.next_entry()? {
        let key: &[u8; 8] = fixed_key(CfId::IndexByDefinition, entry.key())?;
        let label = u32::from_be_bytes(key[0..4].try_into().unwrap());
        let prop = u32::from_be_bytes(key[4..8].try_into().unwrap());
        let value: &[u8; 8] = entry
            .value()
            .try_into()
            .map_err(|_| StorageError::Codec("index_by_definition value not 8 bytes".to_owned()))?;
        let (index_id, generation) = tables::split_gen(value);
        out.push(IndexDef {
            label,
            prop,
            index_id,
            generation,
        });
    }
    Ok(out)
}

/// A CHARGED enumeration of every reverse-dictionary name in ascending id order (Phase 5 Slice
/// 18.2, converted Phase R Slice 5 sub-slice 5a Story 4): the neutral traversal is ascending by the
/// `u32` id.
///
/// Reserve-before-grow (A9): the entry COUNT is preflighted via the neutral
/// [`SnapshotTraversal::entry_count`] and the COMPLETE `Vec` backing capacity
/// (`count * size_of::<String>()`) is charged BEFORE the `Vec` is allocated with exactly that
/// capacity (so no `push` doubling escapes accounting); THEN each name's own heap bytes are charged
/// BEFORE the `&str` page value is copied into an owned `String`.
fn charged_name_list(
    lease: &SnapshotLease,
    family: CfId,
    res: &mut Reservation,
) -> Result<Vec<String>, StorageError> {
    let count = lease.entry_count(family)? as usize;
    res.try_grow(count.saturating_mul(std::mem::size_of::<String>()))?;
    let mut out = Vec::with_capacity(count);
    let mut cursor = lease.traverse(family, TraversalBounds::UNBOUNDED)?;
    while let Some(entry) = cursor.next_entry()? {
        let name = std::str::from_utf8(entry.value())
            .map_err(|error| StorageError::Codec(error.to_string()))?;
        res.try_grow(name.len())?;
        out.push(name.to_owned());
    }
    Ok(out)
}

/// Dictionary lookups (label/reltype/propkey interning). The read side is product-parameterized in
/// P1; the trait lives here (ADR-023), not in `grax-core`. Fallible: `Ok(None)` means "no such
/// name/id"; `Err` is a genuine read failure (e.g. I/O) and must **not** be conflated with
/// not-found — callers must not treat a lookup error as an empty result.
pub trait Catalog {
    fn label_id(&self, name: &str) -> Result<Option<LabelId>, StorageError>;
    fn label_name(&self, id: LabelId) -> Result<Option<String>, StorageError>;
    fn reltype_id(&self, name: &str) -> Result<Option<RelTypeId>, StorageError>;
    fn reltype_name(&self, id: RelTypeId) -> Result<Option<String>, StorageError>;
    fn propkey_id(&self, name: &str) -> Result<Option<PropKeyId>, StorageError>;
    fn propkey_name(&self, id: PropKeyId) -> Result<Option<String>, StorageError>;
}

/// Planner-facing graph statistics (ADR-062 fixes *which* stats
/// exist, this trait fixes their *access shape*), mirroring [`Catalog`]'s "a trait grax-query
/// consumes generically, backed by an explicit-product implementation" pattern and `grax-index`'s
/// `PropIndex` (the `Index` impl behind `prop_seek`) — a borrowed read product, not owned — so a
/// planner that already holds one product can construct a [`StoreGraphStats`] over
/// `&that_view` without minting a second snapshot.
///
/// **Unlike [`Catalog`], "not found" collapses to `Ok(0)`/`Ok(0.0)`, not `Ok(None)`.** This is
/// deliberate, not an inconsistency: it exactly preserves the pre-existing semantics of
/// [`crate::Database::label_cardinality`]/`reltype_count`/`avg_degree`/`max_degree_upper_bound`
/// (a label nobody has yet has cardinality zero, not "unknown") — changing that return shape while
/// also changing the access product would conflate two unrelated changes in one slice.
pub trait GraphStats {
    /// Exact live node count, as of this view's snapshot — one of ADR-062's own exact counters
    /// (`M_NODE_COUNT`), missing from this trait since slice 8: that slice's tests only needed the
    /// other four, but slice 9 (seed selection) needs the all-nodes-scan
    /// cardinality tier, which is exactly this number.
    fn node_count(&self) -> Result<u64, StorageError>;
    fn label_cardinality(&self, label: LabelId) -> Result<u64, StorageError>;
    fn reltype_count(&self, ty: RelTypeId) -> Result<u64, StorageError>;
    /// `ty = None` averages total edges over nodes; `Some(ty)` averages that type's edges. `0.0`
    /// when there are no live nodes.
    fn avg_degree(&self, ty: Option<RelTypeId>) -> Result<f64, StorageError>;
    fn max_degree_upper_bound(&self) -> Result<u64, StorageError>;
    /// The relationships of `ty` (of every type if `None`) in the directions `dirs` (0 out, 1 in)
    /// held by up to `limit` nodes of `label`: their sum, and the number of nodes looked at.
    fn label_degrees(
        &self,
        label: LabelId,
        ty: Option<RelTypeId>,
        dirs: &[u8],
        limit: usize,
    ) -> Result<(u64, u64), StorageError>;
}

/// Record reads (node/edge records + properties). Uses concrete return types (no `Box<dyn>`); the
/// transactional GAT machinery + Mutation Coordinator are added in P1.
pub trait Storage {
    fn database_id(&self) -> DatabaseId;
    fn node(&self, id: NodeId) -> Result<Option<NodeSnapshot>, StorageError>;
    fn edge(&self, id: EdgeId) -> Result<Option<EdgeSnapshot>, StorageError>;
}
