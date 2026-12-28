//! `grax` — the in-process facade. Re-exports the public `grax-core` types, unifies per-crate errors
//! into [`Error`], and provides the structured [`log`] setup, plus the
//! `Database`/`Session`/`WriteTxn`/`ReadTxn`/`ResultSet` API: read queries, auto-commit writes,
//! explicit multi-statement write transactions, and explicit multi-statement read transactions over
//! one held snapshot — the latter also exposing the fluent P2 traversal builder via
//! [`ReadTxn::fluent`]. Configured bounded-write caps ([`WriteLimits`]) apply to every explicit
//! [`WriteTxn`] and auto-commit write. The cloneable [`Database`] facade owns one storage backend and
//! exactly one shared index scheduler.
#![forbid(unsafe_code)]

mod admin;
mod db;
mod fluent;
pub mod log;
mod producer;
mod result_set;
mod unwind_rows;

/// Governed, reservation-owning in-process administration projections (Phase 6 Slice 4a/4b): the
/// interned-dictionary snapshot returned by [`Database::schema`], the current logical index-catalog
/// listing returned by [`Database::indexes`], and one durable index job's full observed state
/// returned by [`Database::index_job`].
pub use admin::{AdminRead, IndexDescriptorView, IndexJobView, SchemaView};
/// The single shared auto-commit write drive (Phase 5 Slice 11a): run one already-parsed write
/// statement to completion against an ALREADY-OPEN storage [`grax_storage::WriteTxn`], consuming and
/// committing it, with opt-in cooperative cancellation/deadline. The in-process auto-commit write path
/// (`Session::run`) AND the future `grax-server` writer lane both funnel through this one function, so
/// there is a single below-server write execution/commit path (never a divergent second one). It never
/// opens or reacquires the write gate — the caller owns the transaction. Parse once and open the write
/// beforehand; this borrows the parsed statement and consumes the transaction.
pub use db::{
    drive_write_autocommit, drive_write_autocommit_with, drive_write_autocommit_with_entry,
    drive_write_autocommit_with_fallible_entry, drive_write_batch_member,
};
pub use db::{Database, DatabaseCapacity, DatabaseCloseError, ReadTxn, Session, WriteTxn};
/// The public lifecycle state of one durable index-DDL job (Phase 6 Slice 4b) — 6 variants
/// (`Building`/`Online`/`Failed`/`Cancelled`/`Dropping`/`Removed`), core-owned (not
/// `grax_storage`-owned like `IndexState`) and produced only through
/// `grax_query::job_state_to_public`. Re-exported so in-process callers of [`Database::index_job`]
/// never need a direct `grax_core` dependency just to match on [`IndexJobView::state`] — `grax-cli`
/// itself deliberately takes the direct `grax_core` dependency instead (see its own `Cargo.toml`),
/// per the sub-slice's own approved text, but that is a `grax-cli`-specific choice, not a
/// requirement this re-export imposes on other in-process consumers.
pub use grax_core::IndexJobState;
/// The **collected** (eager) tabular result of a query: one column name per `RETURN` item, plus
/// owned, snapshot-free [`ResultCell`] rows. Returned by the eager paths ([`Session::run`],
/// [`ReadTxn::run`], [`WriteTxn::run`], and [`ReadTxn::fluent`]). Renamed from `ResultSet` in Phase 5
/// Slice 08c, which repurposes the bare `ResultSet` name for the new channel-backed **streaming**
/// consumer handle ([`ResultSet`]).
pub use grax_query::ResultSet as CollectedResultSet;
/// The current logical index-catalog state (Phase 6 Slice 4a, Story 2) — 4 variants
/// (`Building`/`Online`/`Failed`/`Dropping`), distinct from `JobStatus`'s 6-variant job-history
/// lifecycle (sub-slice 4b). Re-exported so callers of [`Database::indexes`] never need a direct
/// `grax_storage` dependency just to match on [`IndexDescriptorView::state`].
pub use grax_storage::IndexState;
/// Whether a durable index job is a `CREATE INDEX` build or a `DROP INDEX` cleanup (Phase 6 Slice
/// 4b). Re-exported for the same reason as `IndexState`/`IndexJobState`.
pub use grax_storage::JobKind;
/// What [`Database::index_summary`] returns, and [`JobStatus`], which [`JobCounts`] is read by.
pub use grax_storage::{
    CleanupBacklog, GenerationCounts, IndexSummary, IndexSummaryUnavailable, JobCounts, JobStatus,
};
/// The limits, the report and the storage refusal of [`Database::close_with`].
pub use grax_storage::{CloseError, CloseLimits, CloseReport};
/// What [`Database::scheduler_failures`] returns.
pub use grax_storage::{FailureSubject, RowKey, SchedulerFailure, SchedulerFailures};
pub use grax_storage::{
    MemoryPressure, PressureKind, PressureSignal, PressureState, SchedulerObservation, StallSignal,
    StorageHealth, StorageHealthState, StoreReadCheck, StoreWriteCheck, Unverified,
};
/// Scheduler configuration and lifecycle state, plus the bounded-write caps ([`WriteLimits`])
/// applied to every explicit [`WriteTxn`], for the in-process database facade.
pub use grax_storage::{
    SchedulerConfig, SchedulerState, WriteGateTurns, WriteGateWaiters, WriteLimits,
};
/// One streamed result row — owned, snapshot-free [`ResultCell`]s. The element type
/// [`ResultSet::next_batch`] yields (`= Vec<ResultCell>`); re-exported so the streaming batch API is
/// nameable at the facade (Phase 5 Slice 08c).
pub use grax_traverse::ResultRow;
/// The P2 fluent traversal API surface (Phase 5 Slice 07c): the builder [`Plan`] (built inside a
/// [`ReadTxn::fluent`] closure) plus the method-argument types callers need to drive it —
/// [`Frame`] is sized by the caller, [`NoProfile`] is the fluent profiling seam (fluent has no
/// PROFILE requirement), and [`IntoTarget`]/[`VarTarget`]/[`Predicate`] are the argument types of
/// `expand_into`/`var_expand`/`filter`. [`NodeId`]/[`Direction`]/[`RelTypeId`] (seed/expand args)
/// are already re-exported from `grax-core` below.
pub use grax_traverse::{Frame, IntoTarget, NoProfile, Plan, Predicate, VarTarget};
/// The single canonical chunked-read drive (Phase 5 Slice 10a): run one already-parsed read
/// statement against an already-open [`ReadTxn`] snapshot, delivering the result as a bounded,
/// cancellable, multi-batch stream through a [`grax_query::ChunkSink`]. The in-process streaming
/// producer AND grax-server's semaphore-bounded `spawn_blocking` read executor both funnel through
/// this one function, so there is a single execution/hydration engine (never a divergent second
/// path). Parse once and open the snapshot beforehand; this borrows both and owns neither.
pub use producer::{drive_chunked_read, drive_chunked_read_on};
/// The **streaming** result of a query: a channel-backed consumer handle over a bounded producer
/// thread ([`Session::stream`]/[`ReadTxn::stream`]). Drain it batch-by-batch with
/// [`ResultSet::next_batch`]; on the successful/idle path it holds one read snapshot for its whole
/// life, releasing the lease on [`ResultSet::close`]/drop, but on a terminal execution error (or a
/// producer panic) the lease releases early — [`Database::storage`]`().open_read_txn_count()` is the
/// authoritative lease state (Phase 5 Slice 08c).
pub use result_set::ResultSet;

/// Crate version (also the CLI/wire version surface).
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// What this build is. A database it has open is of this engine and at this schema version, since
/// both are checked at open.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BuildIdentity {
    pub storage_engine: EngineIdentity,
    pub schema_version: u32,
    pub build_version: &'static str,
}

/// The identity of this build; reads no database.
pub fn build_identity() -> BuildIdentity {
    BuildIdentity {
        storage_engine: EngineIdentity::of_this_build(),
        schema_version: grax_storage::tables::SCHEMA_VERSION,
        build_version: VERSION,
    }
}

// Public re-exports of the core type system.
pub use grax_core::{
    cmp, resource, ActiveServiceClaim, ActiveServiceGuard, CancellationToken, CapabilityEntry,
    CapabilityId, CapabilityMetadata, CapabilitySnapshot, CommitSeq, CoreError, DatabaseId,
    Deadline, Direction, EdgeId, EdgeRef, EdgeSnapshot, ErrorCode, LabelId, MemoryGovernor,
    MemoryOwner, NodeId, NodeSnapshot, PathSnapshot, PropKeyId, PropMap, RelTypeId, Reservation,
    ResourceLimit, ResultCell, Value,
};

/// Inspect the one engine-owned, bounded R14 capability matrix. This facade delegates to the query
/// producer and therefore owns no capability identifiers, status facts, limits, or exclusions.
pub use grax_query::{production_capability_matrix as capabilities, CapabilityMatrixError};
/// The limits, the reports and the refusals of [`Database::maintain_with_cancel`] and
/// [`Database::backup_with_cancel`], and the types their fields hold.
pub use grax_storage::{
    BackupCost, BackupLimits, BackupReport, CancellationBoundary, EngineIdentity,
    FilesChangedUnknown, MaintenanceBusy, MaintenanceCause, MaintenanceEnd, MaintenanceError,
    MaintenanceFigure, MaintenanceLimits, MaintenanceOutcome, MaintenanceReport, MaintenanceStage,
    MeasurementAvailability, Observed, StoppedAt, StorageError,
};

/// The unified Grax error — each layer's `thiserror` enum folds in here. Note that a
/// `grax_storage::StorageError` can surface either directly as [`Error::Storage`] (from planning,
/// e.g. `select_seed_and_order`) or nested inside [`Error::Exec`] (when it originates during
/// execution, since `ExecError` embeds `StorageError`/`IndexError`). Both `Display` transparently,
/// so no information is lost; the top-level variant just reflects the stage that produced it.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Core(#[from] grax_core::CoreError),
    #[error(transparent)]
    Resource(#[from] grax_core::ResourceLimit),
    #[error(transparent)]
    Storage(#[from] grax_storage::StorageError),
    #[error(transparent)]
    Topology(#[from] grax_topology::TopologyError),
    #[error(transparent)]
    Index(#[from] grax_index::IndexError),
    #[error(transparent)]
    Parse(#[from] grax_query::ParseError),
    #[error(transparent)]
    Bind(#[from] grax_query::BindError),
    /// Preparation (bind → plan over one snapshot view) failed on a path that composes the pipeline
    /// through the canonical [`grax_query::prepare_statement`] entrypoint — currently the streaming
    /// producer (Phase 5 Slice 08b, the `crate::producer` module). **Display divergence, identical code.** A
    /// bind failure through the eager [`Session::run`]/[`ReadTxn::run`] path surfaces as
    /// [`Error::Bind`] (transparent), whereas the same failure through `prepare_statement` surfaces
    /// here as `Error::Prepare(PrepareError::Bind(_))` (Display "bind failed: …"). This is a
    /// pre-existing consequence of the eager `run_read_on` recipe inlining the bind→plan stages by
    /// hand instead of calling `prepare_statement` — not a fork 08b introduces (converging that
    /// recipe is out of 08b scope). Programmatic classification is unaffected: both delegate to the
    /// same inner `BindError::code()`, so [`Error::code`] returns the identical [`ErrorCode`] on
    /// either path.
    #[error(transparent)]
    Prepare(#[from] grax_query::PrepareError),
    #[error(transparent)]
    Exec(#[from] grax_query::ExecError),
    /// An explicit [`WriteTxn`] became rollback-only after an earlier statement errored: a further
    /// `run` or `commit` refuses, so a partial mutation can never be durably committed (ADR-065).
    /// Call [`WriteTxn::rollback`].
    #[error("write transaction is rollback-only after an earlier error; call rollback()")]
    RollbackOnly,
    /// [`Database::create`] was called on a path that already exists. `create` is exclusive: it
    /// never replaces or adopts an existing database; use [`Database::open`] instead.
    #[error("database already exists at {0:?}; use Database::open")]
    AlreadyExists(std::path::PathBuf),
    /// A statement form submitted to a particular row-only entry point returns this typed outcome.
    /// Since Phase 6 Slice 6a, this includes an `EXPLAIN`/`PROFILE` prefix sent to `Session::run`/`run_controlled`/
    /// `stream`, an explicit `ReadTxn`, or an explicit `WriteTxn`, each of which stays row-only by
    /// design; `Session::run_statement_controlled` routes both modifiers to
    /// `StatementOutcome::Plan` (EXPLAIN plans without executing,
    /// PROFILE executes and reports per-operator metrics, ADR-064). A `PROFILE`-wrapped index-DDL
    /// statement takes the `profile_on_ddl_is_failed` path through `run_statement_controlled`,
    /// ADR-064 — DDL has no profiled operator tree), but as [`Error::ProfileFailed`], not this
    /// variant, since that outcome is classified through a real `StatementFailure` rather than a
    /// fixed message.
    #[error("{0}")]
    Unsupported(&'static str),
    /// A write statement (`CREATE`/`SET`/`REMOVE`/`DELETE`) was submitted to a [`ReadTxn`], which
    /// holds no writer. Distinct from [`Error::Unsupported`] so callers and the future wire layer
    /// (Slice 08+) can classify it programmatically via [`Error::code`] (`InvalidQuery`) rather than
    /// by fragile `Display`-substring matching. Use [`Session::run`] for an auto-commit write or
    /// [`Database::begin_write`] for an explicit write transaction.
    #[error(
        "a write statement (CREATE/SET/REMOVE/DELETE) cannot run inside a read transaction (ReadTxn \
         holds no writer); use Session::run for an auto-commit write or Database::begin_write for an \
         explicit write transaction"
    )]
    WriteInReadTxn,
    /// Index DDL (`CREATE INDEX`/`DROP INDEX`) was submitted to a [`ReadTxn`]. DDL is
    /// auto-commit-only (ADR-029) and cannot run inside any explicit transaction. Distinct from
    /// [`Error::Unsupported`] so it classifies via [`Error::code`] as `DdlRequiresAutoCommit`.
    #[error(
        "index DDL (CREATE INDEX/DROP INDEX) is auto-commit-only (ADR-029) and cannot run inside a \
         read transaction; use Database::create_index/drop_index"
    )]
    DdlInReadTxn,
    /// A fluent-API ([`ReadTxn::fluent`]) argument was out of range: the seed slot or an output slot
    /// was `>= total_slots`. Since the execution [`Frame`] allocates exactly `total_slots` cells, an
    /// operator writing an out-of-range slot would panic mid-drive; the fluent API validates the
    /// slots it can see up front and returns this clean error instead (Phase 5 Slice 07c). Distinct,
    /// code-carrying (classifies via [`Error::code`] as [`ErrorCode::InvalidArgument`]) rather than
    /// collapsed into [`Error::Unsupported`] (which classifies as [`ErrorCode::UnsupportedStatement`],
    /// not code-less) — a caller-argument range error deserves its own distinct `InvalidArgument`
    /// code, not the generic statement-form bucket. No existing facade variant carries a
    /// caller-argument range error (`AlreadyExists` is path-specific; `Unsupported` is for statement
    /// forms), matching Slice 07e's "distinct, code-carrying rejection" philosophy.
    #[error(
        "fluent traversal slot {slot} is out of range for total_slots={total_slots}; every seed and \
         output slot must be < total_slots (the frame allocates exactly total_slots cells)"
    )]
    InvalidSlot { slot: usize, total_slots: usize },
    /// A fluent-API ([`ReadTxn::fluent`]) call passed `outputs` and `columns` of different lengths.
    /// They must be 1:1 — each output slot names exactly one result column — so a length mismatch
    /// would otherwise build a [`CollectedResultSet`] whose column count differs from its row width (a
    /// malformed result), not a clean error. Distinct and code-carrying: it classifies via
    /// [`Error::code`] as [`ErrorCode::InvalidArgument`] — a caller-argument error alongside
    /// [`Error::InvalidSlot`] — rather than collapsing into the generic
    /// [`ErrorCode::UnsupportedStatement`] bucket (Phase 5 Slice 07f).
    #[error(
        "fluent outputs/columns length mismatch: {outputs} output slots but {columns} column names"
    )]
    FluentColumnArity { outputs: usize, columns: usize },
    /// The streaming producer thread ([`ResultSet`], Phase 5 Slice 08c) panicked while driving the
    /// query. grax CATCHES that panic on the producer thread (`std::panic::catch_unwind`), emits ONE
    /// *sanitized* query-log event for it (normalized statement + param names + a fixed
    /// `producer_panicked` kind — never the raw payload, ADR-038), and delivers this explicit error to
    /// the consumer instead of silently ending the stream as if it completed cleanly. The
    /// process-level stderr print of the panic is the **host's** default panic hook (grax does not own
    /// it — a host wanting to suppress or redirect it installs its own process hook); grax deliberately
    /// installs no process-global hook. Surfaced from [`Session::stream`]/[`ReadTxn::stream`] (a panic
    /// before the first message) and from [`ResultSet::next_batch`] (a panic mid-stream). Classifies
    /// via [`Error::code`] as [`ErrorCode::InternalError`] (an engine-internal failure, mirroring the
    /// existing [`Error::Scheduler`] worker-panic surfacing); no new `ErrorCode` is introduced.
    #[error("the streaming producer thread panicked while executing the query")]
    StreamProducerPanicked,
    /// A [`grax_server`](https://docs.rs/grax-server) startup `ServerConfig` failed
    /// reject-before-serving validation against a [`DatabaseCapacity`] (Phase 5 Slice 09b): either
    /// `max_read_concurrency` exceeds the database's `max_open_read_txns`, or ADR-070's
    /// concurrency-covering memory inequality (`total_ceiling >= store_cache + fixed_floors + write_lane +
    /// max_read_concurrency * min_per_query_budget`) is unmet or overflows. The `&'static str` carries
    /// the fixed reason (config knobs are not secrets, so no value interpolation — ADR-038). Config
    /// validation lives in `grax::Error` rather than a separate `grax-server` taxonomy (Slice 09
    /// ruling #8); classifies via [`Error::code`] as [`ErrorCode::InvalidConfiguration`]
    /// (grax_core::ErrorCode::InvalidConfiguration) — the same code storage's `MemoryConfigInvalid`
    /// carries, no new `ErrorCode`.
    #[error("invalid server configuration: {0}")]
    InvalidServerConfig(&'static str),
    /// `ExecutionService::start` (Phase 5 Slice 20.2) refused to admit a SECOND service on a database
    /// handle a prior service already fully started on, once its shared index scheduler is no longer
    /// `Running` (whether cleanly `Stopped`, mid-`ShutdownRequested`, or `Panicked`) — most commonly
    /// after that prior service's own ordered shutdown (D7 slot 5, `StopScheduler`) joined the
    /// scheduler's worker thread for good, so a "Running" service over it could never actually drive
    /// admitted maintenance work to completion. Distinct from [`Error::Scheduler`] (a direct `join()`
    /// call itself observing a panic). Classifies via [`Error::code`] as
    /// [`ErrorCode::SchedulerStopped`](grax_core::ErrorCode::SchedulerStopped). The caller must open
    /// a fresh [`Database`] handle (not clone the stopped one) to get a live scheduler. Deliberately
    /// scoped to a REUSED handle — a scheduler manually stopped before this database's very first
    /// fully-successful `start` is unaffected (a controlled test technique for forcing deterministic
    /// stuck-`Building` DDL states).
    #[error(
        "a service already ran on this database handle and its index scheduler is no longer \
         running; open a fresh Database handle to restart serving"
    )]
    SchedulerStopped,
    /// The index scheduler worker panicked (Slice 02): surfaced by [`Database::join`] rather than
    /// silently discarded.
    #[error(transparent)]
    Scheduler(#[from] grax_storage::SchedulerJoinError),
    /// A DDL statement (`CREATE INDEX`/`DROP INDEX`) dispatched and executed through the shared
    /// `grax_query::dispatch_parsed_statement_controlled`/`execute_dispatched_statement` pipeline
    /// (`Session::run_statement_controlled`, Phase 6 Slice 4d Story 3) failed.
    /// `grax_core::StatementFailure` is a core-owned, classification-only shape (Phase 5 Slice
    /// 05f3) that *can* carry a real partial plan (`StatementFailure::with_partial_plan`) when a
    /// `PROFILE`-modified `Read`/`Write` statement fails mid-execution — but this variant's one
    /// call site, the **plain** (`None`-modifier) DDL arm, never reaches that path: it always
    /// collapses its error to `StatementFailure::new(e.code())` (confirmed by reading
    /// `execute_dispatched_statement`'s `Ddl` arm in `crates/grax-query/src/dispatch.rs`), which
    /// discards the original rich error and never attaches a plan — even DDL's own `PROFILE`-
    /// modifier arm (rejecting `PROFILE`-wrapped DDL, ADR-064) does the same. So there is no richer
    /// error and no plan left here to preserve — unlike every other wrapping [`Error`] variant
    /// above. This is therefore a deliberately lossy but still typed conversion: [`Error::code`]
    /// returns exactly the wrapped code (reused verbatim, no remapping, no new `ErrorCode`), and
    /// `{0:?}` is used rather than `{0}` because `grax_core::ErrorCode` derives `Debug`, not
    /// `Display`. `StatementFailure::partial_plan` is not carried by this variant: every
    /// `StatementFailure` this variant's call site can ever receive has `partial_plan: None` — its
    /// `PROFILE`-wrapped-DDL sibling case now constructs [`Error::ProfileFailed`] directly instead
    /// (Phase 6 Slice 6a Story 2), never this variant.
    #[error("DDL execution failed: {0:?}")]
    DdlFailed(grax_core::ErrorCode),
    /// A `PROFILE` statement failed — during either compile pass (before any operator tree exists,
    /// e.g. an unbound `$parameter`; [`grax_query::ProfileOutcome::Failed`], no plan collected), its
    /// profiled drive, or its post-drive commit (Phase 6 Slice 6a Story 2; ADR-064). Carries the
    /// sanitized `StatementFailure` — its `code` plus, when
    /// [`grax_query::ProfileOutcome::Partial`] collected real annotated counters before the
    /// failure, the partial plan (absent for a `Failed` outcome, which never reached a
    /// successfully-compiled tree to annotate). Never constructed for a parse
    /// failure (always [`Error::Parse`]) or a bind failure: `Session::run_statement_controlled`'s
    /// `EXPLAIN`/`PROFILE` arms bind through [`grax_query::prepare_statement`], so a bind failure
    /// there surfaces as [`Error::Prepare`]`(`[`grax_query::PrepareError::Bind`]`(_))`, not
    /// [`Error::Bind`] — that variant is reached only by the unmodified `Read`/`Write` arms, which
    /// still bind through the older `bind_statement`-based recipe. Both preserve span diagnostics
    /// either way. Never constructed for `EXPLAIN` either (side-effect-free; `render_plan` cannot
    /// fail). Also constructed (with `partial_plan: None`) for the permanent, non-executing
    /// `PROFILE`-wrapped-DDL rejection (`profile_on_ddl_is_failed`, ADR-064) —
    /// `Session::run_statement_controlled`'s `Ddl` + `Profile` arm never opens a snapshot or
    /// transaction to produce one.
    /// **Why `{:?}` of `_0.code` and not `{0:?}`** (Phase 6 Slice 6a Story 9): `{0:?}` would be the
    /// `Debug` of the whole [`grax_core::StatementFailure`], including its `partial_plan` — so for
    /// exactly the `ProfileOutcome::Partial` case that field exists for, the message would dump the
    /// entire plan tree as an unreadable single-line `Debug` blob. `grax-cli`'s failure-presentation
    /// seam renders that plan properly, as an annotated tree *alongside* this message (AC5), so the
    /// message itself must carry only the typed code. `{:?}` (not `{}`) is still used on the code
    /// itself for the same reason the sibling [`Error::DdlFailed`] does: `grax_core::ErrorCode`
    /// derives `Debug`, not `Display`.
    #[error("PROFILE execution failed: {:?}", _0.code)]
    ProfileFailed(grax_core::StatementFailure),
}

impl Error {
    /// The stable, transport-neutral classification of this error for callers and the future wire
    /// layer (Slice 08+), which must classify every facade error programmatically — not by fragile
    /// `Display`-substring matching. **Exhaustive, no wildcard:** every wrapping variant delegates to
    /// its inner owner-local `code()` (so a real `ArithmeticOverflow`/`ResourceLimit`/… surfaced
    /// through `Core`/`Resource`/… keeps its precise code instead of collapsing to a generic one),
    /// and each facade-native variant maps to a pinned [`ErrorCode`]. Reuses existing codes only — no
    /// new `ErrorCode`. A future `Error` variant is a compile error here until it is classified.
    pub fn code(&self) -> grax_core::ErrorCode {
        use grax_core::ErrorCode as C;
        match self {
            // Wrapping variants: delegate to the inner type's own owner-local classification.
            Error::Core(e) => e.code(),
            Error::Resource(e) => e.code(),
            Error::Storage(e) => e.code(),
            Error::Topology(e) => e.code(),
            Error::Index(e) => e.code(),
            Error::Parse(e) => e.code(),
            Error::Bind(e) => e.code(),
            Error::Prepare(e) => e.code(),
            Error::Exec(e) => e.code(),
            Error::Scheduler(e) => e.code(),
            // Facade-native but code-delegating: `StatementFailure` (Phase 5 Slice 05f3) already
            // classified this failure to an `ErrorCode` before discarding its original rich error,
            // so there is no inner type left to call `.code()` on -- reuse the wrapped code
            // verbatim instead of pinning a new one.
            Error::DdlFailed(code) => *code,
            // Same rationale as `Error::DdlFailed`: `StatementFailure` already carries the
            // classified `ErrorCode` (Phase 6 Slice 6a Story 2) — reuse it verbatim.
            Error::ProfileFailed(failure) => failure.code,
            // Facade-native variants: pinned codes (Slice 07e; ADR-029 for DDL).
            Error::RollbackOnly => C::InvalidQuery,
            Error::AlreadyExists(_) => C::InvalidArgument,
            Error::Unsupported(_) => C::UnsupportedStatement,
            Error::WriteInReadTxn => C::InvalidQuery,
            Error::DdlInReadTxn => C::DdlRequiresAutoCommit,
            Error::InvalidSlot { .. } => C::InvalidArgument,
            Error::FluentColumnArity { .. } => C::InvalidArgument,
            Error::StreamProducerPanicked => C::InternalError,
            Error::InvalidServerConfig(_) => C::InvalidConfiguration,
            Error::SchedulerStopped => C::SchedulerStopped,
        }
    }
}

/// The library result type.
pub type Result<T> = std::result::Result<T, Error>;

/// Build a query parameter map (`HashMap<String, Value>`) for [`Session::run`]. Each key is
/// converted with `String::from` (so `&str`/`String` keys work) and each value with `Value::from`
/// (so `&str`, `String`, `i64`, `f64`, and `bool` values work).
///
/// ```
/// let empty = grax::params! {};
/// let named = grax::params! { "name" => "Ada", "age" => 36_i64 };
/// # let _ = (empty, named);
/// ```
#[macro_export]
macro_rules! params {
    () => {
        ::std::collections::HashMap::<::std::string::String, $crate::Value>::new()
    };
    ($($key:expr => $val:expr),+ $(,)?) => {{
        let mut m = ::std::collections::HashMap::<::std::string::String, $crate::Value>::new();
        $( m.insert(::std::string::String::from($key), $crate::Value::from($val)); )+
        m
    }};
}
