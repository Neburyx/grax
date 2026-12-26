//! The shared, transport-neutral execution service (Phase 5 Slice 09c).
//!
//! `ExecutionService` is the single serving surface the future HTTP (Slice 14) and gRPC (Slice 19)
//! transport adapters wrap. Starting one claims the database's one transport-neutral serving slot
//! (Slice 09a), validates the `ServerConfig` against the live `DatabaseCapacity` (Slice 09b), and
//! then owns the facade `grax::Database` (keeping the storage backend and the single shared index
//! scheduler alive), a pointer-identical clone of that database's `MemoryGovernor`, and the RAII
//! serving guard.
//!
//! Slice 09c constructed no transport, admission queue, or executor; **Slice 10a added the
//! semaphore-bounded `spawn_blocking` read executor**, **Slice 10b added the bounded FIFO admission
//! front + admission-time memory reservation** (`ServerReadExecutor` + `crate::admission`), and **Slice
//! 11b added the single dedicated blocking writer lane** (`crate::writer::WriterLane`), so
//! [`ExecutionService::execute_read`] admits + streams reads, [`ExecutionService::execute_write`]
//! submits writes onto the bounded FIFO writer lane, [`ExecutionService::active_reads`] /
//! [`ExecutionService::active_writes`] report the live execution counts, and
//! [`ExecutionService::read_queue_depth`] reports the live admitted-but-not-executing read count. Still
//! deferred: the slow-client policy (Slice 15) and transport (Slices 14/19).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use grax::log::{BoundedLogController, BoundedLogJoinError, BoundedLogStartError, LogConfig};
use grax::Database;
use grax_core::{
    CancellationToken, Deadline, ErrorCode, IndexJobState, MemoryGovernor, MemoryOwner,
    Reservation, ResourceLimit, StatementFailure, StatementOutcome, Value,
};
#[cfg(test)]
use grax_core::{PropMap, PublicPlanArg, PublicPlanNode, ResultCell};
use grax_query::{parse_statement, ParseError, StatementClass};
use grax_storage::{IndexState, JobKind, StorageError};
use tokio::sync::oneshot;

use crate::backup::{self, Backed, BackupError};
use crate::capabilities::{production_capability_snapshot_state, CapabilitySnapshotState};
use crate::config::NormalizedQueryDeadline;
use crate::host_log::{HostLog, HostedLogs};
use crate::hosted::ShutdownDeadlines;
use crate::hosted::{
    DurableWork, HostedOptions, LateCloseStatus, LateCloser, ReaderDrain, Release,
};
use crate::lifecycle::{
    AdmissionError, Lifecycle, LifecycleState, ShutdownActionError, ShutdownActions,
    ShutdownCoordinator, ShutdownResult, WorkClass, WorkHandoff, WorkKind, WorkRegistration,
};
use crate::listener_control::{SignalStopOutcome, StopListeners};
use crate::metrics::operator::RequestOutcome;
use crate::metrics::{Sampler, SchedulerReport};
use crate::operator::{Compacted, CompactionError, OperationKind, Operator, Unstarted};
use crate::panic_hook::install_sanitizing_panic_hook;
use crate::query_registry::{
    QueryHandle, QueryOwner, QueryRegistration, QueryRegistry, QueryTerminalOutcome,
};
#[cfg(test)]
use crate::read_executor::TestHook;
use crate::read_executor::{
    ActiveServiceGuardCell, AdminRead, DatabaseCell, ReadTerminalAuthority, ServerReadExecutor,
};
use crate::readiness::{Poller, ReadinessSnapshot};
use crate::resolver::ResolvedStatementOutcome;
#[cfg(test)]
use crate::writer::WriterHook;
#[cfg(test)]
use crate::writer::WriterJoinError;
use crate::writer::{WriteRecord, WriterLane};
use crate::{ServerConfig, ServerReadError, ServerReadHandle, ServerWriteError};

/// The transport-neutral public view of the service's one shared lifecycle (Phase 5 Slice 20.2-S3g).
/// Derived on demand from the shared `Lifecycle` rather than cached, so it can never lag behind a real
/// transition. `#[non_exhaustive]` so a later native addition remains a non-breaking change.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServiceState {
    /// The service holds an active serving claim and is ready to admit work.
    Running,
    /// Shutdown has begun: admission is closed while already-accepted work drains.
    Draining,
    /// Draining is complete; the ordered shutdown barriers are running.
    Stopping,
    /// The clean terminal state after all shutdown barriers complete.
    Stopped,
    /// The failed terminal state after all shutdown barrier attempts complete.
    Failed,
}

impl From<LifecycleState> for ServiceState {
    /// The total, wildcard-free native lifecycle mapping (Phase 5 Slice 20.2-S3g): each
    /// `LifecycleState` variant maps to its same-named `ServiceState`. Exhaustive so a future
    /// `LifecycleState` addition fails compilation here until deliberately handled.
    fn from(state: LifecycleState) -> Self {
        match state {
            LifecycleState::Running => ServiceState::Running,
            LifecycleState::Draining => ServiceState::Draining,
            LifecycleState::Stopping => ServiceState::Stopping,
            LifecycleState::Stopped => ServiceState::Stopped,
            LifecycleState::Failed => ServiceState::Failed,
        }
    }
}

/// The transport-neutral, grax-server-native dispatch mode for [`ExecutionService::execute_query`]
/// (Phase 5 Slice 13a). Distinct from the wire-format execution-mode DTO (Slice 13b's HTTP adapter
/// maps that wire enum onto this one, and only there — Decision D2): `ExecutionService` itself takes
/// on no wire dependency (asserted by the `tests/service_wire_boundary.rs` source scan — Slice
/// 18.1), so this mode is reused unmodified by every transport (HTTP, then gRPC).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueryMode {
    /// Parse the statement exactly once, classify it, and dispatch to the read, write, OR index-DDL
    /// continuation automatically. Index DDL routes to the writer lane's bounded dispatch job (Slice
    /// 14c); an `EXPLAIN`/`PROFILE` modifier now EXECUTES through the bounded dispatch lanes (Slice 14d —
    /// read admission for a Read-class modifier, the writer lane for a Write/Ddl-class one), yielding a
    /// completed [`StatementOutcome::Plan`](grax_core::StatementOutcome::Plan) folded into
    /// [`QueryOutcome::Write`].
    Auto,
    /// The read-only mode: admits Read-class statements ONLY, rejecting a write or index-DDL statement
    /// with the same typed rejection [`ExecutionService::execute_read`] gives directly (server-enforced
    /// classification — a client mode can never downgrade a mutation into the read executor). Behaves
    /// identically to `Write`/`Auto` for an admitted Read-class statement.
    Read,
    /// The write mode: admits every statement class — read, write, AND index DDL auto-commit
    /// statements. A read statement submitted under this
    /// mode succeeds through the read path (Slice 14b — this is NOT a rejection, unlike the direct
    /// [`ExecutionService::execute_write`] single-lane entry point, which still serves writes only).
    /// Behaviorally identical to `Auto`.
    Write,
}

/// The outcome of [`ExecutionService::execute_query`] (Phase 5 Slice 13a). **Deliberately not** a
/// uniform `StatementOutcome`: a read stays a LIVE, undrained [`ServerReadHandle`] at this
/// wire-agnostic engine-contract boundary, so the CALLER (a future transport adapter) decides how and
/// when to bound its accumulation — e.g. batch-by-batch against a byte cap — rather than the engine
/// collecting an unbounded read into memory before any cap is ever consulted (Decision D4). A write's
/// result is already complete and governor-bounded by the time [`ExecutionService::execute_write`]
/// returns, so it is carried directly.
pub enum QueryOutcome {
    /// A live, not-yet-drained read handle — drain with
    /// [`ServerReadHandle::next_batch`](crate::ServerReadHandle::next_batch).
    Read(ServerReadHandle),
    /// Any already-complete, governor-bounded outcome — a committed write's
    /// [`StatementOutcome::Write`], a committed index-DDL registration's [`StatementOutcome::Ddl`]
    /// (Slice 14c), OR a completed `EXPLAIN`/`PROFILE`'s [`StatementOutcome::Plan`] (Slice 14d). Named
    /// `Write` for continuity, but as of Slice 14d it means "any complete outcome" (Write, Ddl, or
    /// Plan), never only a committed write — carried directly because it has already fully happened by
    /// the time the call returns (a durable commit, for Write/Ddl; a completed, side-effect-free render,
    /// for an `EXPLAIN`/read-`PROFILE`; a committed execution, for a write-`PROFILE`). Only a live read
    /// stays a [`QueryOutcome::Read`] handle.
    Write(StatementOutcome),
}

pub(crate) enum ResolvedQueryOutcome {
    Read(ServerReadHandle),
    Write(ResolvedStatementOutcome),
}

/// The transport-neutral, wire-free per-request control seam (Phase 5 Slice 19.2, decision D7). It
/// carries a `grax_core`-native [`CancellationToken`] + an optional monotonic [`Deadline`] into the
/// shared [`ExecutionService::execute_query_controlled`] dispatch, so HTTP and gRPC can propagate a
/// registered cancellation token plus the same normalized request deadline into the
/// existing read/writer machinery WITHOUT `service.rs` ever naming a transport type — the
/// `tests/service_wire_boundary.rs` source scan enforces that boundary. The public
/// [`ExecutionService::execute_query`] and the crate-private [`ExecutionService::execute_query_resolved`]
/// delegate with a fresh token, internally generated registration, and no deadline.
pub(crate) struct ExecutionControl {
    cancel: CancellationToken,
    deadline: Option<Deadline>,
    normalized_deadline: Option<NormalizedQueryDeadline>,
    query_registration: Option<QueryRegistration>,
    read_terminal_authority: ReadTerminalAuthority,
}

impl ExecutionControl {
    /// A control carrying a caller-supplied cancellation token, optional deadline, and an already-owned
    /// query registration (the HTTP/gRPC transport paths). Plain streaming reads and plain writes observe
    /// their existing cooperative controls
    /// (token into the read producer / `begin_write_controlled` gate wait + drive). A `DispatchWrite`
    /// job (index DDL or a `PROFILE`-of-a-write) is cancelled by Q17's queue control while Q16a
    /// still says `Queued`. Winning `Dequeued` transfers ownership to the writer thread, and S3a-c
    /// Story 9's terminal-control closure is the last point at which a query control can win. After
    /// it, the token and deadline still refuse index DDL until it commits; a write-`PROFILE`
    /// drains.
    #[cfg(test)]
    pub(crate) fn new(cancel: CancellationToken, deadline: Option<Deadline>) -> Self {
        ExecutionControl {
            cancel,
            deadline,
            normalized_deadline: None,
            query_registration: None,
            read_terminal_authority: ReadTerminalAuthority::Producer,
        }
    }

    pub(crate) fn registered(
        cancel: CancellationToken,
        normalized_deadline: NormalizedQueryDeadline,
        query_registration: QueryRegistration,
    ) -> Self {
        ExecutionControl {
            cancel,
            deadline: Some(normalized_deadline.deadline),
            normalized_deadline: Some(normalized_deadline),
            query_registration: Some(query_registration),
            read_terminal_authority: ReadTerminalAuthority::Producer,
        }
    }

    /// H3: let the caller, not the read producer, record a plain streaming read's `Clean` terminal
    /// once it has finalized its complete response (see [`ReadTerminalAuthority`]). Opted into only
    /// by a caller that buffers the whole response; every other control keeps the producer policy.
    /// Other statement classes ignore it.
    pub(crate) fn with_buffered_consumer_terminal(mut self) -> Self {
        self.read_terminal_authority = ReadTerminalAuthority::BufferedConsumer;
        self
    }

    /// For a transport that sends the read as it is produced and itself releases it when its client
    /// stops taking it. A buffered answer's terminal keeps its own policy.
    pub(crate) fn sent_by_transport(mut self) -> Self {
        self.read_terminal_authority = ReadTerminalAuthority::TransportProducer;
        self
    }

    /// A fresh, deadline-free control whose query registration is generated by the service. Used by
    /// [`ExecutionService::execute_query_resolved`] and the public
    /// [`ExecutionService::execute_query`].
    pub(crate) fn uncontrolled() -> Self {
        ExecutionControl {
            cancel: CancellationToken::new(),
            deadline: None,
            normalized_deadline: None,
            query_registration: None,
            read_terminal_authority: ReadTerminalAuthority::Producer,
        }
    }

    /// The request's cancellation token (shared with the caller's cancel-on-drop / deadline timer).
    pub(crate) fn cancel(&self) -> &CancellationToken {
        &self.cancel
    }

    /// The request's monotonic deadline, if any.
    pub(crate) fn deadline(&self) -> Option<Deadline> {
        self.deadline
    }

    pub(crate) fn normalized_deadline(&self) -> Option<NormalizedQueryDeadline> {
        self.normalized_deadline
    }

    fn take_query_registration(&mut self) -> Option<QueryRegistration> {
        self.query_registration.take()
    }
}

/// The unified, transport-neutral terminal error of [`ExecutionService::execute_query`] (Phase 5 Slice
/// 13a). Wraps the existing read/write errors uniformly. `#[non_exhaustive]` so a later slice's
/// extension is a non-breaking addition, mirroring [`ServerReadError`]/[`ServerWriteError`]. As of
/// Slice 14d there is no longer an `UnsupportedModifier` cause: `EXPLAIN`/`PROFILE` now EXECUTE through
/// the bounded dispatch lanes (read admission for a Read-class modifier, the writer lane for a
/// Write/Ddl-class one), so a modifier's failures surface as an ordinary
/// [`ServerQueryError::Read`]/[`ServerQueryError::Write`] like any other statement's.
#[non_exhaustive]
#[derive(Debug)]
pub enum ServerQueryError {
    /// Query-handle registration failed before engine admission.
    Control(ErrorCode),
    /// The single [`grax_query::parse_statement`] call (shared by every mode) failed.
    Parse(ParseError),
    /// The explicit `QueryMode::Read` path, or the `Auto` path routed to a read (including a Read-class
    /// `EXPLAIN`/`PROFILE` dispatch, Slice 14d), failed.
    Read(ServerReadError),
    /// The explicit `QueryMode::Write` path, or the `Auto`/`Write` path routed to a write or index DDL
    /// (including a Write/Ddl-class `PROFILE` dispatch, Slice 14c/14d), failed.
    Write(ServerWriteError),
}

impl ServerQueryError {
    /// The stable, transport-neutral classification of this error. Exhaustive — no wildcard arm, so a
    /// new variant here is a compile-time forcing function for every match site, mirroring
    /// [`ServerReadError::code`](crate::ServerReadError::code) /
    /// [`ServerWriteError::code`](crate::ServerWriteError::code).
    pub fn code(&self) -> ErrorCode {
        match self {
            ServerQueryError::Control(code) => *code,
            ServerQueryError::Parse(e) => e.code(),
            ServerQueryError::Read(e) => e.code(),
            ServerQueryError::Write(e) => e.code(),
        }
    }

    /// Consume this server error into the public statement-failure boundary.
    ///
    /// A dispatch execution failure already owns the original [`StatementFailure`], including an
    /// ADR-064 partial PROFILE plan, so that value is kept intact. Every pre-statement/non-statement
    /// server cause is represented by the same plan-less code-only failure used previously.
    pub fn into_statement_failure(self) -> StatementFailure {
        match self {
            ServerQueryError::Read(ServerReadError::Statement(failure))
            | ServerQueryError::Write(ServerWriteError::Statement(failure)) => failure,
            other => StatementFailure::new(other.code()),
        }
    }
}

impl std::fmt::Display for ServerQueryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ServerQueryError::Control(code) => {
                write!(f, "query control failed: {}", code.public_message())
            }
            ServerQueryError::Parse(e) => write!(f, "failed to parse statement: {e}"),
            ServerQueryError::Read(e) => write!(f, "{e}"),
            ServerQueryError::Write(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for ServerQueryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ServerQueryError::Control(_) => None,
            ServerQueryError::Parse(e) => Some(e),
            ServerQueryError::Read(e) => Some(e),
            ServerQueryError::Write(e) => Some(e),
        }
    }
}

/// A wire-agnostic, native-typed view of one durable index job (Phase 5 Slice 18.1, decision
/// D4/D6). `service.rs` stays wire-free (asserted by `tests/service_wire_boundary.rs`): `state` is
/// the CORE [`grax_core::IndexJobState`] (converted HERE via the single authoritative
/// `grax_query::job_state_to_public` helper), `kind` is the native [`grax_storage::JobKind`], and
/// `progress` is the verbatim `JobRecord.progress` (`Option<u64>`). The only wire boundary,
/// `admin.rs`, maps this to `WireIndexJob` — applying `WireIndexJobState::from(state)`, the native
/// `JobKind → WireJobKind` map, and the lossless decimal-string `progress` encoding.
pub(crate) struct IndexJobView {
    /// The durable job id.
    pub(crate) job_id: u32,
    /// Whether this is a build (`Create`) or cleanup (`Drop`) job.
    pub(crate) kind: JobKind,
    /// The target index id.
    pub(crate) index_id: u32,
    /// The index generation.
    pub(crate) generation: u32,
    /// The job's target node-label name.
    pub(crate) label: String,
    /// The job's target property-key name.
    pub(crate) property: String,
    /// The job's lifecycle state, as the CORE enum (converted via the D6 helper).
    pub(crate) state: IndexJobState,
    /// The stable failure message for a `Failed` job, if any.
    pub(crate) error: Option<String>,
    /// The verbatim `u64` progress (kind-dependent), or `None` before any progress is recorded.
    pub(crate) progress: Option<u64>,
}

/// A wire-agnostic, native-typed view of one CURRENT logical index mapping (Phase 5 Slice 18.2).
/// `service.rs` stays wire-free: `state` is the NATIVE [`grax_storage::IndexState`] and the names are
/// resolved through the same snapshot; `admin.rs` maps this to `WireIndexDescriptor`.
pub(crate) struct IndexDescriptorView {
    /// The indexed node-label name.
    pub(crate) label: String,
    /// The indexed property-key name.
    pub(crate) property: String,
    /// The current generation's index id.
    pub(crate) index_id: u32,
    /// The current generation.
    pub(crate) generation: u32,
    /// The generation's native lifecycle state.
    pub(crate) state: IndexState,
}

/// A wire-agnostic, native-typed view of the database schema (Phase 5 Slice 18.2): every interned
/// label / relationship-type / property-key name in ascending dictionary-id order. `admin.rs` maps
/// this to `WireSchemaResponse`.
pub(crate) struct SchemaView {
    /// Every interned node-label name, ascending dictionary-id order.
    pub(crate) labels: Vec<String>,
    /// Every interned relationship-type name, ascending dictionary-id order.
    pub(crate) relationship_types: Vec<String>,
    /// Every interned property-key name, ascending dictionary-id order.
    pub(crate) property_keys: Vec<String>,
}

/// The exhaustive, wire-free error model for the governed admin GET reads (Phase 5 Slice 18.1,
/// decision D10). `#[non_exhaustive]` so a later admin cause is a non-breaking addition; its
/// [`ServerAdminError::code`] is wildcard-free so every discriminant is consciously classified.
#[non_exhaustive]
#[derive(Debug)]
pub(crate) enum ServerAdminError {
    /// Admission was refused before the projection ran: the read-admission concurrency permit was
    /// full, the service's lifecycle admission is closed (not `Running` — mapped from
    /// `ServerReadError::AdmissionClosed`), or the admin projection's freshly registered cancellation
    /// token was cancelled at the pre-resource checkpoint or while queued for the execution permit
    /// (→ `Busy`/429). A counted snapshot that fails to open is reported via the `Storage` variant
    /// (`StorageError::Busy` → `Busy`/429), not here.
    Admission,
    /// A governor reservation was refused before the read ran (→ `ResourceLimit`/503).
    Resource(ResourceLimit),
    /// The shared read-admission's checked channel-slot multiplication overflowed (→
    /// `ArithmeticOverflow`/500).
    ArithmeticOverflow,
    /// A storage-layer failure of the charged projection or the counted snapshot, mapped via
    /// storage's authoritative `code()`: `Busy`→`Busy`/429, `Codec`→`CodecError`/500,
    /// `Corrupt`→`Corruption`/500, `Io`→`IoError`/500, `Resource`→`ResourceLimit`/503.
    Storage(StorageError),
    /// The blocking admin-read closure panicked; caught and sanitized (→ `InternalError`/500).
    Panicked,
    /// An internal invariant was violated (e.g. a broken terminal channel) (→ `InternalError`/500).
    Internal,
}

impl ServerAdminError {
    /// The stable, transport-neutral classification — exhaustive, no wildcard, so a future variant is
    /// a compile-time forcing function (like the read/write error `code()`s).
    pub fn code(&self) -> ErrorCode {
        match self {
            ServerAdminError::Admission => ErrorCode::Busy,
            ServerAdminError::Resource(e) => e.code(),
            ServerAdminError::ArithmeticOverflow => ErrorCode::ArithmeticOverflow,
            ServerAdminError::Storage(e) => e.code(),
            ServerAdminError::Panicked | ServerAdminError::Internal => ErrorCode::InternalError,
        }
    }
}

impl From<ServerReadError> for ServerAdminError {
    /// Map the governed-read terminal into the admin error model. Only the variants an admin read can
    /// actually produce are meaningful; every other (unreachable on this surface) variant classifies
    /// defensively as `Internal`. `ServerReadError` is `#[non_exhaustive]`, so a wildcard is required.
    fn from(error: ServerReadError) -> Self {
        match error {
            ServerReadError::AdmissionFull
            | ServerReadError::StorageBusy
            | ServerReadError::Cancelled
            | ServerReadError::AdmissionClosed => ServerAdminError::Admission,
            ServerReadError::Resource(e) => ServerAdminError::Resource(e),
            ServerReadError::ArithmeticOverflow => ServerAdminError::ArithmeticOverflow,
            ServerReadError::Storage(e) => ServerAdminError::Storage(e),
            ServerReadError::Panicked => ServerAdminError::Panicked,
            _ => ServerAdminError::Internal,
        }
    }
}

impl std::fmt::Display for ServerAdminError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ServerAdminError::Admission => write!(f, "the admin read could not be admitted"),
            ServerAdminError::Resource(e) => {
                write!(f, "insufficient memory for the admin read: {e}")
            }
            ServerAdminError::ArithmeticOverflow => {
                write!(
                    f,
                    "the admin read's channel-slot memory size overflowed usize"
                )
            }
            ServerAdminError::Storage(e) => write!(f, "admin read storage error: {e}"),
            ServerAdminError::Panicked => write!(f, "the admin read task panicked"),
            ServerAdminError::Internal => write!(f, "internal admin read error"),
        }
    }
}

impl std::error::Error for ServerAdminError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ServerAdminError::Resource(e) => Some(e),
            ServerAdminError::Storage(e) => Some(e),
            ServerAdminError::Admission
            | ServerAdminError::ArithmeticOverflow
            | ServerAdminError::Panicked
            | ServerAdminError::Internal => None,
        }
    }
}

/// The shared, transport-neutral execution service (Phase 5 Slice 09c). At most one is active per
/// database at a time, enforced by the database's one-active-service claim (Slice 09a).
///
/// `ExecutionService::start` returns an `Arc<ExecutionService>` so the future transport adapters can
/// SHARE one service: a future `serve_http(Arc<ExecutionService>, ..)` (Slice 14) and
/// `serve_grpc(Arc<ExecutionService>, ..)` (Slice 19) will each take a cheap `Arc` clone of the same
/// service, sharing its one admission/scheduler/governor/lifecycle/introspection surface, and any
/// future single-transport convenience overload will call `start` exactly once. This is a documented
/// seam only — the service builds no socket, route, or protobuf (Slices 14/19). Slices 10a/10b added the
/// semaphore-bounded read executor + the bounded FIFO admission gate ([`ExecutionService::execute_read`]),
/// and Slice 11b added the single dedicated blocking writer lane ([`ExecutionService::execute_write`]).
///
/// During normal operation the serving claim is a `Arc<ActiveServiceGuard>` shared across this
/// service's own field, the read executor's own permanent share, every in-flight read task, and the
/// dedicated writer thread — so a second service can never start with a fresh semaphore while any of
/// those are still running. Ordered shutdown (D7) releases the transient shares first (slot 6 drains
/// every read task, slot 7 closes/joins the writer thread), then D7 slot 9 (`ReleaseBackend`, Phase 5
/// Slice 20.2 S3r) EXPLICITLY empties the two remaining long-lived shares — this field's own and the
/// read executor's own — releasing the claim while this service and its introspection remain fully
/// allocated and readable. Last-share `Drop` remains only the fallback for a path that never runs the
/// default coordinator (e.g. a construction error, or the `#[cfg(test)]` injected-coordinator seam).
///
/// # Dropping without a shutdown
///
/// Each service polls its store on threads of its own. Dropping a service that was not shut down
/// can block the dropping thread for up to one second, while a poll under way ends, so async
/// callers should call [`shutdown`](crate::shutdown) first. A poll older than that is not waited
/// for: the database then stays in use until it returns.
pub struct ExecutionService {
    /// The owned facade database wrapped in an explicitly releasable cell (Q26). D7 slot 9 (Q27)
    /// will release this clone before the active-service claim; `scheduler_id()` uses the cached
    /// scalar below so it remains readable after release.
    #[allow(dead_code)]
    db: DatabaseCell,
    /// Stable scheduler identity cached at construction (Q26): `scheduler_id()` reads this scalar
    /// so it stays readable after the db cell is released.
    cached_scheduler_id: u64,
    /// A clone of `db`'s engine-wide memory governor. Pointer-identical to `db.governor()`
    /// (`MemoryGovernor::is_same` is true), so the service provably reserves against the one shared
    /// ceiling and never creates a second budget (Slice 09a).
    governor: MemoryGovernor,
    /// This service's own share of the RAII serving guard won from the database's one-active-service
    /// claim (Slice 09a), held in an explicitly releasable cell (Phase 5 Slice 20.2 S3r). D7 slot 9
    /// (`ReleaseBackend`) explicitly empties this cell once every transient/other long-lived share
    /// (read tasks, the read executor's own share, the writer thread) is already gone, releasing the
    /// underlying claim while this service remains allocated and its `.state()`/introspection stay
    /// readable. Last-cell `Drop` is only the fallback for an unreached-shutdown path. Held for
    /// ownership/fallback, not read directly (hence the leading underscore).
    _guard: ActiveServiceGuardCell,
    /// The validated server configuration (Slice 09b). Stored whole (a cheap `Clone`) so
    /// `config_fingerprint` and later slices can read it.
    config: ServerConfig,
    /// The one immutable capability snapshot (or content-free construction failure) for this
    /// serving lifetime. It is support metadata only, never a mutable query/config inventory.
    capability_snapshot_state: Arc<CapabilitySnapshotState>,
    /// The one shared active/retained query-handle registry (S3a-b). Pass 1 constructs it here;
    /// Pass 2 connects request admission to this exact instance.
    query_registry: QueryRegistry,
    /// The semaphore-bounded `spawn_blocking` read executor (Slice 10a) with its bounded FIFO admission
    /// gate (Slice 10b). Owns a clone of `db`, bounds total in-flight reads at
    /// `config.max_inflight_reads` and reserves each executing read's query budget, gates concurrent execution
    /// at `config.max_read_concurrency`, and drives each read through the one canonical
    /// `grax::drive_chunked_read` recipe. Reads enter only via [`ExecutionService::execute_read`].
    read_executor: ServerReadExecutor,
    /// The single dedicated blocking writer lane (Slice 11b). Owns a clone of `db`, a share of the
    /// serving claim, and one `grax-writer` `std::thread` draining a bounded FIFO submission queue
    /// (`config.max_write_queue_depth`); each write runs serially through the shared `WriteGate` and the
    /// one canonical `grax::drive_write_autocommit` recipe. Writes enter only via
    /// [`ExecutionService::execute_write`]. A cheap `Clone` over one shared inner (Phase 5 Slice 20.2
    /// S3p): a dedicated clone is captured by the D7 slot-7 `JoinWriter` shutdown action
    /// (`default_shutdown_coordinator`), which explicitly closes the submission sender and joins the
    /// real OS thread as the production shutdown mechanism. This field's own `Drop` retains only the
    /// last-inner safety net for a path that never runs that production action (e.g. an
    /// injected-coordinator test service) — never the production ordering/failure-reporting proof.
    writer: WriterLane,
    /// The service's one explicitly owned bounded log controller (Phase 5 Slice 20.3-Q23). D7 slot
    /// 8 (`JoinLog`) seals the controller's submission handoff, drains the channel, flushes, and
    /// joins the worker thread as the production ordering mechanism. This field retains the sealed,
    /// result-caching controller after shutdown so repeated introspection cannot recreate a channel
    /// or worker; the slot-8 action is the production authority, never the field's own `Drop`.
    /// Held for ownership, not read directly (hence the leading underscore).
    _log_controller: Arc<Mutex<BoundedLogController>>,
    /// For a hosted service, what closes that controller and the host's log at shutdown.
    hosted_logs: Option<Arc<HostedLogs>>,
    /// Watches the store and keeps the answer to whether this service is ready. The shutdown steps
    /// share it, to stop and join it.
    poller: Arc<Poller>,
    /// Fills the registry `GET /metrics` renders. The shutdown steps share it too.
    sampler: Arc<Sampler>,
    /// The slot for the operation a hosted service runs. Its shutdown joins it.
    operator: Arc<Operator>,
    /// The directory a hosted service's backups go under, once its host has given one.
    backup_root: OnceLock<PathBuf>,
    /// The service's one explicit shutdown owner (Phase 5 Slice 20.2-S3a): the S2 coordinator that
    /// drives the real, now-complete nine-step D7 shutdown (Phase 5 Slice 20.2-S3s) — every action slot
    /// has landed, live or deliberately permanent-no-op. [`ExecutionService::shutdown`] (Phase 5 Slice
    /// 20.2-S3t) is the real, now-live caller: `crate::runtime_bridge::shutdown_and_join` drives it on
    /// Tokio's blocking pool before asynchronously awaiting any HTTP/gRPC listener joins. A future host
    /// (P6) will call that bridge in turn; this field itself needs no further staging.
    shutdown_coordinator: ShutdownCoordinator,
    /// A cheap shared view of `shutdown_coordinator`'s lifecycle, cloned once at construction (Phase 5
    /// Slice 20.2-S3a). Read by [`ExecutionService::state()`] on every call (Slice 20.2-S3g) — the sole
    /// state authority; no independent copy is stored.
    lifecycle: Lifecycle,
    /// The service's one listener stop-request control (Phase 5 Slice 20.2-S3i). Constructed once
    /// per service-start call (`start`/`start_with_test_hooks` each create exactly one
    /// `StopListeners::new()`; `start_with_test_hooks_and_shutdown_coordinator` creates its own,
    /// unconnected to its caller-supplied coordinator — see `finish_start`) and threaded into
    /// `finish_start` rather than constructed there. Both HTTP (S3j's `build_http_graceful`) and
    /// gRPC (S3k's `build_grpc_graceful`) subscribe a real, independent receiver through
    /// [`ExecutionService::listener_control`]. On the two default construction paths, this field is
    /// a clone of the EXACT same `Arc<StopListenersInner>` captured by the D7 slot 1 shutdown
    /// action installed by `default_shutdown_coordinator` (Phase 5 Slice 20.2-S3m), so a real
    /// `signal_stop()` call from that action publishes to the same receivers this field's
    /// `subscribe()` hands out.
    listener_control: StopListeners,
    /// Set for a hosted service; read through [`ExecutionService::hosted_options`].
    hosted: Option<HostedOptions>,
    /// Makes [`ExecutionService::hold_answer`] find the memory ceiling full.
    #[cfg(test)]
    pub(crate) no_room_for_answers: std::sync::atomic::AtomicBool,
    /// How many answers [`ExecutionService::hold_answer`] has taken room for.
    #[cfg(test)]
    pub(crate) answers_held: std::sync::atomic::AtomicUsize,
}

/// The **process-global** monotonic request-id counter (Phase 5 Slice 16a). Deliberately a single
/// static shared by every [`ExecutionService`] in the process — not a per-service field — so ids are
/// unique across *concurrent* services (e.g. many integration tests each starting their own service):
/// a per-service counter starting at `0` would hand identical ids to parallel services, making an
/// access↔query-log correlation join ambiguous. [`ExecutionService::next_request_id`] does a
/// `fetch_add(1, Relaxed)` and formats the pre-increment value as a fixed-width hex string, so HTTP
/// and any future gRPC transport share ONE opaque id space. Cross-restart/process uniqueness remains
/// an explicit v1 non-goal (ADR-028 permits an opaque string).
static REQUEST_SEQ: AtomicU64 = AtomicU64::new(0);

impl ExecutionService {
    /// The default S2 shutdown scaffold (Phase 5 Slice 20.2-S3a; extracted as its own helper in
    /// S3h). Both production [`ExecutionService::start`] and the existing
    /// [`ExecutionService::start_with_test_hooks`] select this EXACT default; only the
    /// `#[cfg(test)]` [`ExecutionService::start_with_test_hooks_and_shutdown_coordinator`]
    /// substitutes a caller-built (gated) coordinator instead.
    ///
    /// `listener_control` is a cheap clone owned solely by this `'static` slot-1 `FnMut`; the
    /// caller retains (and later stores on the service, via `finish_start`) the original, so the
    /// closure and the service share one `Arc<StopListenersInner>` (Phase 5 Slice 20.2-S3m). Slot 1
    /// (`StopListeners`) is the real, synchronous `signal_stop()` action: both success
    /// classifications (`Signalled`, covering a never-subscribed service's retained publication,
    /// and `AlreadyStopped`) complete the D7 barrier, while `SignalStopError::DeliveryFailed` — a
    /// receiver had previously registered but none remained at publication — becomes a typed
    /// `ShutdownActionError` that the existing S2 `run_shutdown` machinery records as slot 1's
    /// first failure, continuing all later slots and publishing `Failed`. This match is
    /// exhaustive; it does not catch panics, since `run_action` already owns panic isolation.
    ///
    /// Slot 2 (`CloseAdmission`) closes nothing itself: `run_shutdown` publishes `Draining` under
    /// the lifecycle admission lock before invoking this action, and `register_work` uses that same
    /// state/lock as the sole D5 fence, so a second admission authority here would be redundant
    /// (Phase 5 Slice 20.2-S3c). It stops the readiness polls and logs the draining answer, and a
    /// hosted service turns its write record on. Slot 3 (`CancelWork`) stays a permanent no-op:
    /// `run_shutdown` calls `cancel_registered_work` before invoking this action; that core method
    /// snapshots every registered work entry's `CancellationToken` under the lifecycle state lock and
    /// cancels each outside the lock with per-token panic isolation. Slot 4 (`FinishCommits`, Phase 5
    /// Slice 20.2-S3n4) is the first live drain action: it blocks on the production
    /// `Lifecycle::wait_for_class_drained(WorkClass::Writer)` until the shared registry holds no
    /// `WorkClass::Writer` entry — conservatively the WHOLE writer class, not just plain writes, since
    /// nothing in the registry yet distinguishes a provably-past-commit dispatch job (20.3's audit).
    /// There is deliberately no timeout/deadline here (D8): a write already past the storage
    /// pre-commit check must be allowed to finish its commit/fsync however long that takes.
    ///
    /// Slot 5 (`StopScheduler`, Phase 5 Slice 20.2-S3o) is the second live action: it owns
    /// `scheduler_db`, a dedicated clone of the same shared-facade `grax::Database` the service starts
    /// with (so it addresses the ONE shared `IndexScheduler`, not a separately constructed one), and
    /// runs the facade's own documented complete stop sequence — `begin_shutdown()` (non-blocking,
    /// idempotent) immediately followed by the error-reporting `join()` (a true barrier). `join`
    /// deliberately waits out one already-acquired, bounded maintenance segment rather than tearing it
    /// down mid-transaction (D8); slot 4 above has already drained every registered `WorkClass::Writer`
    /// job by the time slot 5 runs, so only the scheduler's own autonomous maintenance work — never a
    /// foreground service writer — can still be in flight here. A returned `grax::Error` (the scheduler
    /// worker panicked) is mapped to a `ShutdownActionError` by its display text, becoming this
    /// barrier's typed `Failed` outcome without stopping the D7 loop.
    ///
    /// Slot 6 (`DrainReaders`, Phase 5 Slice 20.2-S3o6) is the third live blocking action: it captures
    /// its own dedicated clone of the same lifecycle and blocks on the generic, already-fully-general
    /// `Lifecycle::wait_for_class_drained(WorkClass::Reader)` until the shared registry holds no
    /// `WorkClass::Reader` entry. It runs after slot 3's cancellation fan-out has already asked every
    /// cooperatively cancellable Reader to stop, and — like slot 4 — it waits unbounded for every S3f
    /// Reader owner (the producer, its sink, any queued/current `ServerReadBatch`, and the returned
    /// `ServerReadHandle`) to drop; a completed producer task alone does not release the registration
    /// while any such owner remains live. The existing S2 core publishes `Stopping` only after this
    /// action returns, so a live Reader registration keeps the service `Draining`. This closure adds
    /// no callback, I/O, or second cancellation authority, and for a service started with
    /// [`ExecutionService::start`] it always returns `Ok(())`. A hosted service instead gives up at
    /// its `reader_drain` deadline and records the step as timed out, with the readers still
    /// registered.
    ///
    /// Slot 7 (`JoinWriter`, Phase 5 Slice 20.2-S3p) is the fourth live blocking action, after the
    /// slot-4 writer-work drain, slot-5 scheduler stop, and slot-6 reader drain: it owns `writer_lane`, a
    /// dedicated clone of the exact shared [`WriterLane`] stored on the service (never a newly spawned
    /// lane and never a borrow of the future service), and explicitly closes its submission sender and
    /// joins its real `grax-writer` OS thread ([`WriterLane::close`]). It reports a real writer-thread
    /// panic — mapping the writer-local [`crate::writer::WriterJoinError`]'s display text to a
    /// `ShutdownActionError`, mirroring slot 5's adapter boundary — instead of silently swallowing it as
    /// the previous no-op placeholder did. Because slot 4 has already drained every registered
    /// `WorkClass::Writer` job by the time slot 7 runs, this close/join is ordinarily the already-empty
    /// fast case; it adds no second drain, timeout, or forced thread termination (D8). Service `Drop`
    /// retains only the last-inner cleanup safety net for an unreached-shutdown path — never the
    /// production ordering/failure-reporting proof, which is this explicit action (D6).
    ///
    /// Slot 8 (`JoinLog`, Phase 5 Slice 20.3-Q23) seals the service-owned bounded log controller's
    /// submission handoff and completes its flush/join. It runs after slot 7 has closed and joined
    /// the real writer OS thread (and Q22's definitive writer-outcome events have been enqueued),
    /// and before slot 9 releases backend/claim ownership. A `BoundedLogJoinError` is mapped to a
    /// `ShutdownActionError` the same way the writer join slot adapts its error. Panic recovery
    /// remains the S2 coordinator's responsibility (Q24); this closure does not catch panics locally.
    ///
    /// Slot 9 (`ReleaseBackend`, Phase 5 Slice 20.2-S3r) is the final, fifth live action: it owns
    /// `service_guard`/`read_guard`, dedicated [`ActiveServiceGuardCell`] handles to the two long-lived
    /// shares of the database's one-active-service claim that remain by this point (the service's own
    /// share, and the read executor's own permanent share — every transient read-task share is already
    /// gone via slot 6's drain, and the writer thread's share is already gone via slot 7's join). It
    /// explicitly releases both cells, which — since no other share remains — drops the final
    /// `Arc<ActiveServiceGuard>` and clears the underlying claim, all while this service, its read
    /// executor, and their introspection remain fully allocated and readable. This is infallible
    /// (dropping an `Option::take()`'d value has no error case) and idempotent (a repeat release finds
    /// an already-empty cell and does nothing). For a service started with
    /// [`ExecutionService::start`] the step still fails if a readiness poll has not returned within
    /// its limit, or a readiness thread had panicked; the shares are released in both cases. A
    /// hosted service instead closes the database (`Release`), which can fail the step and keep
    /// what it did not close; it can reach this slot with readers still registered.
    ///
    /// This is the complete, final nine-slot production D7 table (Phase 5 Slice 20.2-S3s): every slot
    /// action is implemented, so nothing here remains a staged placeholder — the permanent no-op
    /// (slot 3) is a deliberate final decision, not unfinished work.
    ///
    /// `lifecycle` is received rather than constructed here (Phase 5 Slice 20.2-S3s), so a caller can
    /// supply a hook-wired one (via `Lifecycle::new_with_test_event_sender`) and observe this EXACT
    /// production action table's real `TestEvent`s — the same instrumentation slot 4/6's own focused
    /// tests already rely on for an INJECTED coordinator, now available for the real default one too.
    /// Production `start`/`start_with_test_hooks` both simply pass a fresh `Lifecycle::new()`, identical
    /// to this function's previous internal construction: dedicated clones are still captured by both
    /// the slot-4 `FinishCommits` closure above and the slot-6 `DrainReaders` closure below, and the
    /// original is still threaded into `ShutdownCoordinator::new` below, so both closures and the
    /// coordinator (and, via `finish_start`, the service) all share the identical `LifecycleInner`.
    #[allow(clippy::too_many_arguments)]
    fn default_shutdown_coordinator(
        lifecycle: Lifecycle,
        listener_control: StopListeners,
        scheduler_db: Database,
        writer_lane: WriterLane,
        log_controller: Arc<Mutex<BoundedLogController>>,
        read_db_cell: DatabaseCell,
        service_db_cell: DatabaseCell,
        service_guard: ActiveServiceGuardCell,
        read_guard: ActiveServiceGuardCell,
        write_record: Option<Arc<WriteRecord>>,
        hosted: Option<HostedOptions>,
        hosted_logs: Option<Arc<HostedLogs>>,
        poller: Arc<Poller>,
        sampler: Arc<Sampler>,
        operator: Arc<Operator>,
    ) -> ShutdownCoordinator {
        let drain = hosted.map(|options| {
            Arc::new(ReaderDrain::new(
                lifecycle.clone(),
                options.deadlines.reader_drain,
            ))
        });
        let reader_drain = drain.clone();
        // A hosted service keeps track of what must finish before anything is closed; its steps
        // run whatever an earlier step left unfinished.
        let durable = write_record.clone().map(|record| {
            DurableWork::new(
                lifecycle.clone(),
                service_db_cell.clone(),
                service_guard.clone(),
                writer_lane.clone(),
                record,
                operator,
            )
        });
        let (commits, scheduler, readers) = (durable.clone(), durable.clone(), durable.clone());
        let (writer, log) = (durable.clone(), durable.clone());
        // A hosted service closes the database; an embedded one only lets go of its own shares.
        let release = durable.clone().zip(hosted).map(|(durable, options)| {
            Arc::new(Release::new(
                durable,
                read_db_cell.clone(),
                read_guard.clone(),
                options.close_limits,
                Arc::clone(&poller),
                Arc::clone(&sampler),
            ))
        });
        let late_close = durable
            .clone()
            .zip(drain)
            .zip(hosted_logs.clone())
            .zip(release.clone())
            .zip(write_record.clone())
            .map(|((((durable, drain), logs), release), record)| {
                Arc::new(LateCloser::new(durable, drain, logs, release, record))
            });
        let close = release.clone();
        let close_logs = hosted_logs.clone();
        let scheduler_db = durable.is_none().then_some(scheduler_db);
        let close_admission_lifecycle = lifecycle.clone();
        let close_admission_record = write_record.clone();
        let finish_commits_lifecycle = lifecycle.clone();
        let drain_readers_lifecycle = lifecycle.clone();
        let stopping_poller = Arc::clone(&poller);
        let stopping_sampler = Arc::clone(&sampler);
        let shutdown_actions = ShutdownActions::new(
            Box::new(move || match listener_control.signal_stop() {
                Ok(SignalStopOutcome::Signalled | SignalStopOutcome::AlreadyStopped) => Ok(()),
                Err(error) => Err(ShutdownActionError::new(error.to_string())),
            }), // StopListeners
            // CloseAdmission closes nothing itself: `run_shutdown` publishes `Draining` under the
            // lifecycle admission lock before invoking this action, and `register_work` uses that
            // same state/lock as the sole D5 fence. Do not add a second admission authority here. A
            // hosted service turns its write record on, which needs the seal.
            Box::new(move || {
                // No poll starts from here on, and the draining answer is logged.
                stopping_poller.stop_for_shutdown();
                stopping_sampler.stop();
                if let Some(record) = &close_admission_record {
                    record.turn_on_if_sealed(&close_admission_lifecycle);
                }
                Ok(())
            }), // CloseAdmission
            // CancelWork is deliberately a permanent no-op: `run_shutdown` calls `cancel_registered_work`
            // before invoking this action; it snapshots every registered work entry's `CancellationToken`
            // under the lifecycle state lock, then cancels each outside the lock with per-token panic
            // isolation. Do not add a second cancellation authority here.
            Box::new(|| Ok(())), // CancelWork
            Box::new(move || {
                match &commits {
                    Some(durable) => durable.drain_commits(),
                    None => finish_commits_lifecycle.wait_for_class_drained(WorkClass::Writer),
                }
                Ok(())
            }), // FinishCommits
            // StopScheduler (Phase 5 Slice 20.2-S3o): request shutdown, THEN block on the true `join`
            // barrier — that order is mandatory (`begin_shutdown` is idempotent/monotonic even after a
            // panic, so requesting it again here is always safe and `join` always returns the retained
            // terminal result). No timeout, no local panic catch, and no `close()` (which would swallow
            // the join result): `run_action` remains the sole panic boundary and `run_shutdown` remains
            // the sole failure/barrier authority.
            Box::new(move || {
                if let Some(durable) = &scheduler {
                    return durable.join_scheduler().map_err(ShutdownActionError::new);
                }
                let Some(db) = &scheduler_db else {
                    return Ok(());
                };
                db.begin_shutdown();
                db.join()
                    .map_err(|error| ShutdownActionError::new(error.to_string()))
            }), // StopScheduler
            // A hosted service gives up on a reader at its deadline; the reader keeps its own shares
            // of the database. Commits, above, are never given up on.
            Box::new(move || {
                if let Some(durable) = &readers {
                    let _ = durable.join_scheduler();
                }
                let Some(drain) = &reader_drain else {
                    drain_readers_lifecycle.wait_for_class_drained(WorkClass::Reader);
                    return Ok(());
                };
                drain.run()
            }), // DrainReaders
            // JoinWriter (Phase 5 Slice 20.2-S3p): explicitly close the dedicated writer-lane clone's
            // submission sender and join its real `grax-writer` OS thread. `writer_lane` is a cheap
            // `Clone` over the same shared inner as the service's own `writer` field, so this closes and
            // joins the EXACT lane the service uses — never a separately spawned one. A real thread
            // panic surfaces as the writer-local `WriterJoinError`, whose display text becomes this
            // barrier's typed `ShutdownActionError` (mirroring slot 5's adapter boundary) rather than
            // being silently swallowed.
            Box::new(move || match &writer {
                Some(durable) => durable.join_writer().map_err(ShutdownActionError::new),
                None => writer_lane
                    .close()
                    .map_err(|error| ShutdownActionError::new(error.to_string())),
            }), // JoinWriter
            // JoinLog (Phase 5 Slice 20.3-Q23): seal the service-owned bounded log controller's
            // submission handoff, drain the channel, flush, and join the worker thread. Runs after slot
            // 7 has joined the writer (and Q22's definitive writer-outcome events are enqueued), and
            // before slot 9 releases backend/claim ownership. A poisoned cell lock or a
            // `BoundedLogJoinError` becomes a `ShutdownActionError` at this adapter boundary, mirroring
            // slot 7's writer adapter. Panic recovery remains the S2 coordinator's responsibility (Q24).
            Box::new(move || {
                if let Some(durable) = &log {
                    let _ = durable.join_writer();
                    if !durable.settled() {
                        // Defensive: the earlier steps leave no way to get here with work unfinished.
                        return Err(ShutdownActionError::new("durable work is unfinished"));
                    }
                }
                // A hosted service's logs are closed on threads of their own, within a limit.
                if let Some(logs) = &close_logs {
                    return logs.close_step();
                }
                let mut guard = log_controller
                    .lock()
                    .map_err(|_| ShutdownActionError::new("log controller mutex poisoned"))?;
                guard.seal();
                guard
                    .flush_and_join()
                    .map_err(|error: BoundedLogJoinError| {
                        ShutdownActionError::new(error.to_string())
                    })
            }), // JoinLog
            // ReleaseBackend (Q27): release both db clones first, then both guard shares. That order
            // is required: `DatabaseCell::acquire` takes a guard share while it holds a database
            // cell, and relies on that database cell being emptied before any guard cell is.
            // Db releases first: by slot-9 entry, admission is sealed and every writer is drained, so
            // no new database clone can be taken. A hosted drain that timed out leaves readers
            // registered, each holding its own database and guard shares. Guard releases last:
            // db.is_serving() stays true during the db-clone teardown, clearing only when the last
            // Arc<Guard> drops. A hosted service closes the database between the two (`Release`).
            Box::new(move || {
                // A hosted release ends both readers itself, once the durable work is done.
                if let Some(release) = &close {
                    return release.run();
                }
                // They end first: a read under way holds the database.
                let sampled = sampler.join();
                let ended = poller.join();
                read_db_cell.release();
                service_db_cell.release();
                read_guard.release();
                service_guard.release();
                if !ended {
                    return Err(ShutdownActionError::new(
                        "a readiness poll still holds the database",
                    ));
                }
                if !sampled {
                    return Err(ShutdownActionError::new(
                        "a metrics sample still holds the database",
                    ));
                }
                if poller.panicked() {
                    return Err(ShutdownActionError::new("a readiness thread panicked"));
                }
                Ok(())
            }), // ReleaseBackend
        );
        let coordinator = ShutdownCoordinator::new(lifecycle, shutdown_actions);
        if let Some(record) = write_record {
            coordinator.report_writes_from(record);
        }
        if let Some(durable) = durable {
            coordinator.track_durable_work(durable);
        }
        if let Some(release) = release {
            coordinator.track_release(release);
        }
        if let Some(logs) = hosted_logs {
            coordinator.track_logs(logs);
        }
        if let Some(late_close) = late_close {
            coordinator.track_late_close(late_close);
        }
        coordinator
    }

    /// Shared post-claim precondition for every `start*` entry point (Phase 5 Slice 20.2): refuse with
    /// `Error::SchedulerStopped` if a service has ALREADY fully started on this exact `db` handle
    /// before (`db.has_ever_started_service()`) and its shared index scheduler is no longer `Running`.
    /// D7 slot 5 (`StopScheduler`) permanently joins that scheduler's one worker thread — only a fresh
    /// `Database::open`/`create` spawns a new one — so admitting a second "Running" service over it
    /// would let it accept index build/drop DDL that can never actually execute.
    ///
    /// Deliberately scoped to a REUSED handle, not a scheduler merely never-yet-driven by any service:
    /// `has_ever_started_service()` is set only once a full prior `start*` call already succeeded (see
    /// `finish_start`), not merely on a won claim — an earlier claim attempt that then failed config
    /// validation never sets it. This preserves the existing test technique of deliberately stopping a
    /// scheduler BEFORE a database's very first `start*` call to force deterministic stuck-`Building`
    /// DDL states (e.g. `http_index_wrapper_commit_truthful_at_min_floor`), which must keep succeeding.
    ///
    /// Applied uniformly by `start`, `start_with_test_hooks_and_lifecycle`, and
    /// `start_with_test_hooks_and_shutdown_coordinator` — a test-hook-constructed service must not be
    /// able to recreate the dead-scheduler hole a production-only check would miss.
    fn check_scheduler_live(db: &Database) -> grax::Result<()> {
        if db.has_ever_started_service() && db.scheduler_state() != grax::SchedulerState::Running {
            return Err(grax::Error::SchedulerStopped);
        }
        Ok(())
    }

    /// Resolve or create one service-owned [`BoundedLogController`], wrap it in the private shared
    /// cell, build the real `default_shutdown_coordinator` around a clone, and assemble the service
    /// via `finish_start` (Phase 5 Slice 20.3-Q23). Called by every entry point that uses the default
    /// nine-slot coordinator: production `start` and `start_with_test_hooks_and_lifecycle` pass
    /// `None` (controller is constructed from the service's own governor), while the test-only
    /// `start_with_test_hooks_and_controller` passes `Some(controller)` (caller-supplied for
    /// deterministic test observation). `start_with_test_hooks_and_shutdown_coordinator` does NOT
    /// call `start_impl` (its injected coordinator replaces the full D7 table).
    #[allow(clippy::too_many_arguments)]
    fn start_impl(
        controller: Option<BoundedLogController>,
        db: Database,
        governor: MemoryGovernor,
        service_guard: ActiveServiceGuardCell,
        config: ServerConfig,
        capability_snapshot_state: Arc<CapabilitySnapshotState>,
        read_executor: ServerReadExecutor,
        writer: WriterLane,
        lifecycle: Lifecycle,
        listener_control: StopListeners,
        hosted: Option<HostedOptions>,
    ) -> grax::Result<Arc<ExecutionService>> {
        // Resolve injected or construct a default controller from the service's own governor.
        // Map Q21 construction errors to the existing grax error variants.
        let controller = match controller {
            Some(c) => c,
            None => {
                BoundedLogController::new(&governor, LogConfig::default()).map_err(|e| match e {
                    BoundedLogStartError::ResourceLimit(e) => grax::Error::Resource(e),
                    BoundedLogStartError::Spawn(e) => {
                        grax::Error::Storage(grax_storage::StorageError::Io(e.to_string()))
                    }
                })?
            }
        };
        // Wrap in Arc<Mutex<>> for shared ownership between the service field and the slot-8 closure.
        let log_controller = Arc::new(Mutex::new(controller));
        // Its closing thread is started now: a shutdown must not depend on starting one.
        let hosted_logs = hosted
            .map(|options| {
                HostedLogs::start(log_controller.clone(), options.deadlines.log_join).map(Arc::new)
            })
            .transpose()
            .map_err(|e| grax::Error::Storage(grax_storage::StorageError::Io(e.to_string())))?;
        let read_guard = read_executor.guard_cell();
        let read_db_cell = read_executor.db_cell();
        // Consume bare db into a DatabaseCell; extract scheduler_db for slot 5 first (Q27).
        let scheduler_db = db.clone();
        let service_db_cell = DatabaseCell::new(db);
        let service_db_for_slot9 = service_db_cell.clone();
        let write_record = hosted.is_some().then(|| writer.write_record());
        let join_limit = hosted.map_or_else(
            || ShutdownDeadlines::default().reader_drain,
            |options| options.deadlines.reader_drain,
        );
        let poller = Poller::new(lifecycle.clone(), join_limit);
        let sampler = Sampler::new(join_limit);
        let operator = Arc::<Operator>::default();
        let shutdown_coordinator = Self::default_shutdown_coordinator(
            lifecycle,
            listener_control.clone(),
            scheduler_db,
            writer.clone(),
            log_controller.clone(),
            read_db_cell,
            service_db_for_slot9,
            service_guard.clone(),
            read_guard,
            write_record,
            hosted,
            hosted_logs.clone(),
            Arc::clone(&poller),
            Arc::clone(&sampler),
            Arc::clone(&operator),
        );
        poller
            .watch(read_executor.db_cell(), read_executor.guard_cell())
            .and_then(|()| sampler.watch(read_executor.db_cell(), read_executor.guard_cell()))
            .map_err(|e| grax::Error::Storage(grax_storage::StorageError::Io(e.to_string())))?;
        #[cfg(any(test, feature = "host-selectors"))]
        if hosted.is_some() {
            crate::hosted::start_panic_point();
        }
        Self::finish_start(
            hosted_logs,
            service_db_cell,
            governor,
            service_guard,
            config,
            capability_snapshot_state,
            read_executor,
            writer,
            log_controller,
            shutdown_coordinator,
            listener_control,
            hosted,
            poller,
            sampler,
            operator,
        )
    }

    /// Assemble a successfully constructed service and install the process panic hook immediately
    /// before making the service usable. Production `start`, `start_with_test_hooks`, and the
    /// `#[cfg(test)]` `start_with_test_hooks_and_shutdown_coordinator` all converge here only after
    /// their fallible claim, validation, and writer-thread construction have succeeded — differing
    /// in WHICH `ShutdownCoordinator` the caller selected (Phase 5 Slice 20.2-S3h):
    /// `lifecycle` is derived from that exact coordinator, so `ExecutionService::state()` can never
    /// read a second, independently constructed `Lifecycle`.
    ///
    /// `listener_control` is now received rather than constructed here (Phase 5 Slice 20.2-S3m), so
    /// callers control its identity: `start` and `start_with_test_hooks` each construct one
    /// `StopListeners::new()`, clone it into `default_shutdown_coordinator`'s slot-1 action, and
    /// move the original in here — giving the stored field and the live shutdown action the exact
    /// same `Arc<StopListenersInner>`. `start_with_test_hooks_and_shutdown_coordinator` instead
    /// constructs its own `StopListeners::new()`, unconnected to its caller-supplied coordinator,
    /// since its injected coordinator's slot 1 is intentionally caller-owned test instrumentation
    /// that does not call `signal_stop()`.
    ///
    /// `guard` is now an [`ActiveServiceGuardCell`] rather than a bare `Arc<ActiveServiceGuard>`
    /// (Phase 5 Slice 20.2-S3r), so D7 slot 9 can later explicitly empty it (via a clone captured into
    /// `default_shutdown_coordinator` before this call) while the stored `ExecutionService` remains
    /// fully allocated and readable — never relying on this field's own eventual `Drop` for production
    /// ordering/observability.
    #[allow(clippy::too_many_arguments)]
    fn finish_start(
        hosted_logs: Option<Arc<HostedLogs>>,
        db: DatabaseCell,
        governor: MemoryGovernor,
        guard: ActiveServiceGuardCell,
        config: ServerConfig,
        capability_snapshot_state: Arc<CapabilitySnapshotState>,
        read_executor: ServerReadExecutor,
        writer: WriterLane,
        log_controller: Arc<Mutex<BoundedLogController>>,
        shutdown_coordinator: ShutdownCoordinator,
        listener_control: StopListeners,
        hosted: Option<HostedOptions>,
        poller: Arc<Poller>,
        sampler: Arc<Sampler>,
        operator: Arc<Operator>,
    ) -> grax::Result<Arc<ExecutionService>> {
        let query_registry =
            QueryRegistry::for_service(&config).map_err(grax::Error::InvalidServerConfig)?;
        // Use a transient clone to call mark_service_started and scheduler_id (Q27).
        let init_db = db.clone_db();
        init_db.mark_service_started();
        let cached_scheduler_id = init_db.scheduler_id();
        drop(init_db);
        let lifecycle = shutdown_coordinator.lifecycle();
        let service = Arc::new(ExecutionService {
            db,
            governor,
            cached_scheduler_id,
            _guard: guard,
            config,
            capability_snapshot_state,
            query_registry,
            read_executor,
            writer,
            _log_controller: log_controller,
            hosted_logs,
            poller,
            sampler,
            operator,
            backup_root: OnceLock::new(),
            shutdown_coordinator,
            lifecycle,
            listener_control,
            hosted,
            #[cfg(test)]
            no_room_for_answers: Default::default(),
            #[cfg(test)]
            answers_held: Default::default(),
        });
        // The process-global hook chains the one installed before it, and redacts a panic on a
        // thread named `grax-` something. `Once` makes later installations no-ops.
        install_sanitizing_panic_hook();
        Ok(service)
    }

    /// Start the single execution service for `db` under `config`, returning a shared
    /// `Arc<ExecutionService>`.
    ///
    /// **Claim, then scheduler liveness, then validate (Slice 09 ruling #1; extended Phase 5 Slice
    /// 20.2).** The order is: derive the config fingerprint, CLAIM the database's one serving slot,
    /// VERIFY a prior owning service didn't leave its shared index scheduler permanently stopped
    /// (`check_scheduler_live`), then VALIDATE the config. A second `start` on the same database — for
    /// ANY config, valid or not — is refused with `Error::Core(CoreError::AlreadyServing)` before any
    /// other check runs. If validation then fails, the just-won `guard` drops inside this function
    /// (RAII releases the claim), so a later valid `start` succeeds.
    ///
    /// Consumes `db` by value (ruling #5 — the service owns it). A caller that needs to keep
    /// observing the database after starting passes a `db.clone()`.
    ///
    /// A shutdown that fails to release the database can leave a thread still reading the store.
    /// Do not then end the process by returning from `main` or calling `std::process::exit` while
    /// that read may be running: the exit handlers destroy data the storage engine uses, and a
    /// thread inside the engine can crash with a segmentation fault (seen on Linux).
    ///
    /// The first successful start installs the process panic hook, if nothing has yet. Once the hook
    /// is installed, a panic on a thread whose name starts with `grax-` (reserved for Grax) writes
    /// only the thread and the code location to standard error and does not reach a panic hook the
    /// embedding program installed earlier. Other threads are unaffected, and a runtime you build is
    /// yours. Such a panic before the installation still reaches that hook.
    ///
    /// # Errors
    /// - `Error::Core(CoreError::AlreadyServing)` (code `AlreadyServing`) if a service is already
    ///   active on `db`.
    /// - `Error::SchedulerStopped` (code `SchedulerStopped`) if a prior service already ran on this
    ///   exact `db` handle and its scheduler is no longer running; open a fresh `Database` handle
    ///   instead of reusing this one.
    /// - `Error::InvalidServerConfig(_)` (code `InvalidConfiguration`) if `config` fails ADR-070
    ///   reject-before-serving validation against `db.memory_capacity()`.
    pub fn start(db: Database, config: ServerConfig) -> grax::Result<Arc<ExecutionService>> {
        Self::start_with_capability_snapshot_state(
            db,
            config,
            production_capability_snapshot_state(),
            None,
        )
    }

    /// [`ExecutionService::start`] for a host process that needs a bounded, reported shutdown.
    ///
    /// Its shutdown also closes the database, within `options.close_limits`, and reports what became
    /// of it in [`ShutdownReport::release_status`](crate::ShutdownReport::release_status). Drop every
    /// clone of `db` before shutting down: the close needs the only one.
    ///
    /// The shutdown also seals the database for good, on every clone, a retained one included. A new
    /// compaction or backup is refused as cancelled, a compaction that has not yet closed reads ends
    /// the same way when it gets there, and no index-building tick starts, until a new open.
    ///
    /// Installs the panic hook as `start` does.
    ///
    /// # Errors
    /// Those of [`ExecutionService::start`], and `Error::InvalidServerConfig(_)` if a deadline in
    /// `options` is outside 1 ms to 1 h.
    pub fn start_hosted(
        db: Database,
        config: ServerConfig,
        options: HostedOptions,
    ) -> grax::Result<Arc<ExecutionService>> {
        Self::start_with_capability_snapshot_state(
            db,
            config,
            production_capability_snapshot_state(),
            Some(options),
        )
    }

    /// The shared production construction path, parameterized only for capability-state fault
    /// injection in crate tests. The supplied state is already content-free and immutable.
    fn start_with_capability_snapshot_state(
        db: Database,
        config: ServerConfig,
        capability_snapshot_state: Arc<CapabilitySnapshotState>,
        hosted: Option<HostedOptions>,
    ) -> grax::Result<Arc<ExecutionService>> {
        // 1. Derive the diagnostic fingerprint (Slice 09b); this never fails.
        let fingerprint = config.fingerprint();
        // 2. CLAIM the one serving slot BEFORE validating (ruling #1). On refusal the `?` returns
        //    here with the moved `db` dropped and the claim untouched, so `AlreadyServing` surfaces
        //    before any validation or allocation runs.
        let guard = db.try_claim_service(fingerprint)?;
        // 3. VERIFY a prior owning service didn't leave the shared scheduler permanently stopped
        //    (Phase 5 Slice 20.2; see `check_scheduler_live`). On refusal the just-won `guard` drops
        //    here (RAII release), leaving the database idle for a later valid start on a freshly
        //    reopened handle.
        Self::check_scheduler_live(&db)?;
        // 4. VALIDATE against the live capacity. On `Err`, the `?` drops `guard` here (RAII release),
        //    so a failed start leaves the database idle for a later valid start.
        config.validate(&db.memory_capacity())?;
        if let Some(options) = &hosted {
            options.deadlines.validate()?;
        }
        // 5. Reuse the database's governor by cloning the shared `Arc` (pointer-identical; never a
        //    second budget). Wrap the just-won serving guard in an `Arc` so its lifetime can extend
        //    past this service to cover in-flight reads (Slice 10a): during ordered shutdown (D7), slot
        //    9 (`ReleaseBackend`, Phase 5 Slice 20.2 S3r) explicitly releases the service's and read
        //    executor's own long-lived shares once every transient read-task/writer-thread share is
        //    already gone — the claim's eventual last-share `Drop` remains only the fallback for a path
        //    that never runs the default coordinator.
        let governor = db.governor().clone();
        let guard = Arc::new(guard);
        // 6. Build the read executor over a clone of the same `db` (one shared TxnRegistry/governor) and
        //    a clone of the claim share, from the validated `config`: the execution semaphore
        //    (`max_read_concurrency`) + the bounded FIFO admission gate (`max_inflight_reads`,
        //    `min_per_query_budget`, the pointer-identical governor — Slice 10b). All bounds were just
        //    validated (non-zero, within tokio's maxima), so the constructors never see a panic-inducing
        //    argument.
        let read_executor = ServerReadExecutor::new(db.clone(), &config, Arc::clone(&guard));
        // 7. Build the single dedicated blocking writer lane (Slice 11b) over another clone of the same
        //    `db` (one shared TxnRegistry/scheduler/governor) and a clone of the claim share, from the
        //    validated `config` (`max_write_queue_depth` was just validated non-zero / within the lane
        //    maximum, so its `sync_channel` is never a rendezvous channel). Spawning the `grax-writer`
        //    thread is fallible; on failure the `?` drops every just-cloned claim share (RAII release),
        //    leaving the database idle for a later valid start.
        let writer = WriterLane::new(db.clone(), &config, Arc::clone(&guard))?;
        // 8. Move — not clone — the now-last-remaining `Arc<ActiveServiceGuard>` into an explicitly
        //    releasable cell (Phase 5 Slice 20.2-S3r): `read_executor`/`writer` already hold their OWN
        //    clones (taken above, before this move), so this is the service's own share.
        let service_guard = ActiveServiceGuardCell::new(guard);
        // 9. Build listener control, resolve/create the bounded log controller (Q23), build the default
        //    coordinator, and assemble the service. `start_impl(None, ...)` creates a default controller
        //    from this service's governor and wires it into slot 8 of the real default coordinator.
        let listener_control = StopListeners::new();
        Self::start_impl(
            None,
            db,
            governor,
            service_guard,
            config,
            capability_snapshot_state,
            read_executor,
            writer,
            Lifecycle::new(),
            listener_control,
            hosted,
        )
    }

    /// Start through the normal production path with an already-sanitized immutable capability
    /// state. Raw candidate facts never cross this seam.
    #[cfg(test)]
    pub(crate) fn start_with_test_capability_snapshot_state(
        db: Database,
        config: ServerConfig,
        capability_snapshot_state: Arc<CapabilitySnapshotState>,
    ) -> grax::Result<Arc<ExecutionService>> {
        Self::start_with_capability_snapshot_state(db, config, capability_snapshot_state, None)
    }

    /// [`ExecutionService::start`] with deterministic read/writer hooks installed. This test-only
    /// constructor deliberately preserves the production claim-before-validate order, shared
    /// governor, and executor/lane construction; only the two injected hooks differ. Delegates to
    /// [`ExecutionService::start_with_test_hooks_and_lifecycle`] (Phase 5 Slice 20.2-S3s) with a fresh
    /// `Lifecycle::new()` — identical to this function's previous internal construction.
    #[cfg(test)]
    pub(crate) fn start_with_test_hooks(
        db: Database,
        config: ServerConfig,
        read_hook: TestHook,
        writer_hook: WriterHook,
    ) -> grax::Result<Arc<ExecutionService>> {
        Self::start_with_test_hooks_and_lifecycle(
            db,
            config,
            read_hook,
            writer_hook,
            Lifecycle::new(),
        )
    }

    /// [`ExecutionService::start_with_test_hooks`] over the real default nine-slot production action
    /// table, but with a CALLER-SUPPLIED [`Lifecycle`] instead of a fresh `Lifecycle::new()` (Phase 5
    /// Slice 20.2-S3s). This is the shared construction body `start_with_test_hooks` itself now
    /// delegates to; it exists so a caller can supply a hook-wired lifecycle (via
    /// `Lifecycle::new_with_test_event_sender`) and observe this EXACT production `default_shutdown_coordinator`
    /// table's real `TestEvent`s — never a second, behaviorally different coordinator. Every other
    /// construction step (the claim-then-scheduler-liveness-then-validate order via
    /// `check_scheduler_live`, shared governor, executor/lane/guard-cell wiring, listener control) is
    /// byte-for-byte the prior `start_with_test_hooks` body.
    #[cfg(test)]
    pub(crate) fn start_with_test_hooks_and_lifecycle(
        db: Database,
        config: ServerConfig,
        read_hook: TestHook,
        writer_hook: WriterHook,
        lifecycle: Lifecycle,
    ) -> grax::Result<Arc<ExecutionService>> {
        Self::start_hooked(db, config, read_hook, writer_hook, lifecycle, None, None)
    }

    /// A hosted service with a writer hook and the production action table.
    #[cfg(test)]
    pub(crate) fn start_hosted_with_writer_hook(
        db: Database,
        config: ServerConfig,
        writer_hook: WriterHook,
    ) -> grax::Result<Arc<ExecutionService>> {
        Self::start_hooked(
            db,
            config,
            TestHook::default(),
            writer_hook,
            Lifecycle::new(),
            Some(HostedOptions::default()),
            None,
        )
    }

    #[cfg(test)]
    pub(crate) fn start_hooked(
        db: Database,
        config: ServerConfig,
        read_hook: TestHook,
        writer_hook: WriterHook,
        lifecycle: Lifecycle,
        hosted: Option<HostedOptions>,
        controller: Option<BoundedLogController>,
    ) -> grax::Result<Arc<ExecutionService>> {
        let fingerprint = config.fingerprint();
        let guard = db.try_claim_service(fingerprint)?;
        Self::check_scheduler_live(&db)?;
        config.validate(&db.memory_capacity())?;
        let governor = db.governor().clone();
        let guard = Arc::new(guard);
        let read_executor =
            ServerReadExecutor::new_with_hook(db.clone(), &config, Arc::clone(&guard), read_hook);
        let writer =
            WriterLane::new_with_hook(db.clone(), &config, Arc::clone(&guard), writer_hook)?;
        // Delegate to `start_impl(None, ...)` to resolve/create the default bounded log controller
        // (Q23) and wire it into the real default nine-slot coordinator. This is the same path as
        // production `start`, differing only in the hook-aware executor/lane and the supplied lifecycle.
        let service_guard = ActiveServiceGuardCell::new(guard);
        let listener_control = StopListeners::new();
        Self::start_impl(
            controller,
            db,
            governor,
            service_guard,
            config,
            production_capability_snapshot_state(),
            read_executor,
            writer,
            lifecycle,
            listener_control,
            hosted,
        )
    }

    /// [`ExecutionService::start_with_test_hooks_and_lifecycle`] with a caller-supplied Q21
    /// [`BoundedLogController`] in place of the default stderr controller (Phase 5 Slice 20.3-Q23).
    /// The injected controller is passed to `start_impl(Some(controller), ...)` so slot 8 of the
    /// real default coordinator seals, flushes, and joins the caller's controller rather than one
    /// backed by stderr. Provides Q23 test evidence: the controller writer can record exactly which
    /// signals are live at flush time and whether the database claim is still active.
    #[cfg(test)]
    pub(crate) fn start_with_test_hooks_and_controller(
        db: Database,
        config: ServerConfig,
        read_hook: TestHook,
        writer_hook: WriterHook,
        lifecycle: Lifecycle,
        controller: BoundedLogController,
    ) -> grax::Result<Arc<ExecutionService>> {
        let fingerprint = config.fingerprint();
        let guard = db.try_claim_service(fingerprint)?;
        Self::check_scheduler_live(&db)?;
        config.validate(&db.memory_capacity())?;
        let governor = db.governor().clone();
        let guard = Arc::new(guard);
        let read_executor =
            ServerReadExecutor::new_with_hook(db.clone(), &config, Arc::clone(&guard), read_hook);
        let writer =
            WriterLane::new_with_hook(db.clone(), &config, Arc::clone(&guard), writer_hook)?;
        let service_guard = ActiveServiceGuardCell::new(guard);
        let listener_control = StopListeners::new();
        Self::start_impl(
            Some(controller),
            db,
            governor,
            service_guard,
            config,
            production_capability_snapshot_state(),
            read_executor,
            writer,
            lifecycle,
            listener_control,
            None,
        )
    }

    /// [`ExecutionService::start_with_test_hooks`] with a caller-supplied [`ShutdownCoordinator`] in
    /// place of the default coordinator (Phase 5 Slice 20.2-S3h): converges on the identical
    /// claim-then-scheduler-liveness-then-validate order (`check_scheduler_live`) and hook-aware
    /// executor/lane construction, differing only in which
    /// coordinator `finish_start` stores — so the injected coordinator's `Lifecycle` is, BY
    /// CONSTRUCTION, the exact one `ExecutionService::lifecycle`/`state()` reads (never a second,
    /// independently constructed lifecycle on the test service). Lets
    /// `service::phase5_tests::close_vs_register_outcome_table` install the S2 lock/action gates from
    /// `crate::lifecycle` (via `ShutdownCoordinator::new_with_admission_test_hook`) around a real,
    /// fully wired service rather than a bare coordinator.
    #[cfg(test)]
    pub(crate) fn start_with_test_hooks_and_shutdown_coordinator(
        db: Database,
        config: ServerConfig,
        read_hook: TestHook,
        writer_hook: WriterHook,
        shutdown_coordinator: ShutdownCoordinator,
    ) -> grax::Result<Arc<ExecutionService>> {
        let fingerprint = config.fingerprint();
        let guard = db.try_claim_service(fingerprint)?;
        Self::check_scheduler_live(&db)?;
        config.validate(&db.memory_capacity())?;
        let governor = db.governor().clone();
        let guard = Arc::new(guard);
        let read_executor =
            ServerReadExecutor::new_with_hook(db.clone(), &config, Arc::clone(&guard), read_hook);
        let writer =
            WriterLane::new_with_hook(db.clone(), &config, Arc::clone(&guard), writer_hook)?;
        // This test-only path deliberately does NOT call `default_shutdown_coordinator`: its
        // callers install their own S2 admission-gate coordinator, whose slot 1 is intentionally
        // caller-owned test instrumentation and never calls `signal_stop()`. Its `StopListeners` is
        // therefore its own fresh control, unconnected to the caller-supplied coordinator's slot 1.
        // Likewise (Phase 5 Slice 20.2-S3r), the guard is wrapped in its own cell but no clone is
        // handed to any action: the supplied coordinator's slot 9 is intentionally caller-owned no-op
        // test instrumentation, so this cell (like the read executor's own) releases only via its
        // normal last-clone `Drop` fallback if this test path never runs the production release.
        // Q23: Construct one default controller for the service field. Its cell is NOT cloned into the
        // caller-supplied coordinator — that coordinator has no real slot-8 action. The controller
        // is sealed/joined (if at all) only through the injected coordinator's actual action, which is
        // a no-op in all current callers.
        let log_controller = Arc::new(Mutex::new(
            BoundedLogController::new(&governor, LogConfig::default()).map_err(|e| match e {
                BoundedLogStartError::ResourceLimit(e) => grax::Error::Resource(e),
                BoundedLogStartError::Spawn(e) => {
                    grax::Error::Storage(grax_storage::StorageError::Io(e.to_string()))
                }
            })?,
        ));
        let listener_control = StopListeners::new();
        let service_guard = ActiveServiceGuardCell::new(guard);
        // Q27: finish_start now accepts DatabaseCell; wrap db (no cell clone into coordinator here).
        let service_db_cell = DatabaseCell::new(db);
        // Not started: the caller's coordinator has no step that ends one. It reads that
        // coordinator's lifecycle, so what it answers is this service's state.
        let poller = Poller::new(shutdown_coordinator.lifecycle(), std::time::Duration::ZERO);
        Self::finish_start(
            None,
            service_db_cell,
            governor,
            service_guard,
            config,
            production_capability_snapshot_state(),
            read_executor,
            writer,
            log_controller,
            shutdown_coordinator,
            listener_control,
            None,
            poller,
            Sampler::new(std::time::Duration::ZERO),
            Arc::default(),
        )
    }

    /// Generate the next opaque correlation id for a request entering this service (Phase 5 Slice
    /// 16a). A monotonic `fetch_add(1, Relaxed)` on the **process-global** [`REQUEST_SEQ`] counter,
    /// formatted as a fixed-width 16-digit hex string. Called once at the transport handler
    /// (`http.rs`), then threaded through [`ExecutionService::execute_query`] into the query-log line
    /// so access and query lines for the same request join. Because the counter is process-global,
    /// ids are unique across concurrent services too (not just within one), so a correlation join is
    /// never ambiguous when multiple services run in one process.
    pub fn next_request_id(&self) -> String {
        format!("{:016x}", REQUEST_SEQ.fetch_add(1, Ordering::Relaxed))
    }

    pub(crate) fn register_query(
        &self,
        handle: QueryHandle,
        cancellation: CancellationToken,
    ) -> Result<QueryRegistration, ErrorCode> {
        self.query_registry
            .register(handle, QueryOwner::LOOPBACK_ANONYMOUS, cancellation)
            .map_err(|error| error.code())
    }

    #[cfg(test)]
    pub(crate) fn register_query_for_test_owner(
        &self,
        handle: QueryHandle,
        cancellation: CancellationToken,
        owner: u64,
    ) -> Result<QueryRegistration, ErrorCode> {
        self.query_registry
            .register(handle, QueryOwner::for_test(owner), cancellation)
            .map_err(|error| error.code())
    }

    pub(crate) fn cancel_query(&self, handle: &QueryHandle) -> Result<(), ErrorCode> {
        self.query_registry
            .cancel(handle, QueryOwner::LOOPBACK_ANONYMOUS)
            .map(|_| ())
            .map_err(|error| error.code())
    }

    #[cfg(test)]
    pub(crate) fn expire_retained_query_for_test(&self, handle: &QueryHandle) -> bool {
        self.query_registry.expire_retained(handle)
    }

    #[cfg(test)]
    pub(crate) fn query_registry_counts_for_test(&self) -> (usize, usize) {
        self.query_registry.counts()
    }

    #[cfg(test)]
    pub(crate) fn query_registry_bounds_for_test(&self) -> (usize, usize, std::time::Duration) {
        self.query_registry.bounds()
    }

    #[cfg(test)]
    pub(crate) fn query_state_for_test(
        &self,
        handle: &QueryHandle,
    ) -> crate::query_registry::QueryEntryState {
        self.query_registry.state(handle)
    }

    #[cfg(test)]
    pub(crate) fn retained_query_handles_for_test(&self) -> Vec<QueryHandle> {
        self.query_registry.retained_handles()
    }

    #[cfg(test)]
    pub(crate) fn query_terminal_for_test(
        &self,
        handle: &QueryHandle,
    ) -> Option<crate::query_registry::QueryTerminalOutcome> {
        self.query_registry.terminal_outcome(handle)
    }

    /// Inject a terminal claim on a live query through the same authority as the production
    /// deadline/owner-cancel/disconnect causes (S3a-c Stories 10-12).
    #[cfg(test)]
    pub(crate) fn claim_query_cause_for_test(
        &self,
        handle: &QueryHandle,
        outcome: crate::query_registry::QueryTerminalOutcome,
    ) -> Option<crate::query_registry::QueryTerminalClaimResult> {
        self.query_registry.claim_cause(handle, outcome)
    }

    /// Deterministic internal-only administrative cause source (S3a-c Story 13). No production
    /// administrator operation or managed inventory is exposed by this test seam.
    #[cfg(test)]
    pub(crate) fn administratively_terminate_query_for_test(
        &self,
        handle: &QueryHandle,
    ) -> Result<
        Option<crate::query_registry::QueryTerminalClaimResult>,
        crate::query_registry::QueryRegistryError,
    > {
        self.query_registry.administratively_terminate(handle)
    }

    /// A locked snapshot of the service's shared lifecycle (Phase 5 Slice 20.2-S3g), taken fresh on
    /// every call — never a cached or independently stored copy.
    pub fn state(&self) -> ServiceState {
        ServiceState::from(self.lifecycle.state())
    }

    pub(crate) fn sampler(&self) -> &Sampler {
        &self.sampler
    }

    /// What the index scheduler says of its work, `None` once the database is released. It does
    /// not wait for the engine.
    pub(crate) fn scheduler_report(&self) -> Option<SchedulerReport> {
        self.read_executor.db_cell().peek(SchedulerReport::read)
    }

    /// Takes in what the open of the store reported, for `GET /metrics`.
    pub(crate) fn record_recovery(
        &self,
        elapsed: std::time::Duration,
        log_bytes: grax_storage::MeasurementAvailability<u64>,
    ) {
        self.sampler.record_recovery(elapsed, log_bytes);
    }

    pub(crate) fn operator(&self) -> &Operator {
        &self.operator
    }

    #[cfg(test)]
    pub(crate) fn poller(&self) -> &Poller {
        &self.poller
    }

    /// Ends once [`readiness`](Self::readiness) rests on a first poll of the store, or once none
    /// can come.
    pub(crate) fn first_observation(&self) -> impl std::future::Future<Output = ()> {
        self.poller.first_observation()
    }

    /// The health the last poll of the store found, however old, for a line about a failure.
    pub(crate) fn last_observed_health(&self) -> Option<grax::StorageHealthState> {
        self.poller.last_health()
    }

    /// Whether this service should be given work, as of now. It reads what the service's own polls
    /// of the store have seen and calls no engine, so it never blocks on one. It also asks the
    /// database itself whether reads are refused for maintenance, which calls no engine either.
    pub fn readiness(&self) -> ReadinessSnapshot {
        self.poller.snapshot()
    }

    #[cfg(test)]
    pub(crate) fn snapshots_asked(&self) -> u64 {
        self.poller.snapshots_asked()
    }

    /// The service's one shutdown coordinator (Phase 5 Slice 20.2-S3a). Tests use it directly to
    /// inspect barriers/state on the exact coordinator the service holds. In the normal (non-test)
    /// library target it also has a real production caller: `crate::runtime_bridge::shutdown`
    /// (Phase 5 Slice 20.2-S4d) uses it to project the public `ShutdownReport` after
    /// `ExecutionService::shutdown` returns; `crate::runtime_bridge::shutdown_and_join` (Phase 5
    /// Slice 20.2-S3t) reaches shutdown through [`ExecutionService::shutdown`] instead, without
    /// this accessor.
    pub(crate) fn shutdown_coordinator(&self) -> &ShutdownCoordinator {
        &self.shutdown_coordinator
    }

    /// The read executor's database cell (Q25). Test accessor so `phase5_gate.rs` can capture
    /// and probe the cell without restructuring the start path.
    #[cfg(test)]
    pub(crate) fn read_executor_db_cell(&self) -> DatabaseCell {
        self.read_executor.db_cell()
    }

    /// The service's one listener stop-request control (Phase 5 Slice 20.2-S3i). Borrowed, not
    /// cloned, so `subscribe()` can be called through this accessor while ownership stays with the
    /// service. Both HTTP and gRPC listener builders call this to register their own independent
    /// receiver (S3j/S3k). On the two default construction paths, this is a clone-identical
    /// `Arc<StopListenersInner>` to the one the D7 slot 1 shutdown action's `signal_stop()` calls
    /// publish through (Phase 5 Slice 20.2-S3m).
    pub(crate) fn listener_control(&self) -> &StopListeners {
        &self.listener_control
    }

    /// Take the database handle a hosted shutdown kept, so that the host can close it once whatever
    /// held it is gone.
    ///
    /// A handle is kept when the close gave one back, and also when reads of the service still held
    /// the database, so that no close was tried. The first call that finds it transfers ownership
    /// to the caller: later calls return `None`, and dropping the service no longer releases it. A
    /// handle that is not taken stays with the service until the service is dropped.
    ///
    /// `None` before the release step, after a release, after a close that panicked and for an
    /// embedded service. `None` also when the durable work was unfinished: nothing was taken from
    /// the service then. [`ExecutionService::close_after_settlement`] closes it once the work is
    /// finished, and may keep a handle to be taken here.
    pub fn take_retained_database(&self) -> Option<crate::RetainedDatabase> {
        self.shutdown_coordinator.take_retained()
    }

    /// Give a hosted service its host's log. The log step of shutdown closes it beside the
    /// service's own, each within [`ShutdownDeadlines::log_join`](crate::ShutdownDeadlines), and
    /// [`ShutdownReport::log_outcomes`](crate::ShutdownReport::log_outcomes) reports both.
    ///
    /// Where the durable work is unfinished at shutdown, the log stays open until
    /// [`ExecutionService::close_after_settlement`] closes it.
    ///
    /// Gives the log back, untouched, if the service already has one, if its shutdown has begun,
    /// or if it was started with [`ExecutionService::start`], whose shutdown closes no host log.
    pub fn adopt_host_log(&self, log: HostLog) -> Result<(), HostLog> {
        match &self.hosted_logs {
            Some(logs) => {
                let dropped = log.dropped_events();
                logs.adopt(log, || self.shutdown_coordinator.has_begun())?;
                self.sampler.watch_log(dropped);
                Ok(())
            }
            None => Err(log),
        }
    }

    /// Compact the database while the service goes on serving it, and give storage's report. Only
    /// a hosted service does, one operation at a time, on a thread of its own.
    ///
    /// The run is [`grax::Database::maintain_with_cancel`] with the default limits: new reads are
    /// refused and writes wait while it holds the write lane, and
    /// [`ExecutionService::readiness`] answers not ready, for `maintenance`, while reads are
    /// refused. While the run waits for the reads already open, up to 30 s, it already holds the
    /// write lane and refuses new ones.
    ///
    /// `Ok` does not mean the compaction completed: a run cancelled after it began, by a shutdown
    /// too, gives a report whose end is [`grax::MaintenanceEnd::Stopped`].
    ///
    /// Dropping the returned future after it was first polled does not stop the run. Shutdown
    /// cancels it and waits for it, without limit, before anything is closed. Dropping the service
    /// without a shutdown does not cancel it: the database stays in use until it ends.
    ///
    /// # Errors
    ///
    /// See [`CompactionError`].
    pub async fn compact(&self) -> Result<grax::MaintenanceReport, CompactionError> {
        let result = self.start_compaction().inspect_err(|_| {
            self.operator.metrics.refused(OperationKind::Compaction);
        })?;
        // The thread always sends before it ends.
        match result.await.ok().flatten() {
            Some(ran) => ran.map_err(CompactionError::Refused),
            None => Err(CompactionError::Panicked),
        }
    }

    fn start_compaction(&self) -> Result<oneshot::Receiver<Compacted>, CompactionError> {
        if self.hosted_logs.is_none() {
            return Err(CompactionError::NotHosted);
        }
        let started = self.submit_operation(WorkKind::Compaction, |registration| {
            self.operator
                .start_compaction(&self.db, &self._guard, registration)
        });
        Ok(started?)
    }

    /// Register an operation and hand it to the operator inside one submission bracket, so that it
    /// is refused, or started before admission is sealed and so cancelled and joined by shutdown.
    fn submit_operation<T>(
        &self,
        kind: WorkKind,
        start: impl FnOnce(WorkRegistration) -> Result<T, Unstarted>,
    ) -> Result<T, Unstarted> {
        let (registration, handoff) = self
            .lifecycle
            .register_work_with_handoff(kind, CancellationToken::new())
            .map_err(|refused| match refused {
                AdmissionError::NotRunning(_) | AdmissionError::Sealed => Unstarted::ShuttingDown,
                AdmissionError::WorkIdExhausted => Unstarted::NotStarted,
            })?;
        let submission = handoff
            .begin_submission()
            .map_err(|_| Unstarted::ShuttingDown)?;
        let started = start(registration);
        drop(submission);
        started
    }

    /// Back the database up into a new directory, named `label`, under the configured backup root,
    /// while the service goes on serving it, and give storage's report. Only a hosted service
    /// does, one operation at a time, on a thread of its own.
    ///
    /// The run is [`grax::Database::backup_with_cancel`] with the default limits. The backup holds
    /// the commits up to the report's `commit_seq` and none after. Writes are not refused; they
    /// wait while the backup holds the write lane, which is for as long as every file takes to copy
    /// when the root is on another device or where the filesystem cannot link.
    ///
    /// Dropping the returned future after it was first polled does not stop the backup. Shutdown
    /// cancels it and waits for it, without limit: the engine's checkpoint is not interrupted, and a
    /// backup which is already being published completes. Dropping the service without a shutdown
    /// does not cancel it.
    ///
    /// # Errors
    ///
    /// See [`BackupError`].
    pub async fn backup(&self, label: &str) -> Result<grax::BackupReport, BackupError> {
        let result = self.start_backup(label).inspect_err(|_| {
            self.operator.metrics.refused(OperationKind::Backup);
        })?;
        // The thread always sends before it ends.
        result
            .await
            .ok()
            .flatten()
            .unwrap_or(Err(BackupError::Panicked))
    }

    fn start_backup(&self, label: &str) -> Result<oneshot::Receiver<Backed>, BackupError> {
        if self.hosted_logs.is_none() {
            return Err(BackupError::NotHosted);
        }
        let root = self.backup_root().ok_or(BackupError::NoBackupRoot)?;
        if !backup::valid_label(label) {
            return Err(BackupError::InvalidLabel);
        }
        let destination = root.join(label);
        let started = self.submit_operation(WorkKind::Backup, |registration| {
            self.operator.start(
                OperationKind::Backup,
                &self.db,
                &self._guard,
                registration,
                move |database, stop| {
                    let (backed, outcome) = backup::run(database, &destination, stop);
                    let counted = RequestOutcome::of_backup(&backed);
                    let code = backup::code(&backed);
                    (backed, outcome, counted, code)
                },
            )
        });
        Ok(started?)
    }

    /// Give a hosted service the directory its backups go under. The service takes the path as
    /// given: the caller has checked it, as the server's own configuration does.
    /// [`ExecutionService::backup`] writes under it.
    ///
    /// Gives the path back if the service already has one, or if it was started with
    /// [`ExecutionService::start`].
    pub fn adopt_backup_root(&self, root: PathBuf) -> Result<(), PathBuf> {
        if self.hosted_logs.is_none() {
            return Err(root);
        }
        self.backup_root.set(root)
    }

    /// The directory given to [`ExecutionService::adopt_backup_root`], if any.
    pub fn backup_root(&self) -> Option<&Path> {
        self.backup_root.get().map(PathBuf::as_path)
    }

    /// Finish what a hosted shutdown could not: seal admission, drain commits, and join the
    /// scheduler and writer threads, running only what is still missing. Returns whether all of it
    /// is now done.
    ///
    /// It blocks, so call it off the async runtime. Before shutdown has published its result it
    /// does nothing and returns false, as it always does for a service started with
    /// [`ExecutionService::start`]. It changes no report, closes no log and releases nothing.
    pub fn finish_durable_work(&self) -> bool {
        self.shutdown_coordinator.finish_durable_work()
    }

    /// Close what a hosted shutdown left open because its durable work was unfinished. It first
    /// finishes that work, as [`ExecutionService::finish_durable_work`] does; until all of it is
    /// done nothing is closed. It then waits for readers, if the shutdown never began to, closes
    /// the logs and last the database. This happens once: every later caller gets the same record,
    /// and the shutdown report does not change.
    ///
    /// It blocks, without a bound while accepted writes, the scheduler or the writer are
    /// unfinished, so call it off the async runtime. It writes nothing itself.
    pub fn close_after_settlement(&self) -> LateCloseStatus {
        self.shutdown_coordinator.close_after_settlement()
    }

    /// Run or join this service's one shutdown operation (Phase 5 Slice 20.2-S3b). This synchronous
    /// call BLOCKS the calling thread until the complete D7 sequence finishes (D8: an in-flight commit
    /// is never interrupted, so this may take arbitrarily long). Its two real, live callers both
    /// offload this call onto Tokio's blocking pool via `spawn_blocking` before doing anything else —
    /// `crate::runtime_bridge::shutdown_and_join` (Phase 5 Slice 20.2-S3t), which then asynchronously
    /// awaits any HTTP/gRPC listener joins, and the listener-free `crate::runtime_bridge::shutdown`
    /// (Phase 5 Slice 20.2-S4d), which then projects the public `ShutdownReport` — never call this
    /// directly from an async task's own thread.
    pub(crate) fn shutdown(&self) -> ShutdownResult {
        self.shutdown_coordinator.shutdown()
    }

    /// This service's memory governor — the same `Arc` the database owns
    /// (`self.governor().is_same(db.governor())` is true), never a second budget.
    pub fn governor(&self) -> &MemoryGovernor {
        &self.governor
    }

    /// Room for `bytes` of an encoded answer, to be held for as long as the answer is.
    pub(crate) fn hold_answer(&self, bytes: usize) -> Result<Reservation, ResourceLimit> {
        #[cfg(test)]
        let _filler = self
            .no_room_for_answers
            .load(std::sync::atomic::Ordering::SeqCst)
            .then(|| {
                let free = self.governor.cap() - self.governor.in_use();
                self.governor.try_reserve(MemoryOwner::OutputChannel, free)
            });
        let room = self.governor.try_reserve(MemoryOwner::OutputChannel, bytes);
        #[cfg(test)]
        if room.is_ok() {
            self.answers_held
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        room
    }

    /// The identity of the database's single shared index scheduler (stable across `grax::Database`
    /// clones); the service creates no scheduler of its own.
    pub fn scheduler_id(&self) -> u64 {
        self.cached_scheduler_id
    }

    #[cfg(test)]
    pub(crate) fn write_record_for_test(&self) -> Arc<WriteRecord> {
        self.writer.write_record()
    }

    pub(crate) fn hosted_options(&self) -> Option<HostedOptions> {
        self.hosted
    }

    /// The service's own database cell (Q26/Q27). Test accessor — the production slot-9 closure
    /// captures its clone directly from `start_impl` before the service is constructed.
    #[cfg(test)]
    pub(crate) fn db_cell(&self) -> DatabaseCell {
        self.db.clone()
    }

    /// Currently-reserved bytes across the shared governor. A reservation made through
    /// `db.governor()` is reflected here, since it is the one shared budget.
    pub fn reserved_bytes(&self) -> usize {
        self.governor.in_use()
    }

    /// How long a connection may take nothing of what the server has for it.
    pub(crate) fn slow_client_timeout(&self) -> std::time::Duration {
        self.config.slow_client_timeout
    }

    /// What a stopping listener gives a client that takes nothing: well inside the time its
    /// shutdown waits for it.
    pub(crate) fn stopping_limit(&self) -> std::time::Duration {
        let join = self
            .hosted_options()
            .unwrap_or_default()
            .deadlines
            .transport_join;
        self.config.slow_client_timeout.min(join / 4)
    }

    /// The inclusive per-NDJSON-record byte cap used by the HTTP streaming body (Slice 15a).
    pub fn max_batch_bytes(&self) -> usize {
        self.config.max_batch_bytes
    }

    /// Register one Reader unit of work against the lifecycle admission fence (Phase 5 Slice 20.2 S3c)
    /// plus a [`WorkHandoff`] the caller must exchange for a [`crate::lifecycle::SubmissionGuard`]
    /// (`WorkHandoff::begin_submission`) immediately before its one physical `spawn_blocking`
    /// submission — never held across an `.await`. Projects the exhaustive [`AdmissionError`] onto the
    /// read error model: `NotRunning` becomes the typed Busy [`ServerReadError::AdmissionClosed`] — a
    /// lifecycle closure, distinct from a saturated read-admission semaphore
    /// ([`ServerReadError::AdmissionFull`]); `WorkIdExhausted` becomes [`ServerReadError::Internal`],
    /// since it is an internal capacity invariant, never a transient rejection; `AdmissionError::Sealed`
    /// (Phase 5 Slice 20.3-Q02: a new registration landing during `publish_draining`'s short
    /// seal-before-publication interval) maps to the same `AdmissionClosed` as `NotRunning` — both are
    /// the one Busy lifecycle closure at this service boundary. A caller observing
    /// [`crate::lifecycle::HandoffError::Sealed`] later from the handoff itself maps that through the
    /// identical `AdmissionClosed` code, never a new error variant. Takes `cancellation` by reference
    /// and clones it only for lifecycle storage, leaving the caller's own clone available for the real
    /// executor. `kind` (Phase 5 Slice 20.3-Q01) is the caller's exact `WorkKind`; this wrapper selects
    /// only the read error domain, never the class — `WorkKind::class()` remains the sole D7 projection.
    /// Every Reader `WorkKind` (`StreamingRead`, `ReadDispatch`, `AdminProjection`) is handoff-bearing
    /// after Q03-Q05, so this is the sole Reader-domain registration wrapper — there is no separate
    /// non-handoff Reader registration path.
    fn register_reader_with_handoff(
        &self,
        kind: WorkKind,
        cancellation: &CancellationToken,
    ) -> Result<(WorkRegistration, WorkHandoff), ServerReadError> {
        self.lifecycle
            .register_work_with_handoff(kind, cancellation.clone())
            .map_err(|err| match err {
                AdmissionError::NotRunning(_) => ServerReadError::AdmissionClosed,
                AdmissionError::WorkIdExhausted => ServerReadError::Internal,
                AdmissionError::Sealed => ServerReadError::AdmissionClosed,
            })
    }

    /// The Writer-domain counterpart of [`ExecutionService::register_reader_with_handoff`]: every
    /// Writer kind is handoff-bearing after Q06. `NotRunning` and `Sealed` both become
    /// [`ServerWriteError::AdmissionClosed`], while `WorkIdExhausted` becomes
    /// [`ServerWriteError::Internal`]. A later [`crate::lifecycle::HandoffError::Sealed`] from the
    /// returned handoff maps through the same `AdmissionClosed` code in `writer.rs`.
    fn register_writer_with_handoff(
        &self,
        kind: WorkKind,
        cancellation: &CancellationToken,
    ) -> Result<(WorkRegistration, WorkHandoff), ServerWriteError> {
        self.lifecycle
            .register_work_with_handoff(kind, cancellation.clone())
            .map_err(|err| match err {
                AdmissionError::NotRunning(_) => ServerWriteError::AdmissionClosed,
                AdmissionError::WorkIdExhausted => ServerWriteError::Internal,
                AdmissionError::Sealed => ServerWriteError::AdmissionClosed,
            })
    }

    /// Admit and start one read query against this service's database, returning a
    /// [`ServerReadHandle`] the caller drains with
    /// [`ServerReadHandle::next_batch`](crate::ServerReadHandle::next_batch) (Phase 5 Slices 10a/10b).
    /// The statement is parsed and classified BEFORE admission (a write/DDL statement or an
    /// `EXPLAIN`/`PROFILE` modifier returns up front — this surface serves reads only), then
    /// ADMITTED through the bounded FIFO admission gate (Slice 10b): it takes a total-inflight slot
    /// (`max_inflight_reads`) and reserves the channel-slot bytes BEFORE acquiring the
    /// `max_read_concurrency` execution permit, reserves the `min_per_query_budget` `Query` floor once
    /// it holds the permit, then executes on a `spawn_blocking` task that opens its snapshot AFTER the permit. Uses the CALLER's
    /// tokio runtime.
    ///
    /// The caller supplies no token: this method is the sole production mint for the real per-request
    /// [`CancellationToken`] (Phase 5 Slice 20.2 S3c). It registers `WorkClass::Reader` against the
    /// lifecycle admission fence with a clone of that token BEFORE any read admission reservation,
    /// execution permit, or snapshot is acquired, then hands the same token to the read executor so the
    /// producer observes the exact registered token — a second, registration-only token would be false.
    /// Before lifecycle admission it also generates a server-owned query handle against that token;
    /// the resulting lease follows the same final-owner lifetime as the work registration.
    ///
    /// # Errors
    /// A [`ServerReadError`](crate::ServerReadError) — parse failure, a non-read statement, an
    /// unsupported modifier, the lifecycle-closed `AdmissionClosed`, the admission-cap-full
    /// `AdmissionFull`, an admission-time memory `Resource`(`ResourceLimit`), a channel-slot
    /// `ArithmeticOverflow`, a shared-registry `StorageBusy`, a query-control `Control`, a query
    /// execution error, a caught drive panic, or an internal invariant violation. Classify via
    /// [`ServerReadError::code`](crate::ServerReadError::code).
    pub async fn execute_read(
        &self,
        src: String,
        params: HashMap<String, Value>,
    ) -> Result<ServerReadHandle, ServerReadError> {
        let cancel = CancellationToken::new();
        let query_registration = self
            .query_registry
            .register_generated(QueryOwner::LOOPBACK_ANONYMOUS, cancel.clone())
            .map_err(|error| ServerReadError::Control(error.code()))?;
        let terminal_registration = query_registration.clone();
        let (registration, handoff) = self
            .register_reader_with_handoff(WorkKind::StreamingRead, &cancel)
            .inspect_err(|error| {
                terminal_registration.claim_terminal(QueryTerminalOutcome::Error(error.code()));
            })?;
        let registration = registration.with_query(query_registration);
        // The last common pre-resource checkpoint: a token cancelled between registration and
        // this handoff acquires no read-admission reservation, permit, or snapshot.
        if registration.cancellation().is_cancelled() {
            let error = ServerReadError::Cancelled;
            terminal_registration.claim_terminal(QueryTerminalOutcome::Error(error.code()));
            return Err(error);
        }
        // Phase 5 Slice 20.2 S3f3: MOVE `registration` into the registered streaming entry rather than
        // dropping it here after the await — the fan-out of producer task/sink/batch/handle owners (see
        // `read_executor.rs`), not this service future, is the registration's owner from here on, so it
        // survives a dropped caller and a completed-but-retained handle/batch. `handoff` (Phase 5
        // Slice 20.3-Q03) travels alongside it so the executor's one physical `spawn_blocking` submission
        // is fenced against a concurrent `publish_draining` seal.
        self.read_executor
            .execute_read_registered(src, params, cancel, registration, handoff)
            .await
            .inspect_err(|error| {
                terminal_registration.claim_terminal(QueryTerminalOutcome::Error(error.code()));
            })
    }

    /// The number of reads currently executing (holding an execution permit). Maintained by the read
    /// executor's explicit `ActivePermit` lifecycle counter — incremented the instant a read dequeues
    /// (where `read_queue_depth` is decremented) and decremented when its permit is released — so it
    /// counts exactly the permit-held reads and stays DISJOINT from `read_queue_depth`. (Deliberately
    /// NOT `max_read_concurrency - available_permits()`: tokio assigns a freed permit to the front
    /// waiter before that waiter is polled to dequeue, which would transiently overlap the two counts.)
    /// Wired in Slice 10a; corrected to the lifecycle counter after the whole-Slice-10 review.
    pub fn active_reads(&self) -> usize {
        self.read_executor.active_reads()
    }

    /// Waits until [`ExecutionService::active_reads`] reaches (or already is at) `target`, or, if it
    /// is later, the high-water mark since [`ExecutionService::reset_active_reads_peak`] has reached it,
    /// waking on every transition rather than requiring a caller to poll (Phase 5 Slice 21c-S18's own diagnostic
    /// seam — a scoped, authorized production change). Genuinely deterministic FOR SPAWN ORDER:
    /// internally a `tokio::sync::Notify`-based "register interest, re-check, wait" loop, not a
    /// `yield_now` spin — see `read_executor.rs`'s own `ActiveReadCounter::wait_until_at_least` doc for
    /// the full rationale, INCLUDING what this confirms (occupier admission WAS observed, at this
    /// instant or at some instant since the peak reset, before a caller spawns further work) and does NOT confirm (that queueing will still be
    /// observable by the time a later sampler runs — a separate, coverage-based concern).
    pub async fn wait_until_active_reads_at_least(&self, target: usize) {
        self.read_executor
            .wait_until_active_reads_at_least(target)
            .await;
    }

    /// Restarts the high-water mark that [`ExecutionService::wait_until_active_reads_at_least`] also
    /// consults, so that wait means "`target` reads were held at the same instant, now or at some
    /// instant since this call; they may have finished already". Call it once, serialized with other
    /// resets, before spawning the reads to be observed, and only while no permit acquisition is in
    /// progress: a read that raised the live count but has not yet published its peak can otherwise
    /// publish a pre-reset value after this returns. Diagnostic only: nothing on the read path consults the mark, and the read path's
    /// only addition is one atomic maximum per permit acquisition.
    pub fn reset_active_reads_peak(&self) {
        self.read_executor.reset_active_reads_peak();
    }

    /// Hold every read dispatched from now on inside its execution permit until the returned guard
    /// is dropped, so a caller can observe a cap's worth of reads held at one instant by
    /// construction. Reads dispatched after the guard drops are not held. Available only with the
    /// `occupier-hold` feature, which no production build enables; the default build has no such
    /// method and no check on the read path.
    #[cfg(feature = "occupier-hold")]
    pub fn hold_reads_until_dropped(&self) -> crate::OccupierHoldGuard {
        self.read_executor.arm_occupier_hold()
    }

    /// Submit one write query against this service's database, returning the core-owned
    /// [`grax_core::StatementOutcome::Write`] once it durably commits (Phase 5 Slice 11b). The statement
    /// is parsed and classified BEFORE the queue (a read / index DDL / `EXPLAIN`/`PROFILE` modifier /
    /// parse error returns up front — this surface serves writes only; index DDL is auto-commit-only
    /// and does not run through the lane), then submitted onto the bounded FIFO submission queue
    /// (`max_write_queue_depth`) drained by the single dedicated `grax-writer` thread, which runs it
    /// serially through the shared `WriteGate` and the one canonical `grax::drive_write_autocommit`
    /// recipe (assemble → cooperative-controlled drive → consume-and-commit — the Slice-03 commit point,
    /// after which fsync is never interrupted). A fresh per-request [`CancellationToken`] is created and
    /// armed cancel-on-drop: dropping the returned future before the terminal cancels the queued/in-drive
    /// job. Before lifecycle admission, a server-owned query handle is generated against this same token
    /// and its lease moves into the queued writer job. The deadline is `None` for now (transport supplies
    /// it in Slices 14/19).
    ///
    /// # Errors
    /// A [`ServerWriteError`](crate::ServerWriteError) — parse failure, a non-write statement, an
    /// unsupported modifier, the lifecycle-closed `AdmissionClosed`, the submission-queue-full
    /// `WriteQueueFull`, a `Cancelled`/`DeadlineExceeded` timeout, the shared-lane `WriteLaneBusy`, a
    /// memory `Resource`, a query-control `Control`, a query/commit execution error, a caught pipeline
    /// panic, or an internal invariant violation. Classify programmatically via
    /// [`ServerWriteError::code`](crate::ServerWriteError::code).
    pub async fn execute_write(
        &self,
        src: String,
        params: HashMap<String, Value>,
    ) -> Result<StatementOutcome, ServerWriteError> {
        // A fresh per-request cancellation token; deadline `None` until transport supplies one (Decision
        // D6 — no `ServerConfig` field, so no fingerprint re-pin). Registered as `WorkClass::Writer`
        // (Phase 5 Slice 20.2 S3c) before the lane's `try_send`. Initial admission closure still rejects
        // before job construction; a later handoff seal rejects after local job construction but before
        // `try_send`, so no sealed caller crosses the physical queue boundary. The lane arms
        // cancel-on-drop on this same token after a successful enqueue.
        let cancel = CancellationToken::new();
        let query_registration = self
            .query_registry
            .register_generated(QueryOwner::LOOPBACK_ANONYMOUS, cancel.clone())
            .map_err(|error| ServerWriteError::Control(error.code()))?;
        let terminal_registration = query_registration.clone();
        let (registration, handoff) = self
            .register_writer_with_handoff(WorkKind::PlainWrite, &cancel)
            .inspect_err(|error| {
                terminal_registration.claim_terminal(QueryTerminalOutcome::Error(error.code()));
            })?;
        let registration = registration.with_query(query_registration);
        if registration.cancellation().is_cancelled() {
            let error = ServerWriteError::Cancelled;
            terminal_registration.claim_terminal(QueryTerminalOutcome::Error(error.code()));
            return Err(error);
        }
        // Phase 5 Slice 20.2 S3f1: move the registration into the registered writer entry rather than
        // dropping it here after the await — the queued `WriteJob`, not this service future, is the
        // registration's owner from here on, so it survives a dropped caller (see `writer.rs`).
        self.writer
            .execute_write_registered(src, params, cancel, None, registration, handoff)
            .await
            .inspect_err(|error| {
                terminal_registration.claim_terminal(QueryTerminalOutcome::Error(error.code()));
            })
    }

    /// The number of writes currently in flight (0 or 1). Wired to the writer lane's live RAII counter
    /// (Slice 11b — was a literal `0` in Slice 09c), which spans dequeue → gate wait → drive → commit →
    /// terminal construction. Serial by construction (one dedicated writer thread), so this never
    /// exceeds 1.
    pub fn active_writes(&self) -> usize {
        self.writer.active_writes()
    }

    /// Execute one statement through the unified, wire-agnostic dispatch entry point (Phase 5 Slices
    /// 13a/14b). ALL THREE modes share one class-then-modifier routing shape, differing only in which
    /// statement classes each admits: `read` admits Read-class statements
    /// ONLY; `write` and `auto` admit every class. The statement is
    /// parsed EXACTLY ONCE via [`grax_query::parse_statement`] (the global "parse exactly once before
    /// dispatch" rule), then:
    ///
    /// 1. the canonical [`ParsedStatement::class`] is checked against the mode's admitted set — an
    ///    out-of-set statement reproduces the SAME typed rejection the direct single-lane entry point
    ///    would give (a Read-mode write/DDL is `ServerReadError::NotAReadStatement`), so a client mode
    ///    can never downgrade a mutation into the read executor (server-enforced classification);
    /// 2. an admitted, modifier-free statement routes by class to the SAME non-re-parsing internal
    ///    continuation the explicit paths use (`execute_read_parsed`/`execute_write_parsed`), so a
    ///    statement is never parsed twice.
    ///
    /// An admitted index-DDL statement routes to the writer lane's bounded dispatch job (Slice 14c),
    /// folding its `StatementOutcome::Ddl` into `QueryOutcome::Write`. An admitted `EXPLAIN`/`PROFILE`
    /// modifier now EXECUTES through the bounded dispatch lanes (Slice 14d): a Read-class modifier
    /// (`EXPLAIN` of anything, or a `PROFILE` of a read) runs through read admission
    /// ([`ServerReadExecutor::execute_dispatch_read_parsed`](crate::read_executor)), and a
    /// Write/Ddl-class modifier (a `PROFILE` of a write or of DDL) runs through the writer lane; either
    /// way its completed `StatementOutcome::Plan` folds into `QueryOutcome::Write`. Routing keys off both
    /// the class AND the presence of a modifier, AFTER the class-admission check — so a `PROFILE`-wrapped
    /// write under `read` mode is still rejected by classification (its effective class is `Write`),
    /// never reclassified as a bypassable modifier (the "cannot bypass classification" property).
    ///
    /// # Errors
    /// A [`ServerQueryError`] — see its variants for the exhaustive set of causes.
    pub async fn execute_query(
        &self,
        mode: QueryMode,
        src: String,
        params: HashMap<String, Value>,
        request_id: Option<&str>,
        lane_out: &mut Option<&'static str>,
    ) -> Result<QueryOutcome, ServerQueryError> {
        self.execute_query_resolved(mode, src, params, request_id, lane_out)
            .await
            .map(|outcome| match outcome {
                ResolvedQueryOutcome::Read(handle) => QueryOutcome::Read(handle),
                ResolvedQueryOutcome::Write(resolved) => QueryOutcome::Write(resolved.outcome),
            })
    }

    pub(crate) async fn execute_query_resolved(
        &self,
        mode: QueryMode,
        src: String,
        params: HashMap<String, Value>,
        request_id: Option<&str>,
        lane_out: &mut Option<&'static str>,
    ) -> Result<ResolvedQueryOutcome, ServerQueryError> {
        // The internal delegate: a fresh per-request token + generated query registration + no
        // deadline. HTTP and gRPC instead supply their already-registered controls directly.
        self.execute_query_controlled(
            mode,
            src,
            params,
            request_id,
            lane_out,
            ExecutionControl::uncontrolled(),
        )
        .await
    }

    /// The controlled dispatch (Phase 5 Slice 19.2, decision D7): identical class-then-modifier routing
    /// to [`ExecutionService::execute_query_resolved`], but the caller supplies an [`ExecutionControl`]
    /// (a native cancellation token + optional deadline and query registration) instead of the routing
    /// minting fresh control. HTTP and gRPC both supply a registered token and normalized request
    /// deadline; gRPC may compose its metadata and protobuf duration sources first:
    ///
    /// - a plain streaming read passes the supplied token into
    ///   [`ServerReadExecutor::execute_read_parsed`](crate::read_executor), so a dropped handler/stream
    ///   (or an adapter deadline timer) cancels the same token the producer observes;
    /// - a plain write passes the supplied token AND deadline into the writer lane's
    ///   `begin_write_controlled` gate wait + cooperative pre-commit drive; a write-`PROFILE`/index-DDL
    ///   dispatch job carries the same controls only for Q17's queue-stage arbitration; after winning
    ///   `Dequeued` the last boundary for a query control is S3a-c Story 9's terminal-control
    ///   closure immediately before engine entry (a cause that already won refuses the drain). Once
    ///   the engine IS entered, index DDL is still refused by its token or deadline until its
    ///   commit begins, and a write-`PROFILE` drains to its real result (Phase 5 Slice 20.3-Q18);
    /// - a Read-class `EXPLAIN`/`PROFILE` dispatch passes the supplied registered token to its queued
    ///   execution-permit wait, but stays truthfully uncancellable after it moves into `spawn_blocking`
    ///   (the dispatch engine observes neither token nor deadline); a timed-out caller gets a Status
    ///   while the background task keeps its admission until it actually finishes.
    ///
    /// `service.rs` stays wire-free: `ExecutionControl` is `grax_core`-native only.
    pub(crate) async fn execute_query_controlled(
        &self,
        mode: QueryMode,
        src: String,
        params: HashMap<String, Value>,
        request_id: Option<&str>,
        lane_out: &mut Option<&'static str>,
        mut control: ExecutionControl,
    ) -> Result<ResolvedQueryOutcome, ServerQueryError> {
        let query_registration = match control.take_query_registration() {
            Some(registration) => registration,
            None => self
                .query_registry
                .register_generated(QueryOwner::LOOPBACK_ANONYMOUS, control.cancel().clone())
                .map_err(|error| ServerQueryError::Control(error.code()))?,
        };
        let terminal_registration = query_registration.clone();
        // Parse exactly once (global rule); all three modes share this single parse.
        let parsed = parse_statement(&src).map_err(|error| {
            let wrapped = ServerQueryError::Parse(error);
            terminal_registration.claim_terminal(QueryTerminalOutcome::Error(wrapped.code()));
            wrapped
        })?;
        // The ONE canonical classifier (`ParsedStatement::class`), never a re-implementation.
        let class = parsed.class();

        // Per-mode class admission. `read` admits Read-class only and reproduces `execute_read`'s own
        // typed rejection for anything else (adding no bypass); `write`/`auto` admit every class.
        // The check runs BEFORE the modifier check so classification can never be bypassed via a
        // modifier.
        if mode == QueryMode::Read && class != StatementClass::Read {
            let error = ServerQueryError::Read(ServerReadError::NotAReadStatement { class });
            terminal_registration.claim_terminal(QueryTerminalOutcome::Error(error.code()));
            return Err(error);
        }

        // Register the control token against the lifecycle admission fence exactly once (Phase 5 Slice
        // 20.2 S3c), AFTER classification/mode enforcement but BEFORE `lane_out` is set and before any
        // executor/lane call below — `execute_query`/`execute_query_resolved` delegate here
        // registration-free, so every route shares this one gate. `Read` maps to `WorkClass::Reader`
        // (the read `AdmissionGate`); `Write`/`Ddl` map to `WorkClass::Writer` (the writer lane's
        // `try_send`), matching each class's real downstream resource boundary. The exact `WorkKind`
        // (Phase 5 Slice 20.3-Q01) is selected from the same canonical `class`/`modifier` facts the
        // later dispatch match reuses below — computed once here, never re-derived from source text.
        let has_modifier = parsed.modifier.is_some();
        let kind = match (class, has_modifier) {
            (StatementClass::Read, false) => WorkKind::StreamingRead,
            (StatementClass::Read, true) => WorkKind::ReadDispatch,
            (StatementClass::Write, false) => WorkKind::PlainWrite,
            (StatementClass::Write, true) | (StatementClass::Ddl, _) => WorkKind::DispatchWrite,
        };
        // Phase 5 Slice 20.3-Q03–Q06: every query class now obtains a direct registration/handoff pair.
        // Reader and Writer wrappers retain their distinct error domains; `kind` (already computed
        // above) still distinguishes the exact lifecycle route within each class.
        let admission = match (class, has_modifier) {
            (StatementClass::Read, _) => self
                .register_reader_with_handoff(kind, control.cancel())
                .map_err(ServerQueryError::Read),
            (StatementClass::Write, _) | (StatementClass::Ddl, _) => self
                .register_writer_with_handoff(kind, control.cancel())
                .map_err(ServerQueryError::Write),
        };
        let (registration, handoff) = admission.inspect_err(|error| {
            terminal_registration.claim_terminal(QueryTerminalOutcome::Error(error.code()));
        })?;
        // S3a-c Story 15: mark this query admitted, snapshotting its deadline policy in the same
        // call, at the one unambiguous point it has genuinely entered the read/write admission
        // pipeline — the sole reliable signal the HTTP layer uses to decide whether a later failure
        // deserves winner-derived `WireTerminalEnvelope` projection instead of a flat pre-admission
        // `WireErrorResponse`.
        terminal_registration.mark_admitted(control.normalized_deadline());
        let registration = registration.with_query(query_registration);

        // Report the ACTUAL execution lane this admitted statement will use (Phase 5 Slice 16a access
        // log): a Read-class statement — including an `EXPLAIN` of anything and a read-`PROFILE`, both
        // of which fold their completed plan into `QueryOutcome::Write` — runs on the READ executor,
        // while Write/DDL (and a write-`PROFILE`) run on the writer lane. The `QueryOutcome` variant
        // therefore cannot be used to infer the lane (a read-modifier's outcome is `Write`); the
        // authoritative source is the statement class, known only here. Set post-admission so a
        // classification rejection above reports no lane at all.
        //
        // S3a-c Story 15 moved this ahead of the cancellation checkpoint below, which it previously
        // followed. That checkpoint is now an ADMITTED failure, so it returns a winner-derived
        // terminal envelope as an `Ok` response; `handle_query`'s error-type lane fallback therefore
        // can no longer recover the lane for it and would log `"none"`. The lane is already known
        // and true the moment admission succeeds, so reporting it here keeps that route's access
        // correlation honest without weakening the pre-admission "no lane at all" rule.
        *lane_out = Some(if class == StatementClass::Read {
            "read"
        } else {
            "write"
        });

        // The last common pre-resource checkpoint: a token cancelled between registration and
        // this handoff acquires no read admission or writer job.
        if registration.cancellation().is_cancelled() {
            let error = if class == StatementClass::Read {
                ServerQueryError::Read(ServerReadError::Cancelled)
            } else {
                ServerQueryError::Write(ServerWriteError::Cancelled)
            };
            terminal_registration.claim_terminal(QueryTerminalOutcome::Error(error.code()));
            return Err(error);
        }

        // Route an admitted statement by its canonical class AND whether it carries an
        // `EXPLAIN`/`PROFILE` modifier (Slice 14d). The class check above already ran, so a modifier can
        // never bypass classification — a `PROFILE`-wrapped write's effective class is `Write` (rejected
        // under `read`), and an `EXPLAIN`-anything is `Read` (EXPLAIN plans without executing). A
        // modifier-bearing accepted-class statement routes through the bounded dispatch lane matching
        // its class (read admission for Read-class; the writer lane's bounded FIFO for Write/Ddl-class)
        // — never the old blanket "reject every modifier" placeholder.
        // Phase 5 Slice 20.2 S3f2/S3f3: every arm below now MOVES `registration` into its matching
        // registered continuation — the queued `WriteJob`, the detached dispatch closure, or (S3f3) the
        // streaming producer/sink/batch/handle fan-out (see `writer.rs`/`read_executor.rs`) — never this
        // match arm, so there is no unconditional post-match `drop(registration)` below. `has_modifier`
        // is the same value already computed above for `WorkKind` selection.
        let result = match (class, has_modifier) {
            // Read-class WITH a modifier (`EXPLAIN` of anything, or a `PROFILE` of a read): the bounded
            // read-admission dispatch path (Slice 14d). Its `StatementOutcome::Plan` folds into
            // `QueryOutcome::Write` (D4) — a completed, side-effect-free render, carried directly like a
            // committed write, so http.rs's existing Write branch 200-encodes it as `Committed` (D5).
            // Phase 5 Slice 20.2 S3f2: MOVE `registration` into the registered dispatch continuation —
            // the detached, uncancellable `spawn_blocking` closure, not this match arm, is the
            // registration's owner from here on, so it survives a dropped caller (see `read_executor.rs`).
            (StatementClass::Read, true) => self
                .read_executor
                .execute_dispatch_read_parsed_registered(
                    src,
                    parsed,
                    params,
                    request_id,
                    control.deadline(),
                    registration,
                    handoff,
                )
                .await
                .map(ResolvedQueryOutcome::Write)
                .map_err(ServerQueryError::Read),
            // Read-class, no modifier: the plain streaming read path. The supplied control token
            // (Slice 19.2, D7) is threaded into the producer so a dropped handler/stream — or the gRPC
            // adapter's own deadline timer — cancels the same token the drive observes.
            // Phase 5 Slice 20.2 S3f3: MOVE `registration` into the registered streaming continuation —
            // the fan-out of producer task/sink/batch/handle owners, not this match arm, is the
            // registration's owner from here on, so it survives a dropped caller and a
            // completed-but-retained handle/batch (see `read_executor.rs`).
            (StatementClass::Read, false) => self
                .read_executor
                .execute_read_parsed_registered(
                    src,
                    parsed,
                    params,
                    request_id,
                    control.cancel().clone(),
                    control.deadline(),
                    registration,
                    handoff,
                    control.read_terminal_authority,
                )
                .await
                .map(ResolvedQueryOutcome::Read)
                .map_err(ServerQueryError::Read),
            // Write-class WITH a modifier (`PROFILE` of a write): the writer-lane dispatch job (Slice
            // 14c) — `PROFILE` executes and commits (ADR-064), so it runs on the writer lane with the
            // SAME FIFO fairness/bounds/accounting as a plain write. The supplied token can win Q17's
            // queue control only before dequeue; the deadline is retained in the common envelope, but
            // neither enters the dispatch engine. `Dequeued` only transfers ownership; this route then
            // closes terminal control (S3a-c Story 9) and, unless a cause already won, drains
            // unconditionally with no control wrapping commit/fsync (Phase 5 Slice 20.3-Q18).
            (StatementClass::Write, true) => self
                .writer
                .execute_dispatch_parsed_resolved_registered(
                    src,
                    parsed,
                    params,
                    control.cancel().clone(),
                    control.deadline(),
                    request_id,
                    registration,
                    handoff,
                )
                .await
                .map(ResolvedQueryOutcome::Write)
                .map_err(ServerQueryError::Write),
            // Write-class, no modifier: the plain writer-lane path. The supplied control's token +
            // deadline (Slice 19.2, D7) reach the gate wait and the cooperative pre-commit drive.
            (StatementClass::Write, false) => self
                .writer
                .execute_write_parsed_resolved_registered(
                    src,
                    parsed,
                    params,
                    control.cancel().clone(),
                    control.deadline(),
                    request_id,
                    registration,
                    handoff,
                )
                .await
                .map(ResolvedQueryOutcome::Write)
                .map_err(ServerQueryError::Write),
            // Index DDL, with OR without a modifier (plain DDL, or a `PROFILE`-of-DDL — which keeps the
            // `Ddl` class since `PROFILE` inherits the wrapped class; an `EXPLAIN`-of-DDL is instead
            // `Read`-class and routes to the read arm above): the SAME bounded writer-lane dispatch job
            // (Slice 14c). DDL is auto-commit-only and runs on the writer lane (ADR-029),
            // getting the SAME FIFO fairness, `max_write_queue_depth` bound, and `active_writes()`
            // accounting as a plain write. `execute_dispatched_statement` itself applies ADR-064's
            // `profile_on_ddl_is_failed` rule for a `PROFILE`-wrapped DDL (a `StatementFailure` →
            // `UnsupportedStatement`), so no special-casing is needed here. The supplied control follows
            // the same dispatch rule as write-`PROFILE`: queued token cancellation may win Q17, and
            // a dequeued job closes terminal control before engine entry (S3a-c Story 9). A
            // dequeued DDL is still refused by its token or deadline until it commits.
            (StatementClass::Ddl, _) => self
                .writer
                .execute_dispatch_parsed_resolved_registered(
                    src,
                    parsed,
                    params,
                    control.cancel().clone(),
                    control.deadline(),
                    request_id,
                    registration,
                    handoff,
                )
                .await
                .map(ResolvedQueryOutcome::Write)
                .map_err(ServerQueryError::Write),
        };
        if let Err(error) = &result {
            terminal_registration.claim_terminal(QueryTerminalOutcome::Error(error.code()));
        }
        result
    }

    /// Fetch one durable index job's full status through the governed admin-read path (Phase 5 Slice
    /// 18.1), returning an [`AdminRead`] whose grown reservation travels with the value to the handler
    /// (ADR-058). The projection runs on a `spawn_blocking` counted snapshot via
    /// [`ServerReadExecutor::execute_admin_read`](crate::read_executor) — never a raw ungoverned
    /// `spawn_blocking` — and resolves the job record plus its label/property names through the SAME
    /// snapshot. `Ok(None)` means no such job (the handler maps that to `IndexJobNotFound`/404).
    /// `service.rs` stays wire-free: the returned [`IndexJobView`] carries the CORE
    /// [`IndexJobState`] (converted here via the D6 `grax_query::job_state_to_public` helper) and the
    /// native [`JobKind`]; `admin.rs` performs the wire mapping.
    ///
    /// # Errors
    /// A [`ServerAdminError`] — admission-full/snapshot-exhaustion, lifecycle-closed admission, or
    /// cancellation of the registered admin reader at its pre-resource checkpoint or queued permit
    /// wait (all `Busy`), governor `Resource`, admission `ArithmeticOverflow`, a storage `Storage(..)`
    /// (`Codec`/`Corrupt`/`Io`/`Busy`), a caught `Panicked`, or an `Internal` invariant.
    pub(crate) async fn index_job(
        &self,
        id: u32,
    ) -> Result<AdminRead<Option<IndexJobView>>, ServerAdminError> {
        // A fresh service-owned token (Phase 5 Slice 20.2 S3c): no request cancellation token exists at
        // this admin boundary. Registration checkpoint plus queued permit wait form the cancellable
        // prefix; the projection remains truthfully uncancellable once its blocking closure starts.
        let cancel = CancellationToken::new();
        let (registration, handoff) = self
            .register_reader_with_handoff(WorkKind::AdminProjection, &cancel)
            .map_err(ServerAdminError::from)?;
        if registration.cancellation().is_cancelled() {
            return Err(ServerAdminError::Admission);
        }
        // Phase 5 Slice 20.2 S3f2: MOVE `registration` into the registered admin continuation — the
        // uncancellable blocking closure owns a task share, and a SUCCESSFUL result carries its own
        // clone, so this service future is no longer the registration's owner (see
        // `read_executor.rs`). `handoff` (Phase 5 Slice 20.3-Q05) travels alongside it so the
        // executor's one physical `spawn_blocking` submission is fenced against a concurrent
        // `publish_draining` seal.
        self.read_executor
            .execute_admin_read_registered(
                move |view, reservation| {
                    let Some(projection) = view.index_job_projection(id, reservation)? else {
                        return Ok(None);
                    };
                    let record = projection.record;
                    Ok(Some(IndexJobView {
                        job_id: id,
                        kind: record.kind,
                        index_id: record.index_id.get(),
                        generation: record.generation.get(),
                        label: projection.label_name,
                        property: projection.property_name,
                        // The single authoritative JobStatus -> core IndexJobState conversion (D6); no
                        // second, drifting copy lives in grax-server.
                        state: grax_query::job_state_to_public(record.status),
                        error: record.error,
                        progress: record.progress,
                    }))
                },
                registration,
                handoff,
            )
            .await
            .map_err(ServerAdminError::from)
    }

    /// Enumerate every CURRENT logical index mapping through the governed admin-read path on ONE
    /// counted snapshot (Phase 5 Slice 18.2, A4/A9), returning an [`AdminRead`] whose grown
    /// reservation travels with the value to the handler (ADR-058). Reuses the charged
    /// `SnapshotRead::list_index_definitions` (ascending `(label_id, prop_id)`, never scans `prop_index`)
    /// and resolves each descriptor's label/property names through the SAME snapshot. `service.rs`
    /// stays wire-free: the [`IndexDescriptorView`]s carry the NATIVE [`IndexState`]; `admin.rs` maps
    /// to wire. A definition whose label/property name cannot resolve is a dangling mapping →
    /// `Storage(Corrupt)`.
    pub(crate) async fn list_indexes(
        &self,
    ) -> Result<AdminRead<Vec<IndexDescriptorView>>, ServerAdminError> {
        // A fresh service-owned token (Phase 5 Slice 20.2 S3c) — see `index_job`'s registration comment.
        let cancel = CancellationToken::new();
        let (registration, handoff) = self
            .register_reader_with_handoff(WorkKind::AdminProjection, &cancel)
            .map_err(ServerAdminError::from)?;
        if registration.cancellation().is_cancelled() {
            return Err(ServerAdminError::Admission);
        }
        // Phase 5 Slice 20.2 S3f2: MOVE `registration` into the registered admin continuation (see
        // `index_job`'s comment above). `handoff` (Phase 5 Slice 20.3-Q05) travels alongside it.
        self.read_executor
            .execute_admin_read_registered(
                move |view, reservation| {
                    let defs = view.list_index_definitions(reservation)?;
                    // Reserve the descriptor `Vec`'s COMPLETE backing capacity BEFORE allocating it, so
                    // the coexistence peak (the still-alive definitions `Vec` + the descriptors `Vec`) is
                    // fully charged (reserve-before-grow, A9) — never an under-charged transient overlap.
                    let descriptors_cap = defs
                        .len()
                        .saturating_mul(std::mem::size_of::<IndexDescriptorView>());
                    reservation
                        .try_grow(descriptors_cap)
                        .map_err(StorageError::from)?;
                    let mut out = Vec::with_capacity(defs.len());
                    // Borrow (never consume) `defs` so it stays alive through the loop — the coexistence
                    // the reservation above accounts for.
                    for def in &defs {
                        let label = view
                            .charged_label_name(def.label, reservation)?
                            .ok_or_else(|| {
                                StorageError::Corrupt(format!(
                                    "index definition label {:?} has no dictionary name",
                                    def.label
                                ))
                            })?;
                        let property = view
                            .charged_property_name(def.prop, reservation)?
                            .ok_or_else(|| {
                                StorageError::Corrupt(format!(
                                    "index definition property {:?} has no dictionary name",
                                    def.prop
                                ))
                            })?;
                        out.push(IndexDescriptorView {
                            label,
                            property,
                            index_id: def.index_id.get(),
                            generation: def.generation.get(),
                            state: def.state,
                        });
                    }
                    // The definitions `Vec` is now transient; free it, THEN release the capacity charge it
                    // travelled with (the `list_index_definitions` contract — ADR-058), leaving only the
                    // retained descriptors + resolved names charged.
                    let defs_cap = defs
                        .len()
                        .saturating_mul(std::mem::size_of::<grax_storage::IndexDefinitionRow>());
                    drop(defs);
                    reservation.shrink(defs_cap);
                    Ok(out)
                },
                registration,
                handoff,
            )
            .await
            .map_err(ServerAdminError::from)
    }

    /// Enumerate the database schema (every interned label / relationship-type / property-key name,
    /// ascending dictionary-id order) through the governed admin-read path on ONE counted snapshot
    /// (Phase 5 Slice 18.2, A4/A9). Reuses the charged `SnapshotRead::list_*` enumerations; the reservation
    /// travels with the returned [`SchemaView`] (ADR-058). No embedded indexes/counts.
    pub(crate) async fn schema(&self) -> Result<AdminRead<SchemaView>, ServerAdminError> {
        // A fresh service-owned token (Phase 5 Slice 20.2 S3c) — see `index_job`'s registration comment.
        let cancel = CancellationToken::new();
        let (registration, handoff) = self
            .register_reader_with_handoff(WorkKind::AdminProjection, &cancel)
            .map_err(ServerAdminError::from)?;
        if registration.cancellation().is_cancelled() {
            return Err(ServerAdminError::Admission);
        }
        // Phase 5 Slice 20.2 S3f2: MOVE `registration` into the registered admin continuation (see
        // `index_job`'s comment above). `handoff` (Phase 5 Slice 20.3-Q05) travels alongside it.
        self.read_executor
            .execute_admin_read_registered(
                move |view, reservation| {
                    Ok(SchemaView {
                        labels: view.list_labels(reservation)?,
                        relationship_types: view.list_relationship_types(reservation)?,
                        property_keys: view.list_property_keys(reservation)?,
                    })
                },
                registration,
                handoff,
            )
            .await
            .map_err(ServerAdminError::from)
    }

    /// The current admission read-queue depth (Slice 10b): reads admitted (holding an inflight
    /// slot) but NOT yet holding an execution permit, INCLUDING the FIFO front waiting on the
    /// permit. Excludes both active reads and finished-but-undrained handles. Wired to the read
    /// executor's `QueuedGuard` RAII counter (was a literal `0` in Slice 10a).
    pub fn read_queue_depth(&self) -> usize {
        self.read_executor.read_queue_depth()
    }

    /// The validated configuration's stable diagnostic fingerprint (Slice 09b).
    pub fn config_fingerprint(&self) -> u64 {
        self.config.fingerprint()
    }

    /// The immutable capability state shared by both live health transports in S3a-d Pass 2.
    pub(crate) fn capability_snapshot_state(&self) -> &Arc<CapabilitySnapshotState> {
        &self.capability_snapshot_state
    }

    pub(crate) fn normalize_query_deadline(
        &self,
        requested_ms: Option<u64>,
    ) -> Result<NormalizedQueryDeadline, ErrorCode> {
        self.config.normalize_query_deadline(requested_ms)
    }
}

#[cfg(test)]
mod phase5_tests {
    use super::*;
    use crate::lifecycle::{
        LifecycleState, ShutdownFailure, ShutdownFailureCause, ShutdownStatus, ShutdownStep,
        ShutdownStepOutcome, TestEvent, TestGate,
    };
    use crate::listener_control::SignalStopError;
    use crate::read_executor::{CapLatch, ServerReadBatch};
    use crate::writer::Latch;
    use crate::{GrpcAdapter, GrpcConfig, HttpAdapter};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryConstructionError,
        TemporaryDatabaseTarget,
    };
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll, Waker};

    struct TemporaryPath {
        path: std::path::PathBuf,
        cleanup: TemporaryCleanupAuthority,
    }

    impl Clone for TemporaryPath {
        fn clone(&self) -> Self {
            Self {
                path: self.path.clone(),
                cleanup: self.cleanup.clone(),
            }
        }
    }

    impl std::ops::Deref for TemporaryPath {
        type Target = std::path::Path;

        fn deref(&self) -> &Self::Target {
            &self.path
        }
    }

    impl AsRef<std::path::Path> for TemporaryPath {
        fn as_ref(&self) -> &std::path::Path {
            &self.path
        }
    }

    /// A panic-safe checked-cleanup guard, declared BEFORE every database owner and dependent handle.
    struct TempPath(TemporaryPath);
    impl Drop for TempPath {
        fn drop(&mut self) {
            let result = self.0.cleanup.checked_cleanup();
            if !std::thread::panicking() {
                result.expect("clean up temporary database");
            }
        }
    }

    fn tmp_path(tag: &str) -> TemporaryPath {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("service-{tag}"))
                .expect("reserve temporary database"),
        );
        let path = cleanup.path().expect("reserved path remains available");
        TemporaryPath { path, cleanup }
    }

    struct TemporaryDatabase<H>(OwnedTemporaryDatabase<H>);

    impl<H> TemporaryDatabase<H> {
        fn create<E>(
            path: &TemporaryPath,
            constructor: impl FnOnce(&std::path::Path) -> Result<H, E>,
        ) -> Result<Self, TemporaryConstructionError<E>> {
            OwnedTemporaryDatabase::create(&path.cleanup, constructor).map(Self)
        }
    }

    impl<H> std::ops::Deref for TemporaryDatabase<H> {
        type Target = H;

        fn deref(&self) -> &Self::Target {
            self.0.handle()
        }
    }

    #[test]
    fn query_registry_is_owned_by_execution_service() {
        let path = tmp_path("query_registry_ownership");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let config = ServerConfig::default();
        let active_capacity = config.max_inflight_reads + config.max_write_queue_depth + 1;
        let retained_capacity = config.max_retained_queries;

        let service = ExecutionService::start(db.clone(), config).expect("service starts");
        assert_eq!(
            service.query_registry.bounds(),
            (
                active_capacity,
                retained_capacity,
                std::time::Duration::from_secs(360)
            )
        );
        assert_eq!(service.shutdown(), ShutdownResult::Stopped);
    }

    /// Every successfully constructed `ExecutionService` owns exactly one
    /// `ShutdownCoordinator` plus a `Lifecycle` view sharing its inner state, with all nine D7 action
    /// slots supplied. Runs the real `ExecutionService::start` production path (which converges on
    /// `finish_start`, the same site `start_with_test_hooks` uses), then invokes
    /// `shutdown_coordinator().shutdown()` ONLY here in the test — never in production.
    ///
    /// This idle service has zero
    /// writer registrations, so the real default `FinishCommits` closure's
    /// `wait_for_class_drained(WorkClass::Writer)` must take the zero-count fast path and return
    /// without parking — proven here by the synchronous `Stopped` result and a `Completed` D7 index-3
    /// (`FinishCommits`) barrier, not by a timing assertion.
    ///
    /// This idle service likewise has
    /// zero reader registrations, so the real default `DrainReaders` closure's
    /// `wait_for_class_drained(WorkClass::Reader)` must take the same zero-count fast path — proven
    /// here by the synchronous `Stopped` result and a `Completed` D7 index-5 (`DrainReaders`) barrier.
    /// The new held-stream test `drain_readers_waits_for_stream_registration_before_stopping` proves
    /// the blocking/wakeup path this idle scaffold cannot exercise.
    #[test]
    fn execution_service_constructs_full_shutdown_scaffold() {
        let path = tmp_path("scaffold");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        // Retain a clone (Phase 5 Slice 20.2-S3o) so the shared scheduler's own terminal state
        // can be observed independently of the service, proving slot 5 addresses the SAME scheduler
        // rather than a separately constructed test scheduler.
        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("service starts");

        assert_eq!(service.lifecycle.state(), LifecycleState::Running);
        assert_eq!(
            service.shutdown_coordinator().lifecycle().state(),
            LifecycleState::Running
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0,
            "an idle service has no writer registration before shutdown"
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0,
            "an idle service has no reader registration before shutdown"
        );
        assert_eq!(
            db.scheduler_state(),
            grax::SchedulerState::Running,
            "the shared scheduler is running before shutdown"
        );

        let result = service.shutdown_coordinator().shutdown();
        assert_eq!(result, ShutdownResult::Stopped);

        // The transition is observed through the SERVICE's own stored field, proving it shares the
        // coordinator's `LifecycleInner` rather than being an independently constructed copy.
        assert_eq!(service.lifecycle.state(), LifecycleState::Stopped);

        // The retained clone observes the SAME scheduler's clean terminal stop (Phase 5 Slice
        // 20.2-S3o): the default slot-5 action's `begin_shutdown`+`join` reached the exact
        // shared `IndexScheduler` this externally held `db` clone also addresses.
        assert_eq!(db.scheduler_state(), grax::SchedulerState::Stopped);

        let barriers = service.shutdown_coordinator().barriers();
        assert_eq!(barriers.len(), ShutdownStep::ALL.len());
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());
        assert_eq!(barriers[3].step, ShutdownStep::FinishCommits);
        assert_eq!(barriers[3].outcome, ShutdownStepOutcome::Completed);
        assert_eq!(barriers[4].step, ShutdownStep::StopScheduler);
        assert_eq!(barriers[4].outcome, ShutdownStepOutcome::Completed);
        assert_eq!(barriers[5].step, ShutdownStep::DrainReaders);
        assert_eq!(barriers[5].outcome, ShutdownStepOutcome::Completed);
        assert!(barriers
            .iter()
            .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0
        );
    }

    /// D7 slot 9 (`ReleaseBackend`)
    /// explicitly releases the database's one-active-service claim while the just-shut-down service
    /// remains allocated and readable. The real behavioral proof is the lower-level
    /// `Database::try_claim_service` primitive winning again (and the grant counter advancing) — not
    /// merely an internal `Arc` reference count, which could be satisfied by an unrelated bookkeeping
    /// bug.
    ///
    /// Phase 5 Slice 20.2 holistic-review follow-up: a released claim alone does NOT mean
    /// `ExecutionService::start` may reuse this exact `db` handle — D7 slot 5 (`StopScheduler`)
    /// already permanently joined its one shared scheduler, so `start` now additionally refuses with
    /// `Error::SchedulerStopped` (proven below) rather than admitting a "Running" service that could
    /// never actually drive maintenance work to completion.
    #[test]
    fn release_backend_releases_claim_while_service_handle_remains_readable() {
        let path = tmp_path("release_backend_readable");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        let first = ExecutionService::start(db.clone(), ServerConfig::default())
            .expect("first service starts");
        let scheduler_id = first.scheduler_id();
        assert!(
            db.is_serving(),
            "the claim is held while the first service is running"
        );
        let grants_before = db.service_claim_grants();

        // A duplicate start while the first service is still running is refused before shutdown,
        // proving the claim genuinely gates a second start (not merely observed as a side effect).
        match ExecutionService::start(db.clone(), ServerConfig::default()) {
            Ok(_) => panic!("a second start while the first service is running must be refused"),
            Err(grax::Error::Core(grax_core::CoreError::AlreadyServing)) => {}
            Err(_) => panic!("expected AlreadyServing"),
        }
        assert_eq!(
            db.service_claim_grants(),
            grants_before,
            "a refusal never grants"
        );

        let result = first.shutdown_coordinator().shutdown();
        assert_eq!(result, ShutdownResult::Stopped);

        let barriers = first.shutdown_coordinator().barriers();
        assert_eq!(barriers.len(), ShutdownStep::ALL.len());
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());
        assert_eq!(barriers[8].step, ShutdownStep::ReleaseBackend);
        assert_eq!(barriers[8].outcome, ShutdownStepOutcome::Completed);
        assert!(barriers
            .iter()
            .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));

        // While the FIRST `Arc<ExecutionService>` is still retained: the claim is released and the
        // service's own state/introspection remain readable.
        assert!(!db.is_serving(), "slot 9 must have released the claim");
        assert_eq!(first.state(), ServiceState::Stopped);
        assert_eq!(
            first.scheduler_id(),
            scheduler_id,
            "introspection stays readable"
        );

        // The claim genuinely transitioned idle->active again through the SAME lower-level primitive
        // `ExecutionService::start` itself uses — not merely an internal reference-count observation.
        // Dropped immediately so the claim is idle again for the refusal proven next.
        let reclaim = db
            .try_claim_service(ServerConfig::default().fingerprint())
            .expect("the released claim can be won again through the same primitive");
        assert_eq!(
            db.service_claim_grants(),
            grants_before + 1,
            "the shared claim actually transitioned idle->active again, not merely an internal \
             reference count observation"
        );
        drop(reclaim);

        // Phase 5 Slice 20.2 holistic-review follow-up: this exact `db` handle's one shared scheduler
        // was already permanently joined by the first service's D7 slot 5 (`StopScheduler`), and only
        // a fresh `Database::open`/`create` spawns a new one — so even with the claim idle again,
        // `ExecutionService::start` must refuse rather than admit a second "Running" service that
        // could never actually drive maintenance work to completion.
        match ExecutionService::start(db.clone(), ServerConfig::default()) {
            Ok(_) => panic!(
                "a second start on the same db handle must be refused once its scheduler is stopped"
            ),
            Err(grax::Error::SchedulerStopped) => {}
            Err(other) => panic!("expected SchedulerStopped, got {other:?}"),
        }

        // The first service's handle remains readable after the refused restart attempt.
        assert_eq!(first.state(), ServiceState::Stopped);
        assert_eq!(first.scheduler_id(), scheduler_id);

        // Repeating shutdown on the first service returns the same retained result without
        // appending barriers or re-releasing/re-acquiring anything.
        let repeat = first.shutdown_coordinator().shutdown();
        assert_eq!(repeat, ShutdownResult::Stopped);
        assert_eq!(first.shutdown_coordinator().barriers().len(), 9);
    }

    /// Regression for a code-review finding on the `SchedulerStopped` fix above: an EARLIER claim
    /// attempt that then failed config validation must NOT poison a later, valid first-ever `start` on
    /// a database whose scheduler was deliberately stopped up front (the existing
    /// `http_index_wrapper_commit_truthful_at_min_floor`-style test technique). This specifically
    /// guards against a grant-count-based discriminator (`service_claim_grants() > 1`), which an
    /// invalid-then-valid sequence would defeat: the invalid attempt wins and releases the claim,
    /// incrementing `grants` to 1 without ever fully starting a service, so a naive `grants() > 1`
    /// check would incorrectly refuse the second, valid attempt too. `has_ever_started_service()` is
    /// set only by `finish_start` on a FULLY successful start, so it stays `false` through the failed
    /// attempt and correctly permits this one.
    #[test]
    fn invalid_start_attempt_does_not_poison_a_later_valid_first_start_on_a_stopped_scheduler() {
        let path = tmp_path("invalid_then_valid_start_stopped_scheduler");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        db.begin_shutdown();
        db.join().expect("join scheduler");
        assert!(!db.has_ever_started_service());

        // An invalid config wins the claim, then fails validation; the claim releases (RAII) but
        // `has_ever_started_service()` must remain false since no service ever fully started.
        let invalid_config = ServerConfig {
            max_read_concurrency: 0,
            ..ServerConfig::default()
        };
        match ExecutionService::start(db.clone(), invalid_config) {
            Ok(_) => panic!("a config with max_read_concurrency == 0 must be rejected"),
            Err(grax::Error::InvalidServerConfig(_)) => {}
            Err(other) => panic!("expected InvalidServerConfig, got {other:?}"),
        }
        assert!(
            !db.has_ever_started_service(),
            "a failed start must not mark this database as having started a service"
        );
        assert!(!db.is_serving(), "the failed claim must have released");

        // The valid first-ever start must still succeed despite the earlier failed attempt AND the
        // scheduler still being stopped.
        let svc = ExecutionService::start(db.clone(), ServerConfig::default())
            .expect("a valid first-ever start must succeed even with a pre-stopped scheduler");
        assert!(db.has_ever_started_service());
        assert_eq!(
            svc.shutdown_coordinator().shutdown(),
            ShutdownResult::Stopped
        );
    }

    /// Regression for the same code-review finding: directly winning and dropping the raw
    /// `Database::try_claim_service` primitive (never going through `ExecutionService::start`) must
    /// also NOT count as "a service fully started" — only `finish_start` may set
    /// `has_ever_started_service()`. This guards against any discriminator based on `grants()` alone,
    /// which a raw claim/drop cycle increments without ever constructing a service.
    #[test]
    fn a_raw_claim_drop_cycle_does_not_mark_a_service_as_ever_started() {
        let path = tmp_path("raw_claim_drop_does_not_mark_started");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        db.begin_shutdown();
        db.join().expect("join scheduler");

        let raw = db
            .try_claim_service(ServerConfig::default().fingerprint())
            .expect("raw claim wins on an idle claim");
        assert_eq!(db.service_claim_grants(), 1);
        drop(raw);
        assert!(
            !db.has_ever_started_service(),
            "a raw claim/drop cycle must not mark a service as ever started"
        );

        let svc = ExecutionService::start(db.clone(), ServerConfig::default())
            .expect("a first-ever start must still succeed after a raw claim/drop cycle");
        assert!(db.has_ever_started_service());
        assert_eq!(
            svc.shutdown_coordinator().shutdown(),
            ShutdownResult::Stopped
        );
    }

    // ---- S3s: the complete D7 trace, proven under combined Writer+Reader load (owns A6) -------------

    /// Through the REAL
    /// `default_shutdown_coordinator` production table (via `start_with_test_hooks_and_lifecycle`,
    /// never a synthetic/injected action table), hold a real write past the storage pre-commit
    /// cancellation boundary AND a real streaming read past its columns handshake AT THE SAME TIME, so
    /// the shared lifecycle carries one live Writer registration and one live Reader registration
    /// simultaneously. Drive shutdown on a separate thread and prove the exact nine-step D7 order
    /// entirely through `TestEvent`s / barrier snapshots / completion signals / typed results — never
    /// sleep, elapsed time, sampled-count polling, or any object's destructor order.
    ///
    /// No existing test combines both work classes through the unmodified default table in one run:
    /// `finish_commits_waits_for_past_commit_writer_terminal` and
    /// `drain_readers_waits_for_stream_registration_before_stopping` each hold only ONE class, through
    /// a custom INJECTED action table with the other eight slots as local no-ops. This test is the
    /// first to prove slots 4 and 6 block independently — releasing the Writer must not affect the
    /// still-held Reader — while every other slot (including the real slot-5 scheduler stop and the
    /// real slot-7/9 writer-join/claim-release) runs in its exact D7 position around them.
    #[tokio::test(flavor = "current_thread")]
    async fn default_shutdown_records_exact_d7_trace_under_combined_writer_reader_load() {
        let path = tmp_path("s3s_combined_writer_reader_trace");
        let _guard = TempPath(path.clone());
        let (db, plan) = open_gated_backend(&path);

        let (read_arrived_tx, read_arrived_rx) = std::sync::mpsc::channel::<()>();
        let read_latch = Arc::new(CapLatch::new(read_arrived_tx));
        let (read_completed_tx, read_completed_rx) = std::sync::mpsc::channel::<()>();
        let mut read_hook = TestHook::default();
        read_hook.latch = Some(Arc::clone(&read_latch));
        read_hook.completed = Some(read_completed_tx);

        let (pre_drive_tx, pre_drive_rx) = std::sync::mpsc::channel::<()>();
        let pre_drive_latch = Arc::new(Latch::new(pre_drive_tx));
        let (writer_completed_tx, writer_completed_rx) = std::sync::mpsc::channel::<()>();
        let writer_hook = WriterHook {
            pre_drive_latch: Some(Arc::clone(&pre_drive_latch)),
            completed: Some(writer_completed_tx),
            ..WriterHook::default()
        };

        // The hook-wired lifecycle observes the REAL default coordinator's own events (Phase 5 Slice
        // 20.2-S3s): `start_with_test_hooks_and_lifecycle` still selects `default_shutdown_coordinator`,
        // never a substitute table.
        let (lifecycle_events_tx, lifecycle_events_rx) = std::sync::mpsc::channel::<TestEvent>();
        let lifecycle = Lifecycle::new_with_test_event_sender(lifecycle_events_tx);

        let service = ExecutionService::start_with_test_hooks_and_lifecycle(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            writer_hook,
            lifecycle,
        )
        .expect("service starts");

        // Panic-safe cleanup for ALL THREE real holds, constructed AFTER `service` (S3s review Finding
        // 1) and BEFORE any panic-risking blocking receive or assertion. Rust drops locals in REVERSE
        // declaration order: constructing these guards before `service` would let `service` itself drop
        // FIRST on an unwind, and dropping the service's last `WriterLaneInner` share synchronously
        // joins the real writer thread (`WriterLaneInner::close`) — which cannot finish while a hold
        // this test armed is still blocking it, producing a deadlock-on-test-failure instead of a clean
        // panic. Declaring these guards after `service` ensures they drop BEFORE it on any unwind, so a
        // failed assertion anywhere below can never strand the writer thread, the blocking read task, or
        // (once inside `thread::scope`) the scoped shutdown thread.
        struct GateRelease(grax_storage::FaultPlan);
        impl Drop for GateRelease {
            fn drop(&mut self) {
                self.0.release_blocked_commit();
            }
        }
        struct LatchRelease(Arc<CapLatch>);
        impl Drop for LatchRelease {
            fn drop(&mut self) {
                self.0.open();
            }
        }
        struct PreDriveLatchRelease(Arc<Latch>);
        impl Drop for PreDriveLatchRelease {
            fn drop(&mut self) {
                self.0.open();
            }
        }
        let _write_release_guard = GateRelease(plan.clone());
        let _read_release_guard = LatchRelease(Arc::clone(&read_latch));
        let _pre_drive_release_guard = PreDriveLatchRelease(Arc::clone(&pre_drive_latch));

        // 1. Start the streaming read first: it matches no rows (`MATCH (n) RETURN n` on a fresh,
        //    node-free database), so no queued `ServerReadBatch` can become an extra final registration
        //    owner. Columns arrive before the producer parks at the post-columns latch.
        let handle = service
            .execute_read("MATCH (n) RETURN n".to_string(), HashMap::new())
            .await
            .expect("columns arrive before the post-columns latch parks the producer");
        read_arrived_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("producer arrival at the post-columns latch");

        // 2. Poll one real write once so it registers and enters the real writer lane, then wait for
        //    the pre-drive latch, arm the barrier, open the pre-drive latch, and wait for the commit's
        //    arrival at the (now armed) barrier — the authoritative proof the write is past the storage
        //    pre-commit check. The neutral barrier blocks at the post-precommit commit boundary, so
        //    this armed write can never block the already-parked read (which only ever calls
        //    `read`/`len`).
        let mut write_fut = Box::pin(
            service.execute_write("CREATE (:S3sCombinedTrace)".to_string(), HashMap::new()),
        );
        assert!(
            poll_once(&mut write_fut).is_pending(),
            "one poll must enqueue the write and leave it awaiting its terminal"
        );
        pre_drive_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("writer pre-drive latch arrival before the drive");
        plan.arm_blocked_commit();
        pre_drive_latch.open();
        plan.wait_until_blocked_commit_arrived();

        // 3. Both classes are simultaneously live before shutdown begins.
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            1,
            "the in-flight past-commit write is the sole live Writer registration"
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            1,
            "the held streaming read is the sole live Reader registration"
        );

        let shutdown_result = std::thread::scope(|scope| {
            // Second guards, constructed as the very first statements inside this closure (mirrors the
            // S3n4/S3o6 review discipline): a panicking assertion anywhere in this closure must release
            // BOTH holds before `std::thread::scope` attempts to join the blocked shutdown thread.
            let _inner_write_release_guard = GateRelease(plan.clone());
            let _inner_read_release_guard = LatchRelease(Arc::clone(&read_latch));

            let shutdown_service = Arc::clone(&service);
            let shutdown = scope.spawn(move || shutdown_service.shutdown());

            // Checkpoint 1: the production Writer wait genuinely parks. `ClassWaitParked(Writer)` can
            // only fire from inside the real predicate loop, under the state lock, immediately before
            // `Condvar::wait` — proof the wait itself parked, not merely that `FinishCommits` was
            // entered.
            loop {
                match lifecycle_events_rx.recv_timeout(S3H_FAILSAFE) {
                    Ok(TestEvent::ClassWaitParked(WorkClass::Writer)) => break,
                    Ok(_other) => continue,
                    Err(_) => panic!(
                        "timed out waiting for TestEvent::ClassWaitParked(Writer): the production \
                         wait_for_class_drained call must genuinely park"
                    ),
                }
            }

            // At this point: both registrations remain live, the write has not reached its terminal,
            // and the barrier trace is exactly the completed prefix through slot 3 (CancelWork) — no
            // FinishCommits barrier yet.
            assert_eq!(service.lifecycle.state(), LifecycleState::Draining);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                1
            );
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                1
            );
            assert!(
                writer_completed_rx.try_recv().is_err(),
                "the write must not have reached its terminal yet"
            );
            {
                let barriers = service.shutdown_coordinator().barriers();
                let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
                assert_eq!(
                    steps,
                    ShutdownStep::ALL[..3].to_vec(),
                    "only slots 1-3 may be recorded while FinishCommits is still blocked"
                );
                assert!(barriers
                    .iter()
                    .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));
            }

            // Release the Writer only. The still-held Reader must not be affected.
            plan.release_blocked_commit();
            writer_completed_rx
                .recv_timeout(S3H_FAILSAFE)
                .expect("writer completion signal after the definitive terminal");

            // Checkpoint 2: require FinishCommits/Completed, then StopScheduler/Completed, then the
            // Reader wait genuinely parking — in that exact order. `run_shutdown` is one sequential
            // loop on the shutdown thread, so the single-producer event channel is already strictly
            // ordered; an out-of-order or unexpected barrier here is a real regression, not a race.
            let mut expect_next = ShutdownStep::FinishCommits;
            loop {
                match lifecycle_events_rx.recv_timeout(S3H_FAILSAFE) {
                    Ok(TestEvent::BarrierRecorded(barrier)) => {
                        assert_eq!(
                            barrier.step, expect_next,
                            "barrier recorded out of expected D7 order"
                        );
                        assert_eq!(barrier.outcome, ShutdownStepOutcome::Completed);
                        match expect_next {
                            ShutdownStep::FinishCommits => {
                                expect_next = ShutdownStep::StopScheduler;
                            }
                            ShutdownStep::StopScheduler => break,
                            other => panic!("unexpected barrier step {other:?} in this checkpoint"),
                        }
                    }
                    Ok(TestEvent::ClassWaitParked(WorkClass::Reader)) => panic!(
                        "the Reader wait must not park before the StopScheduler barrier is recorded"
                    ),
                    Ok(_other) => continue,
                    Err(_) => panic!(
                        "timed out waiting for the FinishCommits/Completed -> StopScheduler/Completed \
                         barrier sequence"
                    ),
                }
            }
            loop {
                match lifecycle_events_rx.recv_timeout(S3H_FAILSAFE) {
                    Ok(TestEvent::ClassWaitParked(WorkClass::Reader)) => break,
                    Ok(TestEvent::BarrierRecorded(barrier)) => {
                        panic!("unexpected barrier {barrier:?} before the Reader wait parks")
                    }
                    Ok(_other) => continue,
                    Err(_) => panic!(
                        "timed out waiting for TestEvent::ClassWaitParked(Reader): the production \
                         wait_for_class_drained call must genuinely park"
                    ),
                }
            }

            // Releasing the Writer completed slots 4-5 without releasing or bypassing the independent
            // Reader hold: Writer count is now zero, Reader count remains one, and the completed
            // prefix is exactly slots 1-5.
            assert_eq!(service.lifecycle.state(), LifecycleState::Draining);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                0
            );
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                1
            );
            {
                let barriers = service.shutdown_coordinator().barriers();
                let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
                assert_eq!(
                    steps,
                    ShutdownStep::ALL[..5].to_vec(),
                    "only slots 1-5 may be recorded while DrainReaders is still blocked"
                );
                assert!(barriers
                    .iter()
                    .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));
            }

            // Release the Reader's producer only (not the retained handle yet): the cancelled producer
            // releases its own task/sink shares, but the retained handle must still keep Reader count
            // one and slot 6 blocked — distinguishing a true S3f lifetime drain from merely waiting for
            // task exit.
            read_latch.open();
            read_completed_rx.recv_timeout(S3H_FAILSAFE).expect(
                "producer completion signal after terminal publication + task registration drop",
            );
            assert_eq!(service.lifecycle.state(), LifecycleState::Draining);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                1,
                "the retained handle keeps the Reader class registered after producer completion"
            );
            assert_eq!(
                service.shutdown_coordinator().barriers().len(),
                5,
                "DrainReaders must still be blocked while the handle is retained"
            );

            // Drop the retained handle, synchronously reaching Reader count zero — a test stimulus,
            // never itself the ordering proof; success is established only by the events below.
            drop(handle);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                0
            );

            // Checkpoint 3: require `Stopping` to publish, then slots 6-9 to record `Completed` in
            // exact D7 order.
            let mut saw_stopping = false;
            let mut expect_next = ShutdownStep::DrainReaders;
            loop {
                match lifecycle_events_rx.recv_timeout(S3H_FAILSAFE) {
                    Ok(TestEvent::StatePublished(LifecycleState::Stopping)) => {
                        saw_stopping = true;
                    }
                    Ok(TestEvent::BarrierRecorded(barrier)) => {
                        assert!(
                            saw_stopping,
                            "Stopping must publish before any slot-6..9 barrier is recorded"
                        );
                        assert_eq!(
                            barrier.step, expect_next,
                            "barrier recorded out of expected D7 order"
                        );
                        assert_eq!(barrier.outcome, ShutdownStepOutcome::Completed);
                        expect_next = match expect_next {
                            ShutdownStep::DrainReaders => ShutdownStep::JoinWriter,
                            ShutdownStep::JoinWriter => ShutdownStep::JoinLog,
                            ShutdownStep::JoinLog => ShutdownStep::ReleaseBackend,
                            ShutdownStep::ReleaseBackend => break,
                            other => panic!("unexpected barrier step {other:?} in this checkpoint"),
                        };
                    }
                    Ok(_other) => continue,
                    Err(_) => panic!(
                        "timed out waiting for Stopping publication and the DrainReaders..ReleaseBackend \
                         barrier sequence after the final handle drop"
                    ),
                }
            }

            shutdown.join().expect("the shutdown thread must not panic")
        });

        // The real write outcome: a definitive success despite shutdown's slot-3 cancellation fan-out,
        // because the storage pre-commit check had already passed before cancellation fired.
        let outcome = write_fut
            .await
            .expect("an in-flight durable commit already past pre-commit must not be cancelled");
        assert!(
            matches!(outcome, StatementOutcome::Write { .. }),
            "the commit reached a definitive success: {outcome:?}"
        );

        // Final state: the complete, exact nine-step D7 trace.
        assert_eq!(shutdown_result, ShutdownResult::Stopped);
        assert_eq!(service.lifecycle.state(), LifecycleState::Stopped);
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0
        );
        assert_eq!(
            db.scheduler_state(),
            grax::SchedulerState::Stopped,
            "the real slot-5 action reached the shared scheduler"
        );
        let barriers = service.shutdown_coordinator().barriers();
        assert_eq!(barriers.len(), ShutdownStep::ALL.len());
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());
        assert!(barriers
            .iter()
            .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));
    }

    /// `ServiceState` has exactly five variants, `From<LifecycleState>` is a total,
    /// wildcard-free same-named mapping, and the public `state()` accessor delegates to the service's
    /// one shared lifecycle without regressing after a real terminal transition.
    #[test]
    fn service_state_reflects_five_state_lifecycle() {
        // Phase 1: the exact five-pair mapping table, covering `Failed` and both intermediate states
        // without any production or test-only state mutation backdoor.
        let pairs = [
            (LifecycleState::Running, ServiceState::Running),
            (LifecycleState::Draining, ServiceState::Draining),
            (LifecycleState::Stopping, ServiceState::Stopping),
            (LifecycleState::Stopped, ServiceState::Stopped),
            (LifecycleState::Failed, ServiceState::Failed),
        ];
        for (native, expected) in pairs {
            assert_eq!(ServiceState::from(native), expected);
        }

        // Phase 2: live delegation + no-regression. The production coordinator's full nine-action
        // default table (every slot now live; only slots 3/`CancelWork` and 8/`JoinLog` are permanent
        // no-ops) advances synchronously through `Draining`/`Stopping` straight to `Stopped` when
        // there is no listener subscriber and no registered work to drain/join/release beyond the
        // idle claim, so only `Running` and `Stopped` are observable through a real `ExecutionService`
        // here.
        let path = tmp_path("state_lifecycle");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("service starts");

        assert_eq!(service.state(), ServiceState::Running);

        let result = service.shutdown_coordinator().shutdown();
        assert_eq!(result, ShutdownResult::Stopped);

        for _ in 0..3 {
            assert_eq!(service.state(), ServiceState::Stopped);
        }
    }

    /// Every clone of one `Arc<ExecutionService>` converges on the SAME shutdown run —
    /// concurrent callers all observe `ShutdownResult::Stopped` from a single nine-barrier
    /// coordinator execution, and repeat calls (through the original `Arc` and fresh clones) keep
    /// returning that same cached result without appending more barriers.
    #[test]
    fn service_shutdown_is_single_flight_across_handles() {
        let path = tmp_path("shutdown_single_flight");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("service starts");

        const CALLER_COUNT: usize = 4;
        let launch = Arc::new(std::sync::Barrier::new(CALLER_COUNT + 1));

        let handles: Vec<_> = (0..CALLER_COUNT)
            .map(|_| {
                let service = Arc::clone(&service);
                let launch = Arc::clone(&launch);
                std::thread::spawn(move || {
                    launch.wait();
                    service.shutdown()
                })
            })
            .collect();

        // Release every caller together.
        launch.wait();

        let results: Vec<ShutdownResult> = handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .expect("shutdown caller thread must not panic")
            })
            .collect();

        assert_eq!(results.len(), CALLER_COUNT);
        let first = results[0].clone();
        assert!(
            results.iter().all(|result| *result == first),
            "every concurrent caller must observe the same retained shutdown result"
        );
        assert_eq!(first, ShutdownResult::Stopped);

        assert_eq!(
            service.shutdown_coordinator().barriers().len(),
            9,
            "18/27 would mean the shutdown actions ran more than once across the concurrent callers"
        );

        // Repeat calls through the original `Arc` and a fresh clone must keep returning the same
        // cached terminal result rather than restarting the shutdown run.
        assert_eq!(service.shutdown(), ShutdownResult::Stopped);
        let another_clone = Arc::clone(&service);
        assert_eq!(another_clone.shutdown(), ShutdownResult::Stopped);

        assert_eq!(
            service.shutdown_coordinator().barriers().len(),
            9,
            "repeat calls must not append additional barrier records"
        );
    }

    /// A native call on the shared `ExecutionService` and calls through either transport
    /// adapter's own explicit shutdown entry all route to the ONE owned `ShutdownCoordinator`. The
    /// first call is made through the HTTP adapter (not the native entry), so this proves the real
    /// shutdown run can be entered through an adapter seam, not merely observed after a native-only
    /// run. Both adapters are built exclusively from `Arc::clone` of the one started service, so a
    /// nine-barrier count after all three calls (never 18 or 27) proves single-flight convergence
    /// across every entry family. This is deliberately narrower than S3e: one sequential call per
    /// entry, no concurrency, no repeat matrix — it supports A5 but does not claim it.
    #[test]
    fn adapter_shutdown_entries_route_to_one_coordinator() {
        let path = tmp_path("adapter_shutdown_routing");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("service starts");

        let http_adapter = HttpAdapter::new(Arc::clone(&service), 1_000_000, 4 * 1024 * 1024);
        let grpc_adapter = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default());

        // Enter through the HTTP adapter FIRST, so the real coordinator run is initiated through the
        // new adapter seam rather than only observed after a native call.
        let http_result = http_adapter.shutdown();
        let native_result = service.shutdown();
        let grpc_result = grpc_adapter.shutdown();

        assert_eq!(http_result, ShutdownResult::Stopped);
        assert_eq!(native_result, ShutdownResult::Stopped);
        assert_eq!(grpc_result, ShutdownResult::Stopped);
        assert_eq!(http_result, native_result);
        assert_eq!(native_result, grpc_result);

        assert_eq!(
            service.shutdown_coordinator().barriers().len(),
            9,
            "18/27 would mean a shutdown-entry family ran the nine actions more than once"
        );
    }

    /// Mixed native, HTTP-adapter, and gRPC-adapter shutdown callers racing over
    /// one pointer-identical `Arc<ExecutionService>` converge on a single coordinator run and one
    /// retained terminal result, and calls repeated afterward through those same three entry
    /// families replay that result without executing another barrier sequence. This is the
    /// end-to-end composition S3b (native-only concurrency) and S3d (sequential cross-entry routing)
    /// each support but do not individually claim.
    #[test]
    fn shutdown_converges_across_concurrent_and_repeated_callers() {
        let path = tmp_path("shutdown_convergence");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("service starts");

        let http_adapter = Arc::new(HttpAdapter::new(
            Arc::clone(&service),
            1_000_000,
            4 * 1024 * 1024,
        ));
        let grpc_adapter = Arc::new(GrpcAdapter::new(
            Arc::clone(&service),
            GrpcConfig::default(),
        ));

        // Fixture precondition: both adapters were built exclusively from clones of the ONE started
        // service, so their stored `Arc` is pointer-identical to the retained original.
        assert!(Arc::ptr_eq(&service, http_adapter.execution_service()));
        assert!(Arc::ptr_eq(&service, grpc_adapter.execution_service()));

        const CALLER_COUNT: usize = 6;
        let launch = Arc::new(std::sync::Barrier::new(CALLER_COUNT + 1));

        let mut handles = Vec::with_capacity(CALLER_COUNT);
        for _ in 0..2 {
            let service = Arc::clone(&service);
            let launch = Arc::clone(&launch);
            handles.push(std::thread::spawn(move || {
                launch.wait();
                service.shutdown()
            }));
        }
        for _ in 0..2 {
            let http_adapter = Arc::clone(&http_adapter);
            let launch = Arc::clone(&launch);
            handles.push(std::thread::spawn(move || {
                launch.wait();
                http_adapter.shutdown()
            }));
        }
        for _ in 0..2 {
            let grpc_adapter = Arc::clone(&grpc_adapter);
            let launch = Arc::clone(&launch);
            handles.push(std::thread::spawn(move || {
                launch.wait();
                grpc_adapter.shutdown()
            }));
        }

        // Release every one of the six callers together; the barrier coordinates launch only and is
        // not the behavioral oracle (S2's gated test already proves parked-follower internals).
        launch.wait();

        let results: Vec<ShutdownResult> = handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .expect("shutdown caller thread must not panic")
            })
            .collect();

        assert_eq!(results.len(), CALLER_COUNT);
        let terminal = results[0].clone();
        assert!(
            results.iter().all(|result| *result == terminal),
            "every concurrent native/HTTP/gRPC caller must observe the same retained shutdown result"
        );
        assert_eq!(terminal, ShutdownResult::Stopped);

        assert_eq!(
            service.shutdown_coordinator().barriers().len(),
            9,
            "18/27 would mean repeated barrier execution across the concurrent callers"
        );

        // Repeated phase: sequential post-completion calls through all three entry families must
        // replay the concurrent phase's terminal result rather than rerunning the barrier sequence.
        assert_eq!(service.shutdown(), terminal);
        assert_eq!(service.shutdown_coordinator().barriers().len(), 9);

        assert_eq!(http_adapter.shutdown(), terminal);
        assert_eq!(service.shutdown_coordinator().barriers().len(), 9);

        assert_eq!(grpc_adapter.shutdown(), terminal);
        assert_eq!(service.shutdown_coordinator().barriers().len(), 9);
    }

    /// After a real `ExecutionService` has left `Running` (driven to the terminal `Stopped`
    /// through the real coordinator), every valid direct read, direct write, unified query route, and
    /// admin projection is rejected AT the lifecycle registration gate with the exact typed Busy error
    /// — and no read admission reservation, execution permit, counted snapshot, per-work serving-claim
    /// share, or writer-lane job is ever acquired.
    // `TestHook`/`WriterHook` have module-private fields alongside their `pub(crate)` ones (e.g.
    // `start_log`), so a functional-update literal (`Foo { field: .., ..Default::default() }`) from
    // this module cannot name every field and does not compile (E0451); the mutate-after-`default()`
    // form below is the only way to set multiple hook fields from outside `read_executor`/`writer`.
    #[allow(clippy::field_reassign_with_default)]
    #[tokio::test(flavor = "current_thread")]
    async fn admission_rejects_when_not_running() {
        let path = tmp_path("admission_rejects");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        // Three arrival probes (streaming reads, read-class dispatch, admin projections), opened BEFORE
        // service use: `CapLatch::enter` reports arrival before checking its gate, so an already-open
        // latch records an unexpected task without parking or making timing an oracle.
        let (pre_columns_tx, pre_columns_rx) = std::sync::mpsc::channel::<()>();
        let pre_columns_hold = Arc::new(CapLatch::new(pre_columns_tx));
        pre_columns_hold.open();

        let (dispatch_tx, dispatch_rx) = std::sync::mpsc::channel::<()>();
        let dispatch_drive_hold = Arc::new(CapLatch::new(dispatch_tx));
        dispatch_drive_hold.open();

        let (admin_tx, admin_rx) = std::sync::mpsc::channel::<()>();
        let admin_drive_hold = Arc::new(CapLatch::new(admin_tx));
        admin_drive_hold.open();

        let mut read_hook = TestHook::default();
        read_hook.pre_columns_hold = Some(Arc::clone(&pre_columns_hold));
        read_hook.dispatch_drive_hold = Some(Arc::clone(&dispatch_drive_hold));
        read_hook.admin_drive_hold = Some(Arc::clone(&admin_drive_hold));

        // The writer start log's entry gate is left open/unset (no `entry_latch`), so an unexpected job
        // cannot hang cleanup.
        let writer_start_log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut writer_hook = WriterHook::default();
        writer_hook.start_log = Some(Arc::clone(&writer_start_log));

        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            writer_hook,
        )
        .expect("service starts");

        let shutdown_result = service.shutdown_coordinator().shutdown();
        assert_eq!(shutdown_result, ShutdownResult::Stopped);
        assert_eq!(service.lifecycle.state(), LifecycleState::Stopped);

        // Baselines, taken AFTER the terminal `Stopped` transition and BEFORE any rejected call. The
        // real production coordinator has already run D7 slot 9 (Phase 5 Slice 20.2-S3r), so the
        // service's own guard cell is already `None` here — the proof is that rejected entries do not
        // change any of these baselines (in particular, a rejected entry must not re-populate the
        // already-released guard cell).
        let reserved_baseline = service.reserved_bytes();
        let queue_depth_baseline = service.read_queue_depth();
        let active_reads_baseline = service.active_reads();
        let active_writes_baseline = service.active_writes();
        let guard_strong_baseline = service._guard.strong_count();
        assert_eq!(
            guard_strong_baseline, None,
            "the production coordinator's slot 9 must have already released the service's own \
             guard cell"
        );

        // 1. Direct `execute_read`.
        let err = match service
            .execute_read("RETURN 1 AS n".to_string(), HashMap::new())
            .await
        {
            Ok(_) => panic!("a stopped service must reject a direct read"),
            Err(e) => e,
        };
        assert!(matches!(err, ServerReadError::AdmissionClosed));
        assert_eq!(err.code(), ErrorCode::Busy);

        // 2. Direct `execute_write`.
        let err = match service
            .execute_write("CREATE (:S3cDirect)".to_string(), HashMap::new())
            .await
        {
            Ok(_) => panic!("a stopped service must reject a direct write"),
            Err(e) => e,
        };
        assert!(matches!(err, ServerWriteError::AdmissionClosed));
        assert_eq!(err.code(), ErrorCode::Busy);

        // 3. Public `execute_query`, a valid Read-class statement — proves the delegate chain reaches
        //    the controlled gate.
        let mut lane_out: Option<&'static str> = None;
        let err = match service
            .execute_query(
                QueryMode::Read,
                "RETURN 1 AS n".to_string(),
                HashMap::new(),
                None,
                &mut lane_out,
            )
            .await
        {
            Ok(_) => panic!("a stopped service must reject a Read-mode public query"),
            Err(e) => e,
        };
        match err {
            ServerQueryError::Read(ServerReadError::AdmissionClosed) => {}
            other => panic!("expected ServerQueryError::Read(AdmissionClosed), got {other:?}"),
        }
        assert_eq!(err.code(), ErrorCode::Busy);
        assert_eq!(lane_out, None);

        // 4. `execute_query_controlled`, a valid Read-class modifier — exercises the controlled/
        //    read-dispatch family boundary without spawning it; proves a caller entering that
        //    crate-private seam directly cannot bypass the gate either.
        let mut lane_out: Option<&'static str> = None;
        let err = match service
            .execute_query_controlled(
                QueryMode::Read,
                "EXPLAIN MATCH (p:Person) RETURN p.age".to_string(),
                HashMap::new(),
                None,
                &mut lane_out,
                ExecutionControl::uncontrolled(),
            )
            .await
        {
            Ok(_) => panic!("a stopped service must reject a controlled read-class modifier query"),
            Err(e) => e,
        };
        match err {
            ServerQueryError::Read(ServerReadError::AdmissionClosed) => {}
            other => panic!("expected ServerQueryError::Read(AdmissionClosed), got {other:?}"),
        }
        assert_eq!(err.code(), ErrorCode::Busy);
        assert_eq!(lane_out, None);

        // 5. `execute_query_controlled`, a valid Write-class statement.
        let mut lane_out: Option<&'static str> = None;
        let err = match service
            .execute_query_controlled(
                QueryMode::Write,
                "CREATE (:S3cControlled)".to_string(),
                HashMap::new(),
                None,
                &mut lane_out,
                ExecutionControl::uncontrolled(),
            )
            .await
        {
            Ok(_) => panic!("a stopped service must reject a controlled write-class query"),
            Err(e) => e,
        };
        match err {
            ServerQueryError::Write(ServerWriteError::AdmissionClosed) => {}
            other => panic!("expected ServerQueryError::Write(AdmissionClosed), got {other:?}"),
        }
        assert_eq!(err.code(), ErrorCode::Busy);
        assert_eq!(lane_out, None);

        // 6. `index_job`.
        let err = match service.index_job(1).await {
            Ok(_) => panic!("a stopped service must reject index_job"),
            Err(e) => e,
        };
        assert!(matches!(err, ServerAdminError::Admission));
        assert_eq!(err.code(), ErrorCode::Busy);

        // 7. `list_indexes`.
        let err = match service.list_indexes().await {
            Ok(_) => panic!("a stopped service must reject list_indexes"),
            Err(e) => e,
        };
        assert!(matches!(err, ServerAdminError::Admission));
        assert_eq!(err.code(), ErrorCode::Busy);

        // 8. `schema`.
        let err = match service.schema().await {
            Ok(_) => panic!("a stopped service must reject schema"),
            Err(e) => e,
        };
        assert!(matches!(err, ServerAdminError::Admission));
        assert_eq!(err.code(), ErrorCode::Busy);

        // No-acquisition assertions: every observed resource/hook stays at its pre-call baseline.
        assert_eq!(service.reserved_bytes(), reserved_baseline);
        assert_eq!(service.read_queue_depth(), queue_depth_baseline);
        assert_eq!(service.active_reads(), active_reads_baseline);
        assert_eq!(service.active_writes(), active_writes_baseline);
        // No absolute `open_read_txn_count()` check: a counted snapshot opens only inside the gated
        // `spawn_blocking` closure, so the empty `pre_columns_rx`/`dispatch_rx`/`admin_rx` hook probes
        // below already prove deterministically that no rejected call opened one — an absolute count
        // would be nondeterministic against the still-live background index scheduler's own read txns.
        assert_eq!(service._guard.strong_count(), guard_strong_baseline);

        assert!(
            pre_columns_rx.try_recv().is_err(),
            "no streaming read reached its drive"
        );
        assert!(
            dispatch_rx.try_recv().is_err(),
            "no read-class dispatch reached its drive"
        );
        assert!(
            admin_rx.try_recv().is_err(),
            "no admin projection reached its drive"
        );
        assert!(
            writer_start_log.lock().unwrap().is_empty(),
            "no writer-lane job started"
        );
    }

    /// Poll a future exactly once with a no-op waker (mirrors `read_executor::phase5_tests::poll_once`; a
    /// separate copy because that helper is private to its own module). Used so a submission future can
    /// be driven to its first await point deterministically, without depending on the current-thread
    /// runtime's own task scheduling to reach the same point.
    fn poll_once<F: Future + Unpin>(fut: &mut F) -> Poll<F::Output> {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        // Unconstrained: with the task's cooperative budget used up, a budgeted wait can report
        // pending without completing, and the no-op waker never polls it again.
        Pin::new(&mut tokio::task::coop::unconstrained(fut)).poll(&mut cx)
    }

    /// The default coordinator's D7 slot 1 calls the production `signal_stop()` on the
    /// EXACT same `Arc<StopListenersInner>` `ExecutionService::listener_control()` exposes.
    /// Subscribing through the real service accessor BEFORE calling the real `shutdown()` entry,
    /// then polling the resulting receiver's `wait_for_stop()` exactly once with a no-op waker,
    /// proves together that: the default slot-1 action called the production `signal_stop()`; the
    /// closure's clone and `ExecutionService.listener_control` share one
    /// `Arc<StopListenersInner>`; the retained watch value is `true`; and the synchronous
    /// coordinator did not wait for receiver scheduling or listener exit. A closure capturing a
    /// different control would leave this receiver pending and fail this single deterministic poll
    /// instead of hanging the test.
    #[test]
    fn shutdown_signals_service_listener_control() {
        let path = tmp_path("listener_control_identity");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("service starts");

        let mut receiver = service.listener_control().subscribe();

        let result = service.shutdown();
        assert_eq!(result, ShutdownResult::Stopped);

        let mut wait_fut = Box::pin(receiver.wait_for_stop());
        assert_eq!(
            poll_once(&mut wait_fut),
            Poll::Ready(()),
            "the real service shutdown must have published through the exact control this \
             receiver subscribed to"
        );
    }

    /// A receiver that previously registered through the service's real listener control,
    /// then vanished before any successful stop publication, is a genuine delivery anomaly — not
    /// the benign never-subscribed case. The default slot-1 action maps
    /// `SignalStopError::DeliveryFailed` to a typed `ShutdownActionError`; the existing S2
    /// `run_shutdown` core records it as the first failure at `ShutdownStep::StopListeners`, still
    /// attempts every later step (all nine barriers are recorded), and settles on `Failed` — the
    /// focused production proof that the error reaches the S2 core, later
    /// cleanup slots are still attempted, and admission is never reopened. Subscribe, drop, and
    /// shutdown run sequentially on this one test thread with no concurrently racing subscriber, so
    /// the required `DeliveryFailed` classification is deterministic and is not subject to the
    /// stale-`false` best-effort caveat that applies only to a genuinely never-subscribed control.
    #[test]
    fn listener_stop_delivery_failure_reaches_shutdown_core() {
        let path = tmp_path("listener_control_delivery_failure");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("service starts");

        // Establish historical subscription, then drop the receiver before any successful
        // publication, so the later `signal_stop()` inside `shutdown()` observes a real
        // vanished-receiver anomaly rather than the benign never-subscribed case.
        let receiver = service.listener_control().subscribe();
        drop(receiver);

        let result = service.shutdown();
        assert_eq!(
            result,
            ShutdownResult::Failed(ShutdownFailure {
                step: ShutdownStep::StopListeners,
                cause: ShutdownFailureCause::Action(ShutdownActionError::new(
                    SignalStopError::DeliveryFailed.to_string()
                )),
            }),
            "the vanished receiver must surface as StopListeners/DeliveryFailed, not Stopped"
        );

        let report = service.shutdown_coordinator().project_shutdown_report();
        assert_eq!(report.status(), ShutdownStatus::Failed);
        assert_eq!(report.failed_step(), Some(ShutdownStep::StopListeners));

        let barriers = service.shutdown_coordinator().barriers();
        assert_eq!(
            barriers.len(),
            ShutdownStep::ALL.len(),
            "every step must still be attempted despite the slot-1 failure"
        );
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());

        assert_eq!(service.state(), ServiceState::Failed);
    }

    /// After a write is accepted onto
    /// the writer lane's bounded FIFO queue, its `WorkClass::Writer` lifecycle registration remains
    /// present while the job is queued/parked, even after the SUBMITTING service future is dropped — it
    /// is removed only when the job reaches its definitive terminal, which here is observed via the
    /// deterministic writer completion signal (never a sleep or `active_writes()` count). This is the
    /// regression boundary at which S3c's service-local `drop(registration)` after the await would have
    /// removed the entry as soon as the caller stopped awaiting it, rather than when the job itself
    /// finished.
    #[allow(clippy::field_reassign_with_default)]
    #[tokio::test(flavor = "current_thread")]
    async fn writer_registration_outlives_job_until_completion() {
        let path = tmp_path("writer_registration_lifetime");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        // The per-job entry latch parks the dequeued job (after RAII active+1) before the gate/drive;
        // its arrival channel proves the job has actually been dequeued and parked, not merely enqueued.
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let entry_latch = Arc::new(Latch::new(arrived_tx));
        // The existing per-job completion signal fires at the very end of `process_job`'s tail — after
        // the terminal is published AND (by design) the job's registration has been dropped — so
        // receiving it is the deterministic "registration has been removed" boundary.
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();

        let mut writer_hook = WriterHook::default();
        writer_hook.entry_latch = Some(Arc::clone(&entry_latch));
        writer_hook.completed = Some(completed_tx);

        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            writer_hook,
        )
        .expect("service starts");
        assert_eq!(service.query_registry.counts(), (0, 0));

        // 2. Pin the direct `execute_write` future and manually poll it ONCE with a no-op waker, so it
        //    parses+classifies, registers, enqueues onto the writer lane, and starts awaiting its
        //    terminal — without depending on the current-thread runtime driving it further.
        let mut fut = Box::pin(
            service.execute_write("CREATE (:S3f1WriterLifetime)".to_string(), HashMap::new()),
        );
        assert!(
            poll_once(&mut fut).is_pending(),
            "one poll must enqueue the write and leave it awaiting its terminal, not resolved"
        );

        // 3. Wait for the entry-latch arrival: the `WriteJob` has been dequeued onto the dedicated writer
        //    thread and is blocked there, before the gate/drive.
        arrived_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("writer entry latch arrival before the drive");

        // 4. The accepted job is the sole live registration: Writer count one, Reader count zero.
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            1
        );
        assert_eq!(
            service.query_registry.counts(),
            (1, 0),
            "the direct write's generated query registration is active with the parked job"
        );

        // 5. Drop the submitting future WHILE the writer thread is still parked at the entry latch. The
        //    queued `WriteJob` — not this future — owns the registration, so it must survive the drop
        //    (this also arms the job's cancel-on-drop token, but that changes the job's eventual OUTCOME,
        //    not the requirement that it stay registered until that outcome is definitive).
        drop(fut);
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            1,
            "the queued job's registration must survive the dropped submitting future"
        );
        assert_eq!(
            service.query_registry.counts(),
            (1, 0),
            "dropping the submitting future must not retire the queued job's query registration"
        );

        // 6. Release the parked job. It now observes its cancelled token, reaches its definitive internal
        //    terminal, publishes it, and (by design) drops its registration — all BEFORE signaling
        //    the completion channel awaited here.
        entry_latch.open();
        completed_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("writer completion signal after the definitive terminal");

        // 7. The definitive terminal has been reached and the registration removed: Writer count zero.
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );
        assert_eq!(
            service.query_registry.counts(),
            (0, 1),
            "the direct write's generated query registration becomes retained at final job drop"
        );
        for handle in service.query_registry.retained_handles() {
            assert_eq!(
                service.query_registry.terminal_outcome(&handle),
                Some(QueryTerminalOutcome::disconnect()),
                "the dropped response future records disconnect before signalling the writer"
            );
            assert!(service.query_registry.expire_retained(&handle));
            assert_eq!(
                service.query_registry.state(&handle),
                crate::query_registry::QueryEntryState::Absent
            );
        }
    }

    // ---- S3n4: a real past-commit write blocks D7 slot 4 -------------------------------------------

    /// The sole FI-08 setup site (Phase R Slice 6 sub-slice 6d): a fresh gated database with an
    /// armed-on-demand fault plan, wrapped in the facade. Both consumers below call this -- the one
    /// neutral constructor-call site for FI-08; each arms the blocked-commit barrier at its
    /// own point. The `wait_until_blocked_commit_arrived` helper exposes a genuine condvar-based
    /// wait rather than a polled arrival counter observed through a `wait_until`-style spin helper --
    /// this suite's own discipline forbids inferring ordering from a sampled count. The neutral
    /// barrier blocks the selected implementation at the commit's own post-precommit boundary once
    /// armed, which is the authoritative "durable commit has begun" proof: the storage pre-commit
    /// cancellation check has already passed.
    fn open_gated_backend(path: &std::path::Path) -> (Database, grax_storage::FaultPlan) {
        let plan = grax_storage::FaultPlan::new();
        let storage = grax_storage::Database::create_with_fault_plan_for_test(path, plan.clone())
            .expect("create gated storage");
        let db = Database::from_storage_for_test(storage).expect("wrap gated database");
        (db, plan)
    }

    /// A status injected at the commit of a real server write reaches the typed terminal with the
    /// stable code and public wording and none of the engine's text. A conflict leaves the writer lane
    /// usable; a status that says the store can no longer write refuses the next write until reopen.
    /// A commit conflict is the server's existing `WriteLaneBusy` terminal, asserted as it is.
    #[tokio::test(flavor = "current_thread")]
    async fn an_injected_commit_status_reaches_the_write_terminal_with_a_stable_code() {
        use grax_storage::{FaultStatusKind, StorageError};

        const ENGINE_TEXT: &str = "ServerEngineText-9c27";
        let start = |db: &Database| {
            ExecutionService::start_with_test_hooks(
                db.clone(),
                ServerConfig::default(),
                TestHook::default(),
                WriterHook::default(),
            )
            .expect("service starts")
        };

        type Shape = fn(&ServerWriteError) -> bool;
        let cases: [(FaultStatusKind, String, Shape, ErrorCode, &str); 3] = [
            (
                FaultStatusKind::Corruption,
                format!("Corruption: {ENGINE_TEXT}"),
                |e| {
                    matches!(
                        e,
                        ServerWriteError::Query(grax::Error::Exec(grax_query::ExecError::Storage(
                            StorageError::Corrupt(_)
                        )))
                    )
                },
                ErrorCode::Corruption,
                "The database contains invalid or corrupted data.",
            ),
            (
                FaultStatusKind::Io,
                format!("IO error: No space left on device: {ENGINE_TEXT}"),
                |e| {
                    matches!(
                        e,
                        ServerWriteError::Query(grax::Error::Exec(grax_query::ExecError::Storage(
                            StorageError::NoSpace
                        )))
                    )
                },
                ErrorCode::IoError,
                "The storage operation failed.",
            ),
            (
                FaultStatusKind::Busy,
                format!("Resource busy: {ENGINE_TEXT}"),
                |e| matches!(e, ServerWriteError::WriteLaneBusy),
                ErrorCode::Busy,
                "The database is busy; try again later.",
            ),
        ];
        for (n, (kind, message, shape, code, public)) in cases.into_iter().enumerate() {
            let path = tmp_path("injected_commit_status");
            let _guard = TempPath(path.clone());
            let (db, plan) = open_gated_backend(&path);
            let service = start(&db);
            let sequence = db.storage().commit_seq().unwrap();
            plan.arm_next_commit_failure_with_status(kind, message);
            let error = service
                .execute_write(format!("CREATE (:ServerStatusFail{n})"), HashMap::new())
                .await
                .expect_err("the armed status fails the write");
            assert!(shape(&error), "case {n}: {error:?}");
            assert_eq!(error.code(), code, "case {n}");
            assert_eq!(error.code().public_message(), public, "case {n}");
            assert!(
                !format!("{error} {error:?}").contains(ENGINE_TEXT),
                "case {n}: {error:?}"
            );
            assert_eq!(db.storage().commit_seq().unwrap(), sequence, "case {n}");
            let next = format!("CREATE (:ServerStatusOk{n})");
            let second = service.execute_write(next.clone(), HashMap::new()).await;
            let (db, service) = if code == ErrorCode::Busy {
                second.expect("the next write commits");
                (db, service)
            } else {
                let refusal = second.expect_err("the store can no longer write");
                assert!(
                    matches!(
                        &refusal,
                        ServerWriteError::Query(grax::Error::Storage(
                            StorageError::WriteRefused { .. }
                        ))
                    ),
                    "case {n}: {refusal:?}"
                );
                assert_eq!(refusal.code(), ErrorCode::StorageUnavailable, "case {n}");
                assert_eq!(db.storage().commit_seq().unwrap(), sequence, "case {n}");
                assert_eq!(
                    service.shutdown_coordinator().shutdown(),
                    ShutdownResult::Stopped
                );
                drop(service);
                drop(db);
                let db = Database::open(&path).expect("reopen");
                let service = start(&db);
                service
                    .execute_write(next, HashMap::new())
                    .await
                    .expect("a reopened store takes writes");
                (db, service)
            };
            assert_eq!(db.storage().commit_seq().unwrap(), sequence + 1, "case {n}");
            assert_eq!(
                service.shutdown_coordinator().shutdown(),
                ShutdownResult::Stopped
            );
        }
    }

    /// D7 slot 4 (`FinishCommits`)
    /// blocks on the production `wait_for_class_drained(WorkClass::Writer)` while a REAL write is
    /// already past the storage pre-commit check — a blocked commit at the neutral barrier, the same
    /// authoritative proof `phase5_gate::fsync_durability_scenario` uses — and only records `Completed`
    /// after that write reaches its definitive terminal and drops its S3f registration. Uses an
    /// instrumented `FinishCommits` action around the exact production wait call (rather than a
    /// writer-lane hook), so this test changes no `writer.rs` code and needs no polling oracle.
    #[tokio::test(flavor = "current_thread")]
    async fn finish_commits_waits_for_past_commit_writer_terminal() {
        let path = tmp_path("s3n4_finish_commits_past_commit");
        let _guard = TempPath(path.clone());
        let (db, plan) = open_gated_backend(&path);

        // Panic-safe cleanup: release the barrier on any unwind so a failed assertion can never
        // strand the writer thread or the shutdown thread. Constructed as the FIRST statement after
        // `plan`/`db` exist -- before `pre_drive_rx.recv_timeout`,
        // `plan.wait_until_blocked_commit_arrived()`, or any assertion, all of which can block or
        // panic while the commit may already be blocked at the barrier (armed). Without this, a
        // panic anywhere below could leave the commit permanently blocked, and `service`/`db`'s
        // eventual drop (which deterministically joins the writer lane's thread) would hang the
        // whole test process forever.
        struct GateRelease(grax_storage::FaultPlan);
        impl Drop for GateRelease {
            fn drop(&mut self) {
                self.0.release_blocked_commit();
            }
        }
        let _release_guard = GateRelease(plan.clone());

        // The pre-drive latch lets the test arm the barrier AFTER the write-gate is acquired and
        // BEFORE the drive, so only the commit's own arrival at the barrier ever blocks.
        let (pre_drive_tx, pre_drive_rx) = std::sync::mpsc::channel::<()>();
        let pre_drive_latch = Arc::new(Latch::new(pre_drive_tx));
        let (writer_completed_tx, writer_completed_rx) = std::sync::mpsc::channel::<()>();
        let writer_hook = WriterHook {
            pre_drive_latch: Some(Arc::clone(&pre_drive_latch)),
            completed: Some(writer_completed_tx),
            ..WriterHook::default()
        };

        // One standalone lifecycle (Phase 5 Slice 20.2-S3n4): cloned into the instrumented
        // `FinishCommits` action below and moved into the coordinator, so the writer registration and
        // the slot-4 wait share one registry once `finish_start` derives the service lifecycle from
        // this exact coordinator. Hook-wired via the narrow `Lifecycle::new_with_test_event_sender`
        // bridge (S3n4 review Finding 1) so the production `wait_for_class_drained` emits
        // `TestEvent::ClassWaitParked(WorkClass::Writer)` — under the same state lock, immediately
        // before it ever calls `Condvar::wait` — onto `lifecycle_events_rx` below. Observing that exact
        // event is the ONLY proof the wait itself genuinely parked; merely observing that the
        // `FinishCommits` closure was entered (`finish_entered_rx`, kept below as a coarse ordering
        // anchor) would pass even if `wait_for_class_drained` were a no-op bug, because the write
        // itself is independently blocked at the neutral commit barrier regardless of whether the
        // drain wait does anything at all.
        let (lifecycle_events_tx, lifecycle_events_rx) = std::sync::mpsc::channel::<TestEvent>();
        let lifecycle = Lifecycle::new_with_test_event_sender(lifecycle_events_tx);
        let finish_commits_lifecycle = lifecycle.clone();
        let (finish_entered_tx, finish_entered_rx) = std::sync::mpsc::channel::<()>();
        let shutdown_actions = ShutdownActions::new(
            Box::new(|| Ok(())), // StopListeners
            Box::new(|| Ok(())), // CloseAdmission
            Box::new(|| Ok(())), // CancelWork
            Box::new(move || {
                let _ = finish_entered_tx.send(());
                finish_commits_lifecycle.wait_for_class_drained(WorkClass::Writer);
                Ok(())
            }), // FinishCommits
            Box::new(|| Ok(())), // StopScheduler
            Box::new(|| Ok(())), // DrainReaders
            Box::new(|| Ok(())), // JoinWriter
            Box::new(|| Ok(())), // JoinLog
            Box::new(|| Ok(())), // ReleaseBackend
        );
        let coordinator = ShutdownCoordinator::new(lifecycle, shutdown_actions);

        let service = ExecutionService::start_with_test_hooks_and_shutdown_coordinator(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            writer_hook,
            coordinator,
        )
        .expect("service starts");

        // Poll once: register/enqueue the write and start awaiting its terminal, without depending on
        // the current-thread runtime driving it further.
        let mut fut =
            Box::pin(service.execute_write("CREATE (:S3n4PastCommit)".to_string(), HashMap::new()));
        assert!(
            poll_once(&mut fut).is_pending(),
            "one poll must enqueue the write and leave it awaiting its terminal"
        );

        // Wait for the pre-drive latch: the write gate has been acquired and `begin_write_controlled`
        // succeeded; the drive has not yet started.
        pre_drive_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("writer pre-drive latch arrival before the drive");

        // Arm the barrier only now (so no earlier begin-phase write can block), then release the
        // latch so the drive proceeds; wait for the commit's arrival at the (now armed) barrier — the
        // authoritative proof that the storage pre-commit check has passed and a durable commit is in
        // progress.
        plan.arm_blocked_commit();
        pre_drive_latch.open();
        plan.wait_until_blocked_commit_arrived();

        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            1,
            "the in-flight past-commit write is the sole live writer registration"
        );

        let shutdown_result = std::thread::scope(|scope| {
            // A SECOND `GateRelease`, cloning the same `FaultPlan`, constructed as the very first
            // statement inside this closure (S3n4 review Finding 2). `release_blocked_commit` is
            // idempotent (it just sets `armed = false` and notifies — harmless if called redundantly or
            // if the barrier was never armed), so a second guard costs nothing on the success path. It
            // exists purely for the panic path: if any assertion inside this closure panics,
            // `std::thread::scope` still owns joining the spawned `shutdown` thread before it can
            // return or propagate the panic — but `shutdown` is blocked on `wait_for_class_drained`,
            // which only unblocks once the barrier is released, which only happens when a
            // `GateRelease` drops. The OUTER guard (declared before this closure runs) cannot drop until
            // `thread::scope` itself returns, and `thread::scope` cannot return until `shutdown` is
            // joined — a genuine deadlock with only the outer guard. This inner guard breaks the cycle:
            // a closure's own local variables drop during the closure's own unwind, which happens
            // BEFORE `thread::scope`'s subsequent thread-join loop ever runs, so this guard's `Drop`
            // reliably releases the barrier in time for `shutdown` to make progress and be joined.
            let _inner_release_guard = GateRelease(plan.clone());

            let shutdown_service = Arc::clone(&service);
            let shutdown = scope.spawn(move || shutdown_service.shutdown());

            finish_entered_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .expect("the instrumented FinishCommits action must enter");

            // The actual gating checkpoint (S3n4 review Finding 1): block until the event channel
            // yields `TestEvent::ClassWaitParked(WorkClass::Writer)`, which `wait_for_class_drained`
            // emits under its state lock immediately before EVERY `Condvar::wait` call. This can only
            // fire from inside the real wait loop, so receiving it — rather than merely having received
            // `finish_entered` above — is the proof the wait itself genuinely parked, not merely that
            // the `FinishCommits` action was entered. Other event kinds (e.g. `RegistrationLockAttempted`
            // from the write's own registration, or `StatePublished`/`BarrierRecorded` from the
            // coordinator's own slots 1-3) share this same hook-wired lifecycle's event stream and are
            // deliberately skipped rather than treated as unexpected.
            loop {
                match lifecycle_events_rx.recv_timeout(S3H_FAILSAFE) {
                    Ok(TestEvent::ClassWaitParked(WorkClass::Writer)) => break,
                    Ok(_other) => continue,
                    Err(_) => panic!(
                        "timed out waiting for TestEvent::ClassWaitParked(Writer): the production \
                         wait_for_class_drained call must genuinely park, not merely be entered"
                    ),
                }
            }

            // At this deterministic point: the commit remains blocked at the barrier, so the writer
            // registration is still exactly one, the write has not reached its terminal/completion
            // signal, shutdown has not returned, and the barrier trace is exactly the completed prefix
            // through slot 3 — no `FinishCommits` barrier yet (D10 records a barrier only after its
            // action returns).
            assert_eq!(service.lifecycle.state(), LifecycleState::Draining);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                1
            );
            assert!(
                writer_completed_rx.try_recv().is_err(),
                "the write must not have reached its terminal yet"
            );
            let barriers = service.shutdown_coordinator().barriers();
            let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
            assert_eq!(
                steps,
                vec![
                    ShutdownStep::StopListeners,
                    ShutdownStep::CloseAdmission,
                    ShutdownStep::CancelWork,
                ],
                "only slots 1-3 may be recorded while FinishCommits is still blocked"
            );
            assert!(barriers
                .iter()
                .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));

            // Release the barrier: the in-flight commit finishes.
            plan.release_blocked_commit();

            shutdown.join().expect("the shutdown thread must not panic")
        });

        // The real write outcome: a definitive success despite shutdown's slot-3 cancellation fan-out,
        // because the storage pre-commit check had already passed before cancellation fired.
        let outcome = fut
            .await
            .expect("an in-flight durable commit already past pre-commit must not be cancelled");
        assert!(
            matches!(outcome, StatementOutcome::Write { .. }),
            "the commit reached a definitive success: {outcome:?}"
        );

        // The writer completion signal fires after terminal publication, outcome emission, AND
        // registration drop (S3f1) — so receiving it here is the deterministic "registration removed"
        // boundary that let slot 4 return.
        writer_completed_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("writer completion signal after the definitive terminal");

        assert_eq!(shutdown_result, ShutdownResult::Stopped);
        let barriers = service.shutdown_coordinator().barriers();
        assert_eq!(barriers.len(), ShutdownStep::ALL.len());
        assert_eq!(barriers[3].step, ShutdownStep::FinishCommits);
        assert_eq!(barriers[3].outcome, ShutdownStepOutcome::Completed);
        assert!(barriers
            .iter()
            .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );
    }

    // ---- S3p: the D7 slot-7 JoinWriter adapter over the real Arc-backed WriterLane -----------------

    /// Clean path: through the PRODUCTION
    /// default coordinator (`ExecutionService::start_with_test_hooks`, never a synthetic slot-7
    /// action), invoking shutdown closes this idle service's real writer submission channel and joins
    /// its real `grax-writer` OS thread. The proof is a real loop-exit observation
    /// (`WriterHook::exited`, which `writer_loop` only sends AFTER `recv` observes disconnection) — not
    /// elapsed time, and not `active_writes() == 0` alone (`active_writes` would already read 0 for an
    /// idle lane whose thread is merely blocked in `recv`, so it cannot by itself prove the loop ended).
    #[test]
    fn join_writer_closes_and_joins_real_service_lane() {
        let path = tmp_path("s3p_join_clean");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        let (exited_tx, exited_rx) = std::sync::mpsc::channel::<()>();
        let writer_hook = WriterHook {
            exited: Some(exited_tx),
            ..WriterHook::default()
        };

        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            writer_hook,
        )
        .expect("service starts through the production default coordinator");

        assert!(
            exited_rx.try_recv().is_err(),
            "the real writer thread must still be blocked in recv, sender live, before shutdown"
        );

        // Real, synchronous production shutdown — the D7 slot-7 action closes the service's own
        // `writer` field's shared lane and joins its real OS thread.
        let result = service.shutdown_coordinator().shutdown();
        assert_eq!(result, ShutdownResult::Stopped);

        // The deterministic ordering oracle: the real loop observed its own exit. By construction this
        // can only have been sent AFTER `recv` returned `Err(Disconnected)`, i.e. after slot 7's
        // `close()` dropped the sender and the OS thread actually finished its loop.
        exited_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the real writer loop must observe its own exit by the time shutdown returns");

        assert_eq!(service.lifecycle.state(), LifecycleState::Stopped);
        let barriers = service.shutdown_coordinator().barriers();
        assert_eq!(barriers.len(), ShutdownStep::ALL.len());
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());
        assert_eq!(barriers[6].step, ShutdownStep::JoinWriter);
        assert_eq!(barriers[6].outcome, ShutdownStepOutcome::Completed);
        assert!(barriers
            .iter()
            .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));

        assert_eq!(service.active_writes(), 0);

        // Idempotency: a second direct `close()` — called here from the descendant
        // test module, reaching the service's private `writer` field directly — returns the retained
        // clean result without performing a second join or any further thread/channel transition.
        assert_eq!(service.writer.close(), Ok(()));
    }

    /// Real-thread-panic path: a genuine
    /// WHOLE-THREAD panic on the real `grax-writer` OS thread — injected via `WriterHook::start_log`
    /// (called from `process_job` BEFORE the per-job pipeline's `catch_unwind` boundary), never via
    /// `maybe_panic` (which fires INSIDE that boundary and must keep proving the thread survives a
    /// caught per-job panic — see `phase5_gate::writer_panic_is_isolated_thread_survives_and_secret_not_leaked`,
    /// left untouched below). The production D7 slot-7 `JoinWriter` action must report this real
    /// `JoinHandle::join()` failure as the typed `WriterJoinError`, become the terminal `Failed` result
    /// at exactly this step, and still let slots 8-9 run to completion.
    #[tokio::test(flavor = "current_thread")]
    async fn join_writer_thread_panic_reaches_shutdown_core() {
        let path = tmp_path("s3p_join_panic");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        // Deterministically poison the mutex BEFORE it is ever installed as `start_log`: panicking while
        // holding the lock (under `catch_unwind` on THIS test thread, never the writer thread) leaves it
        // poisoned for every future `.lock()`. This is the one seam `WriterHook::on_entry` calls with a
        // plain `.lock().unwrap()` — deliberately BEFORE the per-job pipeline's own `catch_unwind` — so
        // installing an already-poisoned mutex here makes the REAL `grax-writer` thread unwind outside
        // that boundary, an honest whole-thread panic distinct from the existing caught-per-job-panic
        // fixture.
        let poisoned_start_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let poison_target = Arc::clone(&poisoned_start_log);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _guard = poison_target.lock().unwrap();
            panic!("grax-server test: deterministically poisoning S3p's start_log seam");
        }));
        assert!(
            poisoned_start_log.is_poisoned(),
            "the start_log mutex must be poisoned before it is installed as a writer hook"
        );

        let writer_hook = WriterHook {
            start_log: Some(poisoned_start_log),
            ..WriterHook::default()
        };

        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            writer_hook,
        )
        .expect("service starts through the production default coordinator");

        // Submit one real registered write. `process_job` calls `hook.on_entry(&src)` — which
        // `.lock().unwrap()`s the poisoned `start_log` — BEFORE entering the per-job pipeline's
        // `catch_unwind`, so this panic unwinds the WHOLE `grax-writer` OS thread. The unwind drops the
        // job's `respond` sender without sending, so this future observes the existing internal
        // disconnected-responder classification.
        let write_result = service
            .execute_write("CREATE (:S3pPanic)".to_string(), HashMap::new())
            .await;
        assert!(
            matches!(write_result, Err(ServerWriteError::Internal)),
            "an unwound writer thread must drop the response sender unsent: {write_result:?}"
        );

        // Real, synchronous production shutdown. The panic's unwind already dropped the job's
        // `WriteRegistration`/`ActiveWriteGuard`, so slot 4's `wait_for_class_drained(WorkClass::Writer)`
        // takes its zero-count fast path; slot 7 then closes the remaining sender and joins the
        // already-panicked real `JoinHandle`.
        let shutdown_result = service.shutdown_coordinator().shutdown();

        let expected_error = ShutdownActionError::new(WriterJoinError.to_string());
        assert_eq!(WriterJoinError.to_string(), "writer thread panicked");
        assert_eq!(
            shutdown_result,
            ShutdownResult::Failed(ShutdownFailure {
                step: ShutdownStep::JoinWriter,
                cause: ShutdownFailureCause::Action(expected_error.clone()),
            })
        );
        assert_eq!(service.lifecycle.state(), LifecycleState::Failed);

        let barriers = service.shutdown_coordinator().barriers();
        assert_eq!(barriers.len(), ShutdownStep::ALL.len());
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());
        assert_eq!(barriers[6].step, ShutdownStep::JoinWriter);
        assert_eq!(
            barriers[6].outcome,
            ShutdownStepOutcome::Failed(expected_error)
        );
        // Slots 8-9 are still attempted/completed after slot 7's failure: slot 8 (`JoinLog`) is the
        // permanent 20.2 no-op (S3q), and slot 9 (`ReleaseBackend`) is the real claim-release action
        // (S3r) — both still run despite the earlier failure.
        for barrier in &barriers[7..] {
            assert_eq!(barrier.outcome, ShutdownStepOutcome::Completed);
        }
        // Slots 1-6 completed normally before the panic surfaced at slot 7.
        for barrier in &barriers[..6] {
            assert_eq!(barrier.outcome, ShutdownStepOutcome::Completed);
        }

        // A second direct `close()` returns the SAME cached `Err(WriterJoinError)` without another
        // join.
        assert_eq!(service.writer.close(), Err(WriterJoinError));
    }

    // ---- S3o: a real scheduler-thread panic becomes the slot-5 terminal action failure ------------

    /// A real scheduler worker
    /// panic during a maintenance write — injected at the narrowest existing cross-crate seam, since
    /// the storage-private `trigger_worker_panic_for_test` cannot be called from this crate — becomes
    /// the exact `ShutdownResult::Failed` slot-5 terminal failure through the PRODUCTION default
    /// coordinator (`ExecutionService::start`), not a synthetic slot-5 closure. This is the flagged
    /// novel panic-injection point (mid-commit, not top-of-worker-tick-loop like the existing
    /// `grax-storage` scheduler panic test): no grax-owned mutex is held across the commit call and
    /// the panic fires before the engine is asked to commit, so `join()` still returns cleanly with
    /// the typed error rather than deadlocking or leaving the backend uncleanable.
    #[tokio::test(flavor = "current_thread")]
    async fn stop_scheduler_reports_real_worker_panic() {
        let path = tmp_path("s3o_scheduler_panic");
        // Declared BEFORE `db`/`service` (matches this module's established convention, e.g.
        // `execution_service_constructs_full_shutdown_scaffold` above) so reverse drop order tears the
        // service/database down FIRST and only then runs checked cleanup — panic-safe even if an
        // assertion below fails (Phase 5 Slice 20.2-S3o).
        let _guard = TempPath(path.clone());

        let (notify_tx, notify_rx) = std::sync::mpsc::channel::<()>();
        let plan = grax_storage::FaultPlan::new();
        plan.configure_panic_on_commit_for_named_thread(
            "grax-index-scheduler",
            "SchedulerPanicBackend: injected real scheduler worker panic mid-commit (test)",
            notify_tx,
        );
        let storage = grax_storage::Database::create_with_fault_plan_for_test(&path, plan.clone())
            .expect("create scheduler-panic-backed storage");
        let db = Database::from_storage_for_test(storage).expect("wrap scheduler-panic database");

        // Retain a clone for scheduler observation (S3o), started through the PRODUCTION
        // default coordinator (`ExecutionService::start`, never a test-injected coordinator) so this
        // proves the real default slot-5 adapter wiring, not a synthetic action.
        let service = ExecutionService::start(db.clone(), ServerConfig::default())
            .expect("service starts over the scheduler-panic backend");

        // Step 2: an ordinary write, seeding a matching node while the fault is disarmed — an ordinary
        // writer-lane commit on the `grax-writer` thread, never the scheduler thread.
        let seed_outcome = service
            .execute_write(
                "CREATE (:S3oPerson {name: \"a\"})".to_string(),
                HashMap::new(),
            )
            .await
            .expect("seed write commits normally while disarmed");
        assert!(
            matches!(seed_outcome, StatementOutcome::Write { .. }),
            "the seed write must be a definitive commit: {seed_outcome:?}"
        );

        // Step 3: arm, then submit CREATE INDEX through the SAME registered Writer dispatch path
        // (`execute_query_resolved`) DDL/admin callers use — never directly through storage.
        plan.arm_commit_panic();
        let mut lane_out: Option<&'static str> = None;
        let resolved = service
            .execute_query_resolved(
                QueryMode::Write,
                "CREATE INDEX ON :S3oPerson(name)".to_string(),
                HashMap::new(),
                None,
                &mut lane_out,
            )
            .await
            .expect("CREATE INDEX submits and commits its registration");
        let ddl_outcome = match resolved {
            ResolvedQueryOutcome::Write(resolved) => resolved.outcome,
            ResolvedQueryOutcome::Read(_) => panic!("CREATE INDEX must not resolve to a read"),
        };
        assert!(
            matches!(ddl_outcome, StatementOutcome::Ddl { .. }),
            "CREATE INDEX's real terminal must be a committed Ddl registration: {ddl_outcome:?}"
        );

        // Step 4: the fault plan's scheduler-write notification is the deterministic ordering oracle
        // proving the real worker reached the injected maintenance write — never a sleep or a
        // `SchedulerState::Panicked` poll (`join` itself is the barrier).
        notify_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the scheduler worker must reach the injected maintenance write");

        // Step 5: real shutdown through the production coordinator. Slot 4 drains any writer tail (or
        // takes the empty fast path, since the DDL's registered dispatch already reached its
        // definitive terminal above); slot 5 then calls `begin_shutdown` and blocks in `join` until the
        // panicking worker's `ExitGuard` records `Panicked`.
        let shutdown_result = service.shutdown_coordinator().shutdown();

        // Step 6: the exact value/message.
        assert_eq!(
            shutdown_result,
            ShutdownResult::Failed(ShutdownFailure {
                step: ShutdownStep::StopScheduler,
                cause: ShutdownFailureCause::Action(ShutdownActionError::new(
                    "index scheduler worker panicked"
                )),
            })
        );
        assert_eq!(service.lifecycle.state(), LifecycleState::Failed);
        assert_eq!(db.scheduler_state(), grax::SchedulerState::Panicked);

        let barriers = service.shutdown_coordinator().barriers();
        assert_eq!(barriers.len(), ShutdownStep::ALL.len());
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());
        assert_eq!(barriers[4].step, ShutdownStep::StopScheduler);
        assert_eq!(
            barriers[4].outcome,
            ShutdownStepOutcome::Failed(ShutdownActionError::new(
                "index scheduler worker panicked"
            ))
        );
        // All later barriers are still attempted after slot 5's failure: slots 6 (`DrainReaders`, S3o6),
        // 7 (`JoinWriter`, S3p), and 9 (`ReleaseBackend`, S3r) are the real production drain/join/
        // release actions; only slot 8 (`JoinLog`, S3q) is the permanent 20.2 no-op. All still run
        // despite the earlier failure.
        for barrier in &barriers[5..] {
            assert_eq!(barrier.outcome, ShutdownStepOutcome::Completed);
        }
        // Earlier barriers (1-4) completed normally before the panic surfaced.
        for barrier in &barriers[..4] {
            assert_eq!(barrier.outcome, ShutdownStepOutcome::Completed);
        }

        // Teardown only: every assertion above has ALREADY passed by this point — the adapter's
        // `begin_shutdown`+`join` proxying, the exact `ShutdownResult::Failed` value, and the complete
        // nine-barrier trace are the test's real proof. Releasing the database after a mid-commit
        // panic is not part of that claim, so a panic while dropping is caught and discarded here
        // rather than failing an otherwise-fully-passing test.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop(service);
            drop(db);
        }));
    }

    /// A non-stream Reader's
    /// `WorkClass::Reader` lifecycle registration follows the DETACHED, uncancellable dispatch closure
    /// past a dropped caller future (phase 1), and — for the governed admin executor seam shared by
    /// `index_job`/`list_indexes`/`schema` — survives task completion via a travelling clone inside a
    /// successful `AdminRead`, while an abandoned caller's undeliverable result releases its share
    /// promptly (phase 2). This is the regression boundary at which S3c's service-local post-await
    /// `drop(registration)` would have removed the entry as soon as the caller stopped awaiting it,
    /// rather than when the actual owner (the detached task, or the delivered `AdminRead`) let go.
    #[allow(clippy::field_reassign_with_default)]
    #[tokio::test(flavor = "current_thread")]
    async fn nonstream_reader_registration_outlives_task_and_admin_result() {
        let path = tmp_path("nonstream_reader_registration_lifetime");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        // Phase 1 (dispatch): a CLOSED latch parks the blocking dispatch closure AFTER it binds its
        // whole admission bundle (including the registration) but BEFORE the dispatch drive runs; its
        // arrival channel proves the closure actually started running, not merely that the future was
        // spawned. The narrow dispatch-completion signal (S3f2) fires only after the closure's terminal
        // publish AND its registration drop, so receiving it is the deterministic "registration removed"
        // boundary — never a sleep or the terminal-receiver wakeup alone.
        let (dispatch_arrived_tx, dispatch_arrived_rx) = std::sync::mpsc::channel::<()>();
        let dispatch_hold = Arc::new(CapLatch::new(dispatch_arrived_tx));
        let (dispatch_done_tx, dispatch_done_rx) = std::sync::mpsc::channel::<()>();

        // Phase 2 (admin): the same shape, for the registered admin executor seam. Static review
        // confirms `index_job`/`list_indexes`/`schema` all call `execute_admin_read_registered`, so
        // exercising `schema` twice is sufficient — no need to duplicate this proof per projection.
        let (admin_arrived_tx, admin_arrived_rx) = std::sync::mpsc::channel::<()>();
        let admin_hold = Arc::new(CapLatch::new(admin_arrived_tx));
        let (admin_done_tx, admin_done_rx) = std::sync::mpsc::channel::<()>();

        let mut read_hook = TestHook::default();
        read_hook.dispatch_drive_hold = Some(Arc::clone(&dispatch_hold));
        read_hook.dispatch_completed = Some(dispatch_done_tx);
        read_hook.admin_drive_hold = Some(Arc::clone(&admin_hold));
        read_hook.admin_completed = Some(admin_done_tx);

        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
        )
        .expect("service starts");

        // ---- Phase 1: read-class EXPLAIN/PROFILE dispatch -------------------------------

        // Pin the controlled unified entry and manually poll it ONCE with a no-op waker, so it parses,
        // registers, admits, and spawns the detached dispatch closure without depending on the
        // current-thread runtime's own task scheduling to reach that point.
        let mut lane_out: Option<&'static str> = None;
        let mut dispatch_fut = Box::pin(service.execute_query_controlled(
            QueryMode::Read,
            "EXPLAIN MATCH (p:Person) RETURN p.age".to_string(),
            HashMap::new(),
            None,
            &mut lane_out,
            ExecutionControl::uncontrolled(),
        ));
        assert!(
            poll_once(&mut dispatch_fut).is_pending(),
            "one poll must register, admit, and spawn the dispatch closure, leaving it awaiting its \
             terminal, not resolved"
        );
        dispatch_arrived_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the dispatch closure parks at the hold after binding its admission bundle");

        // The accepted dispatch is the sole live registration: Reader count one, Writer count zero.
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            1
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );

        // Drop the manually-polled caller future WHILE the closure remains parked at the hold. The
        // detached, uncancellable closure — not this future — owns the registration, so it must survive
        // the drop.
        drop(dispatch_fut);
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            1,
            "the parked dispatch closure's registration must survive the dropped caller future"
        );

        // Release the parked closure. It runs the dispatch, publishes its terminal to the now-dropped
        // receiver (ignored — the outcome is definitive regardless), and (by design) drops its
        // registration — all BEFORE signaling the completion channel awaited here.
        dispatch_hold.open();
        dispatch_done_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("dispatch completion signal after the definitive terminal + registration drop");
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0
        );

        // ---- Phase 2: admin projections --------------------------------------------------

        // Pin and manually poll TWO representative `schema()` calls once each against the SAME closed
        // admin latch, and wait for both hook arrivals — each call mints its own `WorkId`, so this
        // proves the registration is per-work, not a single shared slot.
        let mut first_admin_fut = Box::pin(service.schema());
        assert!(
            poll_once(&mut first_admin_fut).is_pending(),
            "one poll must register, admit, and spawn the first admin closure"
        );
        admin_arrived_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the first admin closure parks at the hold");

        let mut second_admin_fut = Box::pin(service.schema());
        assert!(
            poll_once(&mut second_admin_fut).is_pending(),
            "one poll must register, admit, and spawn the second admin closure"
        );
        admin_arrived_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the second admin closure parks at the hold");

        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            2,
            "both parked admin tasks own a live registration"
        );

        // Drop the FIRST caller future while BOTH closures remain parked: its detached task still owns
        // a registration, so the count must not drop.
        drop(first_admin_fut);
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            2,
            "the abandoned task's registration survives its dropped caller future"
        );

        // Release both parked closures. The first (abandoned) task's successful result is undeliverable
        // — sending to the dropped receiver drops the returned `AdminRead` (and the registration clone
        // it carries) immediately, and the task's OWN share drops right after, releasing that `WorkId`
        // entirely. The second task's result — and the registration clone travelling inside it — reach
        // this still-live caller.
        admin_hold.open();
        let second_admin_read = second_admin_fut
            .await
            .expect("the second admin read completes");
        admin_done_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the first admin task's completion signal");
        admin_done_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the second admin task's completion signal");

        // The abandoned task's `WorkId` fully released (result clone dropped on the failed send, task
        // share dropped right after); the live result's registration clone keeps its own `WorkId` alive.
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            1,
            "the abandoned task's undeliverable result released; the delivered result's registration \
             remains"
        );

        // Dropping the final `AdminRead` releases the last registration synchronously.
        drop(second_admin_read);
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0,
            "dropping the delivered AdminRead releases its registration clone (the last share) \
             synchronously"
        );
    }

    /// A streaming Reader's
    /// `WorkClass::Reader` registration follows the producer task/sink/batch/handle
    /// fan-out — it survives producer completion while EITHER a retained completed
    /// [`ServerReadHandle`] OR a retained buffered `ServerReadBatch` remains, and is removed
    /// synchronously only when the LAST such owner drops. This is the regression boundary at which
    /// S3c's service-local post-await `drop(registration)` would have removed the entry as soon as the
    /// producer finished, even with a handle/batch still retained by the caller.
    #[allow(clippy::field_reassign_with_default)]
    #[tokio::test(flavor = "current_thread")]
    async fn registration_outlives_work_until_completion() {
        let path = tmp_path("streaming_reader_registration_lifetime");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        // The existing post-columns latch parks the producer AFTER it publishes columns (permit/
        // snapshot/sink still held); its arrival channel proves the producer actually reached that
        // point. The existing per-task completion signal (made `pub(crate)` for this test, S3f3) fires
        // at the very end of `run_server_read` — AFTER the terminal is published, the serving-claim
        // share released, AND (by design) the task's OWN registration share dropped — so receiving
        // it is the deterministic "task share removed" boundary, never a sleep or the terminal-receiver
        // wakeup alone.
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(arrived_tx));
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();

        let mut read_hook = TestHook::default();
        read_hook.latch = Some(Arc::clone(&latch));
        read_hook.completed = Some(completed_tx);

        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
        )
        .expect("service starts");
        assert_eq!(service.query_registry.counts(), (0, 0));

        // 1. Start one direct streaming read that deterministically yields exactly one row/one batch.
        //    Columns are delivered (the first-event handshake completes and the handle is returned)
        //    BEFORE the producer parks at the post-columns latch, so this await resolves without a
        //    manual poll.
        let mut handle = service
            .execute_read("RETURN 1 AS S3f3StreamLifetime".to_string(), HashMap::new())
            .await
            .expect("columns arrive before the post-columns latch parks the producer");
        arrived_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("producer arrival at the post-columns latch");

        // 2. The producer is parked holding its permit/snapshot/sink share, and the handle already holds
        //    its own original share: Reader count one (one WorkId, not one share), Writer count zero.
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            1
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );
        assert_eq!(
            service.query_registry.counts(),
            (1, 0),
            "the direct read's generated query registration is active through producer ownership"
        );

        // 3. Release the producer; retain the exact `ServerReadBatch` (via `next_resolved_batch`, NOT
        //    the public `next_batch`/`RowBatch`) so its own registration clone stays under proof, then
        //    drain the stream terminal and receive the completion signal while BOTH the completed
        //    handle and the retained batch stay alive.
        latch.open();
        let batch = handle
            .next_resolved_batch()
            .await
            .expect("the single row batch")
            .expect("one batch before the terminal");
        let terminal = handle
            .next_resolved_batch()
            .await
            .expect("the stream terminal (Done)");
        assert!(
            terminal.is_none(),
            "a one-row fixture yields exactly one batch before Done"
        );
        completed_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect(
                "producer completion signal after terminal publication + task registration drop",
            );

        // 4. The task's own share is gone, but the retained handle AND batch still hold lifecycle
        //    resource ownership. Query control is already terminal and retained independently.
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            1,
            "the retained handle/batch keep the Reader class registered after producer completion"
        );
        assert_eq!(
            service.query_registry.counts(),
            (0, 1),
            "terminal publication retires query control despite retained resource owners"
        );
        let terminal_handle = service
            .query_registry
            .retained_handles()
            .into_iter()
            .next()
            .expect("the terminal query handle is retained");
        assert_eq!(
            service
                .query_registry
                .cancel(&terminal_handle, QueryOwner::LOOPBACK_ANONYMOUS),
            Err(crate::query_registry::QueryRegistryError::NotControllable)
        );

        // 5. Drop the completed handle; the retained batch is now the sole owner, so the count must not
        //    drop to zero yet.
        drop(handle);
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            1,
            "the retained batch remains the final owner after the completed handle drops"
        );
        assert_eq!(
            service.query_registry.counts(),
            (0, 1),
            "dropping resource owners cannot reactivate terminal query control"
        );

        // 6. Drop the retained batch: the last lifecycle resource owner is gone, while query control
        //    remains terminal/retained.
        drop(batch);
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0,
            "dropping the last retained batch releases the registration synchronously"
        );
        assert_eq!(
            service.query_registry.counts(),
            (0, 1),
            "resource-owner teardown leaves terminal query control retained"
        );
        for handle in service.query_registry.retained_handles() {
            assert!(service.query_registry.expire_retained(&handle));
            assert_eq!(
                service.query_registry.state(&handle),
                crate::query_registry::QueryEntryState::Absent
            );
        }
    }

    // ---- 20.2-S3o6: DrainReaders adapter -----------------------------------------------------------

    /// A real `WorkClass::Reader`
    /// registration gates production slot 6 (`DrainReaders`) and the subsequent `Stopping`
    /// publication, exactly mirroring `finish_commits_waits_for_past_commit_writer_terminal`'s slot-4
    /// proof but for a real streaming read instead of a real gated write.
    ///
    /// One standalone, hook-wired `Lifecycle` (`Lifecycle::new_with_test_event_sender`) is cloned into
    /// an instrumented slot-6 closure that calls the exact production
    /// `wait_for_class_drained(WorkClass::Reader)`; the original is moved into a real
    /// `ShutdownCoordinator` whose other eight actions stay local no-ops, isolating slot 6 the same
    /// way the S3n4 proof isolates slot 4. That coordinator is injected through
    /// `start_with_test_hooks_and_shutdown_coordinator`, which derives the service's own `lifecycle`
    /// field from this exact coordinator (never a second, independently constructed `Lifecycle`).
    ///
    /// The streaming read matches no rows (`MATCH (n) RETURN n` on a fresh, node-free database) so no
    /// queued `ServerReadBatch` can become an extra final registration owner in this handle-focused
    /// proof, while its columns handshake still completes before the real blocking producer parks at
    /// the post-columns `CapLatch` (the same seam `registration_outlives_work_until_completion` uses).
    ///
    /// The race-free gating checkpoint is receiving `TestEvent::ClassWaitParked(WorkClass::Reader)` —
    /// emitted under the lifecycle state lock immediately before EVERY `Condvar::wait` call inside the
    /// real predicate loop — never merely observing that the slot-6 closure was entered (this exact
    /// tautology was a real bug caught in S3n4's code review).
    #[tokio::test]
    async fn drain_readers_waits_for_stream_registration_before_stopping() {
        let path = tmp_path("s3o6_drain_readers_stream");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        // The post-columns latch parks the real blocking producer AFTER it publishes columns (permit/
        // snapshot/sink/Reader-registration shares still held); its arrival channel proves the
        // producer actually reached that point. The per-task completion signal fires at the very end
        // of `run_server_read` — AFTER the terminal is published, the serving-claim share released,
        // and the task's OWN registration share dropped — so receiving it is the deterministic "task
        // share removed" boundary, never a sleep or the terminal-receiver wakeup alone.
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(arrived_tx));
        let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();

        // Panic-safe cleanup (mirrors S3n4's `GateRelease` discipline): `CapLatch::open` is idempotent,
        // so a redundant/early open on the unwind path is harmless. Constructed as the first statement
        // after `latch` exists — before any panic-risking blocking receive or assertion — so a failed
        // assertion can never strand the parked producer thread.
        struct LatchRelease(Arc<CapLatch>);
        impl Drop for LatchRelease {
            fn drop(&mut self) {
                self.0.open();
            }
        }
        let _release_guard = LatchRelease(Arc::clone(&latch));

        let mut read_hook = TestHook::default();
        read_hook.latch = Some(Arc::clone(&latch));
        read_hook.completed = Some(completed_tx);

        // One standalone lifecycle (mirrors S3n4): cloned into the instrumented
        // `DrainReaders` action below and moved into the coordinator, so the streaming read's
        // registration and the slot-6 wait share one registry once `finish_start` derives the service
        // lifecycle from this exact coordinator. Hook-wired via `Lifecycle::new_with_test_event_sender`
        // so the production `wait_for_class_drained` emits `TestEvent::ClassWaitParked(WorkClass::
        // Reader)` under the same state lock, immediately before it ever calls `Condvar::wait`.
        let (lifecycle_events_tx, lifecycle_events_rx) = std::sync::mpsc::channel::<TestEvent>();
        let lifecycle = Lifecycle::new_with_test_event_sender(lifecycle_events_tx);
        let drain_readers_lifecycle = lifecycle.clone();
        let shutdown_actions = ShutdownActions::new(
            Box::new(|| Ok(())), // StopListeners
            Box::new(|| Ok(())), // CloseAdmission
            Box::new(|| Ok(())), // CancelWork
            Box::new(|| Ok(())), // FinishCommits
            Box::new(|| Ok(())), // StopScheduler
            Box::new(move || {
                drain_readers_lifecycle.wait_for_class_drained(WorkClass::Reader);
                Ok(())
            }), // DrainReaders
            Box::new(|| Ok(())), // JoinWriter
            Box::new(|| Ok(())), // JoinLog
            Box::new(|| Ok(())), // ReleaseBackend
        );
        let coordinator = ShutdownCoordinator::new(lifecycle, shutdown_actions);

        let service = ExecutionService::start_with_test_hooks_and_shutdown_coordinator(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
            coordinator,
        )
        .expect("service starts");

        // 1. Start one direct streaming read that matches no rows. Columns are delivered (the
        //    first-event handshake completes and the handle is returned) BEFORE the producer parks at
        //    the post-columns latch, so this await resolves without a manual poll.
        let handle = service
            .execute_read("MATCH (n) RETURN n".to_string(), HashMap::new())
            .await
            .expect("columns arrive before the post-columns latch parks the producer");
        arrived_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("producer arrival at the post-columns latch");

        // 2. The producer is parked holding its permit/snapshot/sink share, and the handle already
        //    holds its own original share: Reader count one (one WorkId, not one share), Writer count
        //    zero.
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            1
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );

        let shutdown_result = std::thread::scope(|scope| {
            // A second guard, mirroring S3n4 review Finding 2: constructed as the very first statement
            // inside this closure so a panicking assertion here still opens the latch before
            // `thread::scope` joins the spawned shutdown thread, which is blocked on
            // `wait_for_class_drained` until the latch opens and every Reader owner drops.
            let _inner_release_guard = LatchRelease(Arc::clone(&latch));

            let shutdown_service = Arc::clone(&service);
            let shutdown = scope.spawn(move || shutdown_service.shutdown());

            // The actual gating checkpoint: block until the event channel yields
            // `TestEvent::ClassWaitParked(WorkClass::Reader)`, which `wait_for_class_drained` emits
            // under its state lock immediately before EVERY `Condvar::wait` call. This can only fire
            // from inside the real wait loop, so receiving it is the proof the wait itself genuinely
            // parked, not merely that the `DrainReaders` action was entered. Other event kinds (e.g.
            // `RegistrationLockAttempted` from the read's own registration, or `StatePublished`/
            // `BarrierRecorded` from the coordinator's own slots 1-5) share this same hook-wired
            // lifecycle's event stream and are deliberately skipped rather than treated as unexpected.
            loop {
                match lifecycle_events_rx.recv_timeout(S3H_FAILSAFE) {
                    Ok(TestEvent::ClassWaitParked(WorkClass::Reader)) => break,
                    Ok(_other) => continue,
                    Err(_) => panic!(
                        "timed out waiting for TestEvent::ClassWaitParked(Reader): the production \
                         wait_for_class_drained call must genuinely park, not merely be entered"
                    ),
                }
            }

            // 3. At this deterministic point: the producer remains gated, so the Reader registration
            //    is still exactly one, shutdown has not returned, and the barrier trace is exactly the
            //    completed prefix through slot 5 — no `DrainReaders` barrier yet (a barrier is recorded
            //    only after its action returns). That prefix also proves the slot-3 cancellation
            //    fan-out completed before the wait; no `Stopping` publication may exist yet.
            assert_eq!(service.lifecycle.state(), LifecycleState::Draining);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                1
            );
            let barriers = service.shutdown_coordinator().barriers();
            let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
            assert_eq!(
                steps,
                vec![
                    ShutdownStep::StopListeners,
                    ShutdownStep::CloseAdmission,
                    ShutdownStep::CancelWork,
                    ShutdownStep::FinishCommits,
                    ShutdownStep::StopScheduler,
                ],
                "only slots 1-5 may be recorded while DrainReaders is still blocked"
            );
            assert!(barriers
                .iter()
                .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));

            // 4. Open the producer latch and receive its completion signal. The cancelled producer has
            //    now released its task/sink shares, but the retained handle must still keep Reader
            //    count one, state `Draining`, and slot 6 blocked — this distinguishes a true S3f
            //    lifetime drain from merely waiting for task exit.
            latch.open();
            completed_rx.recv_timeout(S3H_FAILSAFE).expect(
                "producer completion signal after terminal publication + task registration drop",
            );

            assert_eq!(service.lifecycle.state(), LifecycleState::Draining);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                1,
                "the retained handle keeps the Reader class registered after producer completion"
            );
            assert_eq!(
                service.shutdown_coordinator().barriers().len(),
                5,
                "DrainReaders must still be blocked while the handle is retained"
            );

            // 5. Drop the handle, synchronously reaching Reader count zero.
            drop(handle);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                0,
                "dropping the retained handle releases the registration synchronously"
            );

            // 6. Require the event stream to publish `Stopping` and then record
            //    `DrainReaders`/`Completed`, in that order, before joining shutdown.
            let mut saw_stopping = false;
            loop {
                match lifecycle_events_rx.recv_timeout(S3H_FAILSAFE) {
                    Ok(TestEvent::StatePublished(LifecycleState::Stopping)) => {
                        saw_stopping = true;
                    }
                    Ok(TestEvent::BarrierRecorded(barrier))
                        if barrier.step == ShutdownStep::DrainReaders =>
                    {
                        assert!(
                            saw_stopping,
                            "Stopping must publish before the DrainReaders barrier is recorded"
                        );
                        assert_eq!(barrier.outcome, ShutdownStepOutcome::Completed);
                        break;
                    }
                    Ok(_other) => continue,
                    Err(_) => panic!(
                        "timed out waiting for Stopping publication and the DrainReaders/Completed \
                         barrier after the final handle drop"
                    ),
                }
            }

            shutdown.join().expect("the shutdown thread must not panic")
        });

        assert_eq!(shutdown_result, ShutdownResult::Stopped);
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0
        );
        let barriers = service.shutdown_coordinator().barriers();
        assert_eq!(barriers.len(), ShutdownStep::ALL.len());
        assert_eq!(barriers[5].step, ShutdownStep::DrainReaders);
        assert_eq!(barriers[5].outcome, ShutdownStepOutcome::Completed);
        assert!(barriers
            .iter()
            .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));
    }

    // ---- 20.3-Q13: ReadDispatch shutdown drain and terminal truth ---------------------------------

    /// A registered ReadDispatch parked
    /// at the real post-spawn
    /// `dispatch_drive_hold` remains fully charged after real shutdown slot 3 cancels its registered
    /// token; the real default D7 slot 6 (`DrainReaders`) genuinely parks on
    /// `wait_for_class_drained(WorkClass::Reader)`; and releasing the task lets it complete naturally,
    /// release its Q12 `DispatchReadUnwindOwner` in the locked field order (registration physically
    /// last), wake slot 6 through `WorkLease::drop`'s real condvar notification, publish `Stopping`,
    /// record `DrainReaders/Completed`, and let the same shutdown finish `Stopped` with the complete
    /// nine-barrier trace — never a false `Cancelled` terminal. `start_with_test_hooks_and_lifecycle`
    /// still selects the real, unmodified `default_shutdown_coordinator`, never a substitute table.
    #[tokio::test(flavor = "current_thread")]
    async fn shutdown_drains_held_dispatch_read_without_false_cancellation() {
        const INFLIGHT: usize = 4;
        const CHAN: usize = 8;
        const BUDGET: usize = 4096;

        let path = tmp_path("q13_dispatch_drain");
        let _path_guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let governor = db.governor().clone();

        let config = ServerConfig {
            max_read_concurrency: 1,
            max_inflight_reads: INFLIGHT,
            batch_channel_capacity: CHAN,
            min_per_query_budget: BUDGET,
            ..ServerConfig::default()
        };

        let (dispatch_arrived_tx, dispatch_arrived_rx) = std::sync::mpsc::channel::<()>();
        let dispatch_hold = Arc::new(CapLatch::new(dispatch_arrived_tx));
        let (dispatch_done_tx, dispatch_done_rx) = std::sync::mpsc::channel::<()>();
        let mut read_hook = TestHook::default();
        read_hook.dispatch_drive_hold = Some(Arc::clone(&dispatch_hold));
        read_hook.dispatch_completed = Some(dispatch_done_tx);

        // The hook-wired lifecycle observes the REAL default coordinator's own events:
        // `start_with_test_hooks_and_lifecycle` still selects `default_shutdown_coordinator`.
        let (lifecycle_events_tx, lifecycle_events_rx) = std::sync::mpsc::channel::<TestEvent>();
        let lifecycle = Lifecycle::new_with_test_event_sender(lifecycle_events_tx);

        let service = ExecutionService::start_with_test_hooks_and_lifecycle(
            db.clone(),
            config,
            read_hook,
            WriterHook::default(),
            lifecycle,
        )
        .expect("service starts");

        // Panic-safe cleanup, declared AFTER `service` and BEFORE any panic-risking blocking
        // receive/assertion (S3s discipline): a failed assertion anywhere below must release the
        // parked blocking task rather than strand it.
        struct LatchRelease(Arc<CapLatch>);
        impl Drop for LatchRelease {
            fn drop(&mut self) {
                self.0.open();
            }
        }
        let _release_guard = LatchRelease(Arc::clone(&dispatch_hold));

        let query_baseline = governor.in_use_by(MemoryOwner::Query);
        let output_baseline = governor.in_use_by(MemoryOwner::OutputChannel);
        let active_baseline = service.active_reads();
        let queue_baseline = service.read_queue_depth();
        // A poll or a metrics sample holds a share of its own, so none may run while shares are
        // counted.
        service.poller.join();
        service.sampler.join();
        let guard_strong_baseline = service.read_executor.guard_cell().strong_count();
        assert_eq!(active_baseline, 0);
        assert_eq!(queue_baseline, 0);
        assert!(guard_strong_baseline.is_some());
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );

        let token = CancellationToken::new();
        let mut lane_out: Option<&'static str> = None;
        let mut dispatch_fut = Box::pin(service.execute_query_controlled(
            QueryMode::Read,
            "EXPLAIN RETURN 1 AS n".to_string(),
            HashMap::new(),
            None,
            &mut lane_out,
            ExecutionControl::new(token.clone(), None),
        ));
        assert!(
            poll_once(&mut dispatch_fut).is_pending(),
            "one poll must register, admit, and spawn the dispatch closure"
        );
        dispatch_arrived_rx
            .recv_timeout(S3H_FAILSAFE)
            .expect("the dispatch closure parks at the hold after binding its whole owner");

        // The real spawned task is charged; queued/active reflect a running task, not a queued one.
        assert_eq!(
            governor.in_use_by(MemoryOwner::Query),
            query_baseline + BUDGET
        );
        let held_output = governor.in_use_by(MemoryOwner::OutputChannel);
        assert!(
            held_output > output_baseline,
            "the whole non-stream admission bundle reserves a positive channel-slot charge"
        );
        assert_eq!(service.active_reads(), active_baseline + 1);
        assert_eq!(service.read_queue_depth(), queue_baseline);
        assert_eq!(
            service.read_executor.guard_cell().strong_count(),
            guard_strong_baseline.map(|n| n + 1)
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            1
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );
        assert!(!token.is_cancelled());

        let shutdown_result = std::thread::scope(|scope| {
            let _inner_release_guard = LatchRelease(Arc::clone(&dispatch_hold));

            let shutdown_service = Arc::clone(&service);
            let shutdown = scope.spawn(move || shutdown_service.shutdown());

            // Checkpoint: the real default D7 slot 6 (`DrainReaders`) genuinely parks in
            // `wait_for_class_drained(WorkClass::Reader)` — never merely entered.
            loop {
                match lifecycle_events_rx.recv_timeout(S3H_FAILSAFE) {
                    Ok(TestEvent::ClassWaitParked(WorkClass::Reader)) => break,
                    Ok(_other) => continue,
                    Err(_) => panic!(
                        "timed out waiting for TestEvent::ClassWaitParked(Reader): the production \
                         wait_for_class_drained call must genuinely park"
                    ),
                }
            }

            // The real slot-3 fan-out reached this exact registration's token, but the task remains
            // fully owned/charged: ReadDispatch is uncancellable after spawn (Q08/Q12).
            assert!(token.is_cancelled());
            assert!(
                poll_once(&mut dispatch_fut).is_pending(),
                "post-spawn cancellation does not resolve the caller future"
            );
            assert_eq!(service.lifecycle.state(), LifecycleState::Draining);
            assert_eq!(service.state(), ServiceState::Draining);
            assert!(
                dispatch_done_rx.try_recv().is_err(),
                "the parked task must not have completed before the hold is released"
            );
            assert_eq!(
                governor.in_use_by(MemoryOwner::Query),
                query_baseline + BUDGET
            );
            assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), held_output);
            assert_eq!(service.active_reads(), active_baseline + 1);
            assert_eq!(service.read_queue_depth(), queue_baseline);
            assert_eq!(
                service.read_executor.guard_cell().strong_count(),
                guard_strong_baseline.map(|n| n + 1)
            );
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                1
            );
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                0
            );
            {
                let barriers = service.shutdown_coordinator().barriers();
                let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
                assert_eq!(
                    steps,
                    ShutdownStep::ALL[..5].to_vec(),
                    "only slots 1-5 may be recorded while DrainReaders is still blocked"
                );
                assert!(barriers
                    .iter()
                    .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));
            }

            // Release ONLY the task: it runs the dispatch to a natural typed result, releases its Q12
            // owner in the locked field order (registration physically last), and only THEN wakes
            // slot 6 through `WorkLease::drop`'s real condvar notification.
            dispatch_hold.open();

            // Checkpoint: establish the DrainReaders wake/order directly from the lifecycle event
            // stream FIRST — a single-producer channel, strictly ordered by the shutdown thread's own
            // sequential `run_shutdown` loop — rather than from `dispatch_completed` below.
            // `wait_for_class_drained`'s predicate check is synchronized under the SAME lifecycle
            // mutex `WorkLease::drop` uses, so the recorded `DrainReaders`/`Completed` barrier is
            // itself proof the Reader registration was already gone at that moment; this does not
            // depend on any cross-channel race with the separate `dispatch_completed` signal.
            let mut saw_stopping = false;
            loop {
                match lifecycle_events_rx.recv_timeout(S3H_FAILSAFE) {
                    Ok(TestEvent::StatePublished(LifecycleState::Stopping)) => {
                        saw_stopping = true;
                    }
                    Ok(TestEvent::BarrierRecorded(barrier))
                        if barrier.step == ShutdownStep::DrainReaders =>
                    {
                        assert!(
                            saw_stopping,
                            "Stopping must publish before the DrainReaders barrier is recorded"
                        );
                        assert_eq!(barrier.outcome, ShutdownStepOutcome::Completed);
                        break;
                    }
                    Ok(TestEvent::BarrierRecorded(barrier)) => {
                        panic!("unexpected barrier {barrier:?} before DrainReaders is recorded")
                    }
                    Ok(_other) => continue,
                    Err(_) => panic!(
                        "timed out waiting for Stopping publication then the DrainReaders/Completed \
                         barrier"
                    ),
                }
            }

            // Only AFTER that independent, lock-synchronized proof, confirm the task's own view: the
            // definitive terminal + Q12 registration-last release already happened (that is what let
            // slot 6's wait return above), so this receive is a bounded confirmation, never the
            // drain's own gate.
            dispatch_done_rx.recv_timeout(S3H_FAILSAFE).expect(
                "dispatch completion signal after the definitive terminal + registration drop",
            );

            assert_eq!(governor.in_use_by(MemoryOwner::Query), query_baseline);
            assert_eq!(
                governor.in_use_by(MemoryOwner::OutputChannel),
                output_baseline
            );
            assert_eq!(service.active_reads(), active_baseline);
            assert_eq!(service.read_queue_depth(), queue_baseline);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                0
            );
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                0
            );

            shutdown.join().expect("the shutdown thread must not panic")
        });

        // The natural, non-cancelled terminal: a false-cancellation regression is diagnosed directly
        // rather than hidden behind a generic `.expect` panic.
        match dispatch_fut.await {
            Ok(outcome) => {
                assert_eq!(lane_out, Some("read"));
                let resolved = match outcome {
                    ResolvedQueryOutcome::Write(resolved) => resolved,
                    ResolvedQueryOutcome::Read(_) => {
                        panic!("a modifier query must resolve to ResolvedQueryOutcome::Write")
                    }
                };
                assert!(
                    matches!(resolved.outcome, StatementOutcome::Plan { .. }),
                    "the natural drain terminal must be the ordinary EXPLAIN plan, not a fabricated \
                     result"
                );
            }
            Err(error) => {
                assert_ne!(
                    error.code(),
                    ErrorCode::Cancelled,
                    "shutdown must never report an uncancellable, naturally-completed ReadDispatch \
                     as cancelled: {error:?}"
                );
                panic!("unexpected ReadDispatch outcome after shutdown drain: {error:?}");
            }
        }

        assert_eq!(shutdown_result, ShutdownResult::Stopped);
        assert_eq!(service.state(), ServiceState::Stopped);
        assert_eq!(service.lifecycle.state(), LifecycleState::Stopped);
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );
        let barriers = service.shutdown_coordinator().barriers();
        assert_eq!(barriers.len(), ShutdownStep::ALL.len());
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());
        assert_eq!(steps[5], ShutdownStep::DrainReaders);
        assert!(barriers
            .iter()
            .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));
    }

    // ---- 20.3-Q15: AdminProjection shutdown drain and terminal truth ------------------------------

    /// A registered AdminProjection
    /// (the production
    /// `schema()` route) parked at the real post-spawn `admin_drive_hold` remains fully charged after
    /// real shutdown slot 3 cancels its token; the real default D7 slot 6 (`DrainReaders`) genuinely
    /// parks on `wait_for_class_drained(WorkClass::Reader)`; releasing the task lets it complete
    /// naturally to a successful `AdminRead<SchemaView>` (never `ServerAdminError::Admission`); the Q14
    /// travelling registration clone still gates slot 6 while the result is retained; and only its drop
    /// lets `Stopping` publish, the `DrainReaders/Completed` barrier record, and the same shutdown
    /// finish `Stopped` with the complete nine-barrier trace.
    #[tokio::test(flavor = "current_thread")]
    async fn shutdown_drains_held_admin_projection_without_false_cancellation() {
        const INFLIGHT: usize = 4;
        const CHAN: usize = 8;
        const BUDGET: usize = 4096;

        let path = tmp_path("q15_admin_drain");
        let _path_guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let governor = db.governor().clone();

        let config = ServerConfig {
            max_read_concurrency: 1,
            max_inflight_reads: INFLIGHT,
            batch_channel_capacity: CHAN,
            min_per_query_budget: BUDGET,
            ..ServerConfig::default()
        };

        let (admin_arrived_tx, admin_arrived_rx) = std::sync::mpsc::channel::<()>();
        let admin_hold = Arc::new(CapLatch::new(admin_arrived_tx));
        let (admin_done_tx, admin_done_rx) = std::sync::mpsc::channel::<()>();
        let mut read_hook = TestHook::default();
        read_hook.admin_drive_hold = Some(Arc::clone(&admin_hold));
        read_hook.admin_completed = Some(admin_done_tx);

        // The hook-wired lifecycle observes the REAL default coordinator's own events:
        // `start_with_test_hooks_and_lifecycle` still selects `default_shutdown_coordinator`.
        let (lifecycle_events_tx, lifecycle_events_rx) = std::sync::mpsc::channel::<TestEvent>();
        let lifecycle = Lifecycle::new_with_test_event_sender(lifecycle_events_tx);

        let service = ExecutionService::start_with_test_hooks_and_lifecycle(
            db.clone(),
            config,
            read_hook,
            WriterHook::default(),
            lifecycle,
        )
        .expect("service starts");

        // Panic-safe cleanup, declared AFTER `service` and BEFORE any panic-risking blocking
        // receive/assertion (S3s discipline): a failed assertion anywhere below must release the
        // parked blocking task rather than strand it.
        struct LatchRelease(Arc<CapLatch>);
        impl Drop for LatchRelease {
            fn drop(&mut self) {
                self.0.open();
            }
        }
        let _release_guard = LatchRelease(Arc::clone(&admin_hold));

        let query_baseline = governor.in_use_by(MemoryOwner::Query);
        let output_baseline = governor.in_use_by(MemoryOwner::OutputChannel);
        let active_baseline = service.active_reads();
        let queue_baseline = service.read_queue_depth();
        // A poll or a metrics sample holds a share of its own, so none may run while shares are
        // counted.
        service.poller.join();
        service.sampler.join();
        let guard_strong_baseline = service.read_executor.guard_cell().strong_count();
        assert_eq!(active_baseline, 0);
        assert_eq!(queue_baseline, 0);
        assert!(guard_strong_baseline.is_some());
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );

        // Pin the ONE production `schema()` future; retain it (moved into the scope below) so it can be
        // manually polled to its natural terminal after real shutdown drains the task.
        let mut schema_future = Box::pin(service.schema());
        assert!(
            poll_once(&mut schema_future).is_pending(),
            "one poll must register, admit, and spawn the admin projection"
        );
        admin_arrived_rx
            .recv_timeout(S3H_FAILSAFE)
            .expect("the admin closure parks at the hold after binding its whole owner");

        // The real spawned task is charged; queued/active reflect a running task, not a queued one.
        assert_eq!(
            governor.in_use_by(MemoryOwner::Query),
            query_baseline + BUDGET
        );
        let held_output = governor.in_use_by(MemoryOwner::OutputChannel);
        assert!(
            held_output > output_baseline,
            "the whole admission bundle reserves a positive channel-slot charge before conversion"
        );
        assert_eq!(service.active_reads(), active_baseline + 1);
        assert_eq!(service.read_queue_depth(), queue_baseline);
        assert_eq!(
            service.read_executor.guard_cell().strong_count(),
            guard_strong_baseline.map(|n| n + 1)
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            1
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );

        // Move the pinned future INTO the scope (drop before join): if any assertion
        // below panics, the moved future — and any ready `AdminRead` trapped in its oneshot receiver —
        // must drop while this closure unwinds, BEFORE `thread::scope` attempts to join the still-
        // parked shutdown thread. Leaving it outside would deadlock panic cleanup: slot 6 would wait on
        // a result registration whose receiver cannot drop until after `thread::scope` already tried to
        // join shutdown.
        let shutdown_result = std::thread::scope(|scope| {
            let mut schema_future = schema_future;
            let _inner_release_guard = LatchRelease(Arc::clone(&admin_hold));

            let shutdown_service = Arc::clone(&service);
            let shutdown = scope.spawn(move || shutdown_service.shutdown());

            // Checkpoint: the real default D7 slot 6 (`DrainReaders`) genuinely parks in
            // `wait_for_class_drained(WorkClass::Reader)` — never merely entered.
            loop {
                match lifecycle_events_rx.recv_timeout(S3H_FAILSAFE) {
                    Ok(TestEvent::ClassWaitParked(WorkClass::Reader)) => break,
                    Ok(_other) => continue,
                    Err(_) => panic!(
                        "timed out waiting for TestEvent::ClassWaitParked(Reader): the production \
                         wait_for_class_drained call must genuinely park"
                    ),
                }
            }

            // The real slot-3 fan-out completed without completing/releasing the still-parked task:
            // AdminProjection is uncancellable after spawn (Q08/Q14).
            assert_eq!(service.lifecycle.state(), LifecycleState::Draining);
            assert_eq!(service.state(), ServiceState::Draining);
            assert!(
                poll_once(&mut schema_future).is_pending(),
                "post-spawn cancellation does not resolve the caller future"
            );
            assert!(
                admin_done_rx.try_recv().is_err(),
                "the parked task must not have completed before the hold is released"
            );
            assert_eq!(
                governor.in_use_by(MemoryOwner::Query),
                query_baseline + BUDGET
            );
            assert_eq!(governor.in_use_by(MemoryOwner::OutputChannel), held_output);
            assert_eq!(service.active_reads(), active_baseline + 1);
            assert_eq!(service.read_queue_depth(), queue_baseline);
            assert_eq!(
                service.read_executor.guard_cell().strong_count(),
                guard_strong_baseline.map(|n| n + 1)
            );
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                1
            );
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                0
            );
            {
                let barriers = service.shutdown_coordinator().barriers();
                let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
                assert_eq!(
                    steps,
                    ShutdownStep::ALL[..5].to_vec(),
                    "only slots 1-5 may be recorded while DrainReaders is still blocked"
                );
                assert!(barriers
                    .iter()
                    .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));
            }

            // Release ONLY the task: it runs the projection to a natural typed result, releases its
            // Q14 owner in the locked field order, and only THEN signals `admin_completed`.
            admin_hold.open();
            admin_done_rx.recv_timeout(S3H_FAILSAFE).expect(
                "admin completion signal after the definitive terminal + task registration drop",
            );

            // `admin_completed` is causally after terminal send, so the future must already be ready —
            // never a missing-wake `Pending`.
            let admin_read = match poll_once(&mut schema_future) {
                Poll::Ready(Ok(admin_read)) => admin_read,
                Poll::Ready(Err(error)) => {
                    assert!(
                        !matches!(error, ServerAdminError::Admission),
                        "shutdown must never report an uncancellable AdminProjection as a \
                         cancelled/admission-refused terminal: {error:?}"
                    );
                    panic!("unexpected AdminProjection outcome after shutdown drain: {error:?}");
                }
                Poll::Pending => {
                    panic!("the schema future must be ready immediately after admin_completed")
                }
            };

            // The drain claim over Q14's already-proven result owner: retaining the successful
            // `AdminRead` (its travelling registration clone) still gates slot 6 — task completion
            // alone is not WorkId completion.
            assert_eq!(service.lifecycle.state(), LifecycleState::Draining);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                1
            );
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                0
            );
            {
                let barriers = service.shutdown_coordinator().barriers();
                let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
                assert_eq!(
                    steps,
                    ShutdownStep::ALL[..5].to_vec(),
                    "DrainReaders must still be blocked while the result is retained"
                );
            }

            // Drop the final owner: the real `WorkLease::drop` removes the WorkId and notifies slot 6.
            drop(admin_read);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                0
            );
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                0
            );

            // Establish the wake/order from the lock-synchronized lifecycle event stream (never from
            // `admin_completed`, which is unrelated to slot 6's own predicate/notification).
            let mut saw_stopping = false;
            loop {
                match lifecycle_events_rx.recv_timeout(S3H_FAILSAFE) {
                    Ok(TestEvent::StatePublished(LifecycleState::Stopping)) => {
                        saw_stopping = true;
                    }
                    Ok(TestEvent::BarrierRecorded(barrier))
                        if barrier.step == ShutdownStep::DrainReaders =>
                    {
                        assert!(
                            saw_stopping,
                            "Stopping must publish before the DrainReaders barrier is recorded"
                        );
                        assert_eq!(barrier.outcome, ShutdownStepOutcome::Completed);
                        break;
                    }
                    Ok(TestEvent::BarrierRecorded(barrier)) => {
                        panic!("unexpected barrier {barrier:?} before DrainReaders is recorded")
                    }
                    Ok(_other) => continue,
                    Err(_) => panic!(
                        "timed out waiting for Stopping publication then the DrainReaders/Completed \
                         barrier"
                    ),
                }
            }

            assert_eq!(governor.in_use_by(MemoryOwner::Query), query_baseline);
            assert_eq!(
                governor.in_use_by(MemoryOwner::OutputChannel),
                output_baseline
            );
            assert_eq!(service.active_reads(), active_baseline);
            assert_eq!(service.read_queue_depth(), queue_baseline);

            shutdown.join().expect("the shutdown thread must not panic")
        });

        assert_eq!(shutdown_result, ShutdownResult::Stopped);
        assert_eq!(service.state(), ServiceState::Stopped);
        assert_eq!(service.lifecycle.state(), LifecycleState::Stopped);
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );
        let barriers = service.shutdown_coordinator().barriers();
        assert_eq!(barriers.len(), ShutdownStep::ALL.len());
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());
        assert_eq!(steps[5], ShutdownStep::DrainReaders);
        assert!(barriers
            .iter()
            .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));
    }

    // ---- 20.2-S3h: the close-vs-register admission race table -------------------------------------
    //
    // Only `Running` admits/registers
    // new query/admin work, and registration/step-2 are race-free. S2's
    // `admission_fence_linearizes_registration_against_draining` already proves the core one-lock
    // theorem on `Lifecycle::register_work`/`ShutdownCoordinator::publish_draining` directly; this
    // table composes that proof with S3c's live registration calls and S3f's actual work-owner
    // lifetime, around a REAL `ExecutionService`, for every listed live entry family.

    /// Deadlock failsafe only — never an ordering oracle. Every wait below is gated by an
    /// attempted-lock `TestEvent`, a `TestGate`/`CapLatch`/`Latch` arrival, or a definitive
    /// completion signal; this bound only turns a genuine deadlock into a readable failure.
    const S3H_FAILSAFE: std::time::Duration = std::time::Duration::from_secs(10);

    /// One of the seven live entry-point families. Each selects its own expected
    /// [`WorkClass`], downstream ownership hook, and typed Busy error; all seven share one
    /// table-driven harness for the three lock-interleaving columns.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum EntryCase {
        DirectRead,
        DirectWrite,
        ControlledReader,
        ControlledWriter,
        AdminJob,
        AdminIndexes,
        AdminSchema,
    }

    impl EntryCase {
        const ALL: [EntryCase; 7] = [
            EntryCase::DirectRead,
            EntryCase::DirectWrite,
            EntryCase::ControlledReader,
            EntryCase::ControlledWriter,
            EntryCase::AdminJob,
            EntryCase::AdminIndexes,
            EntryCase::AdminSchema,
        ];

        fn expected_class(self) -> WorkClass {
            match self {
                EntryCase::DirectRead
                | EntryCase::ControlledReader
                | EntryCase::AdminJob
                | EntryCase::AdminIndexes
                | EntryCase::AdminSchema => WorkClass::Reader,
                EntryCase::DirectWrite | EntryCase::ControlledWriter => WorkClass::Writer,
            }
        }

        /// True for entry families already wired to Q02's submission handoff (Phase 5 Slice
        /// 20.3-Q03 through Q06): for these, winning the `registration_wins_cell`
        /// registration race no longer implies winning the call. `publish_draining`'s seal (Q02) —
        /// including its now-vacuous wait for active handoffs, since nothing has activated one yet —
        /// likely completes strictly BEFORE this fixture's own `CloseAdmission` action gate becomes
        /// observable (core `publish_draining` runs before `run_action` for that step; see
        /// `Lifecycle::run_shutdown`/`ShutdownStep::CloseAdmission`), while the live entry's own
        /// admission+permit sequence takes more work than the already-contending shutdown thread's
        /// mutex reacquisition. That likelihood is not a theorem under adversarial/loaded scheduling —
        /// weaker for `ControlledReader` than for `DirectRead` (ReadDispatch has already finished
        /// parsing/classification before registration and needs no streaming channel/`ReadTask`
        /// afterward), and weaker still for the three admin cases (no post-registration parse/classify,
        /// `lane_out`, or dispatch bundle at all — only the cancellation checkpoint, admission,
        /// queue/permit transition, and terminal/database/claim setup) — but still not a guaranteed win
        /// in either direction for any of them, so `registration_wins_cell` must remain correct for
        /// EITHER observed outcome — see its own doc for exactly how. `DirectRead` (streaming reads,
        /// Q03), `ControlledReader` (read-class dispatch, Q04), `AdminJob`/`AdminIndexes`/
        /// `AdminSchema` (admin projections, Q05), and `DirectWrite`/`ControlledWriter` (writer jobs,
        /// Q06) are wired; each was added here in its own commit, never preemptively.
        fn wins_registration_but_loses_handoff(self) -> bool {
            matches!(
                self,
                EntryCase::DirectRead
                    | EntryCase::DirectWrite
                    | EntryCase::ControlledReader
                    | EntryCase::ControlledWriter
                    | EntryCase::AdminJob
                    | EntryCase::AdminIndexes
                    | EntryCase::AdminSchema
            )
        }
    }

    fn opposite_class(class: WorkClass) -> WorkClass {
        match class {
            WorkClass::Reader => WorkClass::Writer,
            WorkClass::Writer => WorkClass::Reader,
            WorkClass::Operator => unreachable!("no entry case is an operation"),
        }
    }

    /// A `ShutdownActions` scaffold whose slot 1 (`StopListeners`) and slots 3-9 are no-ops — mirroring
    /// the production defaults for everything except `CloseAdmission` (Phase 5 Slice 20.2-S3m did not
    /// change this fixture's own no-op slot 1, which is intentionally caller-owned test
    /// instrumentation, not the production `signal_stop()` action) — except the `CloseAdmission` slot
    /// parks on `gate` (via `TestGate::enter`, the lifecycle test gate) — AFTER core
    /// `Draining` publication (`ShutdownCoordinator::publish_draining`, which runs first) but BEFORE
    /// step 3's cancellation fan-out. This is the one test-only observation barrier the whole table
    /// relies on (every cell below): freezing the coordinator here lets a
    /// winning live entry reach its real owner without being cancelled, and lets a losing entry be
    /// checked while state is exactly `Draining`. It changes no D7 step order or production action.
    fn actions_with_close_admission_gate(gate: Arc<TestGate>) -> ShutdownActions {
        ShutdownActions::new(
            Box::new(|| Ok(())), // StopListeners
            Box::new(move || {
                gate.enter();
                Ok(())
            }), // CloseAdmission
            Box::new(|| Ok(())), // CancelWork
            Box::new(|| Ok(())), // FinishCommits
            Box::new(|| Ok(())), // StopScheduler
            Box::new(|| Ok(())), // DrainReaders
            Box::new(|| Ok(())), // JoinWriter
            Box::new(|| Ok(())), // JoinLog
            Box::new(|| Ok(())), // ReleaseBackend
        )
    }

    /// Every downstream ownership hook the table exercises, fresh per fixture: the case's own target hold
    /// starts closed (a fresh `CapLatch`/`Latch` is closed until `open()`), while the arrival
    /// channels double as the silence proof for the losing-column drivers (a call rejected
    /// before admission can never reach any of them, regardless of which one is this fixture's
    /// actual target).
    struct CaseHooks {
        read_hook: TestHook,
        writer_hook: WriterHook,
        pre_columns_rx: std::sync::mpsc::Receiver<()>,
        dispatch_rx: std::sync::mpsc::Receiver<()>,
        admin_rx: std::sync::mpsc::Receiver<()>,
        write_entry_rx: std::sync::mpsc::Receiver<()>,
        dispatch_done_rx: std::sync::mpsc::Receiver<()>,
        admin_done_rx: std::sync::mpsc::Receiver<()>,
        write_done_rx: std::sync::mpsc::Receiver<()>,
        /// The direct-read streaming producer's own completion signal (`TestHook::completed`, the same
        /// S3f3 hook `registration_outlives_work_until_completion` synchronizes on). Draining the
        /// client-visible terminal only proves `terminal_tx.send` ran; `run_server_read` drops the
        /// task's OWN Reader registration share strictly AFTER that (and after releasing the serving
        /// claim), so `DirectRead`'s winning-side ownership proof must wait for THIS signal before
        /// asserting counts (S3h review Finding 1) — otherwise the assertion races the drive's
        /// remaining teardown and can pass vacuously.
        direct_read_done_rx: std::sync::mpsc::Receiver<()>,
        writer_start_log: Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl CaseHooks {
        /// `open_all`: pre-open every hold immediately (the losing-column shape, mirroring
        /// `admission_rejects_when_not_running`'s open probes) so a bug that let a call slip past
        /// admission could never hang this fixture — it would instead surface via the arrival
        /// channels / `writer_start_log` the losing drivers check. The winning-column shape (`false`)
        /// leaves every hold closed so exactly one, case-selected hold can be parked at deliberately.
        #[allow(clippy::field_reassign_with_default)]
        fn new(open_all: bool) -> CaseHooks {
            let (pre_columns_tx, pre_columns_rx) = std::sync::mpsc::channel::<()>();
            let pre_columns_hold = Arc::new(CapLatch::new(pre_columns_tx));

            let (dispatch_tx, dispatch_rx) = std::sync::mpsc::channel::<()>();
            let dispatch_drive_hold = Arc::new(CapLatch::new(dispatch_tx));

            let (admin_tx, admin_rx) = std::sync::mpsc::channel::<()>();
            let admin_drive_hold = Arc::new(CapLatch::new(admin_tx));

            let (write_entry_tx, write_entry_rx) = std::sync::mpsc::channel::<()>();
            let entry_latch = Arc::new(Latch::new(write_entry_tx));

            let (dispatch_done_tx, dispatch_done_rx) = std::sync::mpsc::channel::<()>();
            let (admin_done_tx, admin_done_rx) = std::sync::mpsc::channel::<()>();
            let (write_done_tx, write_done_rx) = std::sync::mpsc::channel::<()>();
            let (direct_read_done_tx, direct_read_done_rx) = std::sync::mpsc::channel::<()>();

            let writer_start_log = Arc::new(std::sync::Mutex::new(Vec::new()));

            if open_all {
                pre_columns_hold.open();
                dispatch_drive_hold.open();
                admin_drive_hold.open();
                entry_latch.open();
            }

            let mut read_hook = TestHook::default();
            read_hook.pre_columns_hold = Some(Arc::clone(&pre_columns_hold));
            read_hook.dispatch_drive_hold = Some(Arc::clone(&dispatch_drive_hold));
            read_hook.dispatch_completed = Some(dispatch_done_tx);
            read_hook.admin_drive_hold = Some(Arc::clone(&admin_drive_hold));
            read_hook.admin_completed = Some(admin_done_tx);
            read_hook.completed = Some(direct_read_done_tx);

            let mut writer_hook = WriterHook::default();
            writer_hook.start_log = Some(Arc::clone(&writer_start_log));
            writer_hook.entry_latch = Some(Arc::clone(&entry_latch));
            writer_hook.completed = Some(write_done_tx);

            CaseHooks {
                read_hook,
                writer_hook,
                pre_columns_rx,
                dispatch_rx,
                admin_rx,
                write_entry_rx,
                dispatch_done_rx,
                admin_done_rx,
                write_done_rx,
                direct_read_done_rx,
                writer_start_log,
            }
        }

        /// Block until `case`'s own call has reached its downstream ownership hold.
        fn wait_for_arrival(&self, case: EntryCase) {
            let rx = match case {
                EntryCase::DirectRead => &self.pre_columns_rx,
                EntryCase::ControlledReader => &self.dispatch_rx,
                EntryCase::AdminJob | EntryCase::AdminIndexes | EntryCase::AdminSchema => {
                    &self.admin_rx
                }
                EntryCase::DirectWrite | EntryCase::ControlledWriter => &self.write_entry_rx,
            };
            rx.recv_timeout(S3H_FAILSAFE)
                .expect("the live entry must reach its downstream ownership hold");
        }

        /// Release `case`'s own downstream ownership hold.
        fn open_target_hold(&self, case: EntryCase) {
            match case {
                EntryCase::DirectRead => {
                    self.read_hook.pre_columns_hold.as_ref().unwrap().open();
                }
                EntryCase::ControlledReader => {
                    self.read_hook.dispatch_drive_hold.as_ref().unwrap().open();
                }
                EntryCase::AdminJob | EntryCase::AdminIndexes | EntryCase::AdminSchema => {
                    self.read_hook.admin_drive_hold.as_ref().unwrap().open();
                }
                EntryCase::DirectWrite | EntryCase::ControlledWriter => {
                    self.writer_hook.entry_latch.as_ref().unwrap().open();
                }
            }
        }

        /// Panic-safe cleanup: idempotently open every hold this fixture installed, regardless
        /// of which one (if any) is actually parked.
        fn open_all_holds(&self) {
            if let Some(hold) = &self.read_hook.pre_columns_hold {
                hold.open();
            }
            if let Some(hold) = &self.read_hook.dispatch_drive_hold {
                hold.open();
            }
            if let Some(hold) = &self.read_hook.admin_drive_hold {
                hold.open();
            }
            if let Some(hold) = &self.writer_hook.entry_latch {
                hold.open();
            }
        }

        /// The silent-drive proof: no rejected call ever reached any downstream ownership hold,
        /// and no writer-lane job ever started.
        fn assert_silent(&self) {
            assert!(
                self.pre_columns_rx.try_recv().is_err(),
                "no streaming read reached its drive"
            );
            assert!(
                self.dispatch_rx.try_recv().is_err(),
                "no read-class dispatch reached its drive"
            );
            assert!(
                self.admin_rx.try_recv().is_err(),
                "no admin projection reached its drive"
            );
            assert!(
                self.write_entry_rx.try_recv().is_err(),
                "no writer-lane job reached its entry latch"
            );
            assert!(
                self.writer_start_log.lock().unwrap().is_empty(),
                "no writer-lane job started"
            );
        }
    }

    /// The raw outcome of running one [`EntryCase`]; the enum erases the differing
    /// successful result types. The `Controlled*` variants carry the routed lane (`lane_out`)
    /// alongside the query result so a losing call's `lane_out == None` proof travels with it.
    enum CaseRunResult {
        DirectRead(Result<(ServerReadHandle, ServerReadBatch), ServerReadError>),
        DirectWrite(Result<StatementOutcome, ServerWriteError>),
        ControlledReader(
            Result<ResolvedQueryOutcome, ServerQueryError>,
            Option<&'static str>,
        ),
        ControlledWriter(
            Result<ResolvedQueryOutcome, ServerQueryError>,
            Option<&'static str>,
        ),
        AdminJob(Result<AdminRead<Option<IndexJobView>>, ServerAdminError>),
        AdminIndexes(Result<AdminRead<Vec<IndexDescriptorView>>, ServerAdminError>),
        AdminSchema(Result<AdminRead<SchemaView>, ServerAdminError>),
    }

    /// Run ONE [`EntryCase`]'s valid statement/call to completion on a test-owned
    /// current-thread Tokio runtime (never `rt-multi-thread`, never the caller's own executor;
    /// this is a plain `#[test]`). For `DirectRead`, drains the single-row fixture fully (mirroring
    /// `registration_outlives_work_until_completion`) so the caller can perform the S3f
    /// handle-then-batch drop sequence without a second await point on another thread.
    fn run_case(case: EntryCase, service: &Arc<ExecutionService>) -> CaseRunResult {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build a test-owned current-thread entry runtime");
        match case {
            EntryCase::DirectRead => {
                let result: Result<(ServerReadHandle, ServerReadBatch), ServerReadError> = rt
                    .block_on(async {
                        let mut handle = service
                            .execute_read("RETURN 1 AS n".to_string(), HashMap::new())
                            .await?;
                        let batch = handle
                            .next_resolved_batch()
                            .await?
                            .expect("the single row batch");
                        let terminal = handle.next_resolved_batch().await?;
                        assert!(
                            terminal.is_none(),
                            "a one-row fixture yields exactly one batch before Done"
                        );
                        Ok((handle, batch))
                    });
                CaseRunResult::DirectRead(result)
            }
            EntryCase::DirectWrite => CaseRunResult::DirectWrite(rt.block_on(
                service.execute_write("CREATE (:S3hDirect)".to_string(), HashMap::new()),
            )),
            EntryCase::ControlledReader => {
                let mut lane_out: Option<&'static str> = None;
                let result = rt.block_on(service.execute_query_controlled(
                    QueryMode::Read,
                    "EXPLAIN MATCH (p:Person) RETURN p.age".to_string(),
                    HashMap::new(),
                    None,
                    &mut lane_out,
                    ExecutionControl::uncontrolled(),
                ));
                CaseRunResult::ControlledReader(result, lane_out)
            }
            EntryCase::ControlledWriter => {
                let mut lane_out: Option<&'static str> = None;
                let result = rt.block_on(service.execute_query_controlled(
                    QueryMode::Write,
                    "CREATE (:S3hControlled)".to_string(),
                    HashMap::new(),
                    None,
                    &mut lane_out,
                    ExecutionControl::uncontrolled(),
                ));
                CaseRunResult::ControlledWriter(result, lane_out)
            }
            EntryCase::AdminJob => {
                CaseRunResult::AdminJob(rt.block_on(service.index_job(u32::MAX)))
            }
            EntryCase::AdminIndexes => {
                CaseRunResult::AdminIndexes(rt.block_on(service.list_indexes()))
            }
            EntryCase::AdminSchema => CaseRunResult::AdminSchema(rt.block_on(service.schema())),
        }
    }

    /// All seven entry cases have a second race after registration wins: once the registration
    /// gate opens, shutdown can seal the handoff (`publish_draining`) before the entry reaches
    /// `begin_submission`, so the entry is rejected; an adversarial schedule may still let
    /// submission win. Therefore the cell releases the downstream hold before joining, verifies the
    /// outcome it actually observed, and permits a transient registered-count snapshot
    /// of 0 or 1 only for these handoff-wired cases.
    ///
    /// The outcome for a case that wins registration but LOSES the SEPARATE submission-handoff
    /// race (`EntryCase::wins_registration_but_loses_handoff`): the same typed Busy error verified
    /// for a closure-wins cell, applied here to the actually-observed rejection, plus proof the
    /// transient registration is already gone (RAII unwound synchronously, on the entry's own thread,
    /// strictly before `entry.join()` returned) and that no downstream hold was ever reached, mirroring
    /// `closure_wins_cell`'s own silence proof. `DirectRead` and `DirectWrite` (no `lane_out`) reuse the
    /// UNCHANGED `verify_typed_busy` directly; `ControlledReader` and `ControlledWriter` need their OWN
    /// branches, not that helper (whose controlled arms assert `lane_out == None`, correct only for a
    /// true closure-wins/already-draining rejection) — these registrations already succeeded before the
    /// later handoff rejection, so their lane is already reported by the time it surfaces.
    fn verify_registration_then_handoff_seal(
        service: &Arc<ExecutionService>,
        hooks: &CaseHooks,
        result: CaseRunResult,
    ) {
        match result {
            // `DirectRead`, `DirectWrite`, and the three admin cases have no `lane_out`, so the existing,
            // unmodified `verify_typed_busy` (which also proves `closure_wins_cell`'s
            // registration-never-succeeded rejection, and already has one precise arm per admin
            // variant) is exactly correct here too — a shared no-lane branch, not three bespoke copies.
            CaseRunResult::DirectRead(_)
            | CaseRunResult::DirectWrite(_)
            | CaseRunResult::AdminJob(_)
            | CaseRunResult::AdminIndexes(_)
            | CaseRunResult::AdminSchema(_) => verify_typed_busy(result),
            // `ControlledReader` DOES have a `lane_out`, and — unlike `closure_wins_cell`, where
            // registration itself never succeeds and no lane is ever reported — this case's
            // registration already succeeded before the later handoff rejection, so `lane_out` is
            // already `Some("read")` by the time the rejection surfaces. `verify_typed_busy`'s own
            // `ControlledReader` arm asserts `lane_out == None` (correct for `closure_wins_cell`/
            // `already_draining_column`, wrong here), so this case needs its own check, not a bare
            // reuse of that helper.
            CaseRunResult::ControlledReader(result, lane_out) => {
                let err = match result {
                    Ok(_) => {
                        panic!("a sealed-handoff controlled read-class dispatch must be rejected")
                    }
                    Err(e) => e,
                };
                let code = err.code();
                match err {
                    ServerQueryError::Read(ServerReadError::AdmissionClosed) => {}
                    other => {
                        panic!("expected ServerQueryError::Read(AdmissionClosed), got {other:?}")
                    }
                }
                assert_eq!(code, ErrorCode::Busy);
                assert_eq!(
                    lane_out,
                    Some("read"),
                    "registration succeeded before the later handoff rejection, so the lane IS \
                     reported (unlike a closure-wins cell, where registration itself never succeeds)"
                );
            }
            CaseRunResult::ControlledWriter(result, lane_out) => {
                let err = match result {
                    Ok(_) => panic!("a sealed-handoff controlled write must be rejected"),
                    Err(e) => e,
                };
                let code = err.code();
                match err {
                    ServerQueryError::Write(ServerWriteError::AdmissionClosed) => {}
                    other => {
                        panic!("expected ServerQueryError::Write(AdmissionClosed), got {other:?}")
                    }
                }
                assert_eq!(code, ErrorCode::Busy);
                assert_eq!(
                    lane_out,
                    Some("write"),
                    "registration succeeded before the later handoff rejection, so the lane IS \
                     reported (unlike a closure-wins cell, where registration itself never succeeds)"
                );
            }
        }
        hooks.assert_silent();
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0,
            "the rejected entry's transient registration must already be gone"
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );
    }

    /// Outcome-tolerant dispatcher for `EntryCase::wins_registration_but_loses_handoff` cases (Phase 5
    /// Slice 20.3-Q03, extended to `ControlledReader` by Q04, the three admin cases by Q05, and both
    /// Writer cases by Q06):
    /// `publish_draining`'s seal wins the separate submission-handoff race against the live entry's own
    /// admission+permit continuation likely (by construction — see that method's doc), but not with an
    /// absolute, scheduler-independent guarantee. `registration_wins_cell` always opens the case's
    /// downstream hold before joining, so a rare win is a REAL, not vacuous, success — dispatch on the
    /// ACTUALLY observed outcome rather than assuming a fixed winner.
    fn verify_registration_win_or_handoff_seal(
        service: &Arc<ExecutionService>,
        hooks: &CaseHooks,
        result: CaseRunResult,
    ) {
        let handoff_lost = match &result {
            CaseRunResult::DirectRead(r) => r.is_err(),
            CaseRunResult::DirectWrite(r) => r.is_err(),
            CaseRunResult::ControlledReader(r, _) => r.is_err(),
            CaseRunResult::ControlledWriter(r, _) => r.is_err(),
            CaseRunResult::AdminJob(r) => r.is_err(),
            CaseRunResult::AdminIndexes(r) => r.is_err(),
            CaseRunResult::AdminSchema(r) => r.is_err(),
        };
        if handoff_lost {
            verify_registration_then_handoff_seal(service, hooks, result);
        } else {
            verify_registration_win(service, hooks, result);
        }
    }

    /// Verify the registration-wins outcome: the case-appropriate success, the S3f
    /// retained-owner boundary, and both class counts zero only after the actual owner(s) drop.
    fn verify_registration_win(
        service: &Arc<ExecutionService>,
        hooks: &CaseHooks,
        result: CaseRunResult,
    ) {
        match result {
            CaseRunResult::DirectRead(result) => {
                let (handle, batch) = match result {
                    Ok(v) => v,
                    Err(e) => panic!("a registration-wins direct read must succeed, got {e:?}"),
                };
                // Finding 1 (S3h review): the terminal drained in `run_case` only proves
                // `terminal_tx.send` ran; `run_server_read` releases the serving claim and drops the
                // task's OWN Reader registration share strictly AFTER that, immediately before this
                // signal (S3f3, mirrored from `registration_outlives_work_until_completion`). Waiting
                // here — not on the terminal alone — is the deterministic "task share removed"
                // boundary the retained-owner proof below needs; without it, the count assertions
                // race the drive's remaining teardown and can pass vacuously.
                hooks.direct_read_done_rx.recv_timeout(S3H_FAILSAFE).expect(
                    "producer completion signal after terminal publication + task registration drop",
                );
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Reader),
                    1,
                    "the retained handle/batch keep the Reader class registered after producer \
                     completion"
                );
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Writer),
                    0
                );
                drop(handle);
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Reader),
                    1,
                    "the retained batch keeps the Reader class registered after the handle drops"
                );
                drop(batch);
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Reader),
                    0,
                    "dropping the last retained batch releases the registration synchronously"
                );
            }
            CaseRunResult::DirectWrite(result) => {
                if let Err(e) = result {
                    panic!("a registration-wins direct write must succeed, got {e:?}");
                }
                hooks
                    .write_done_rx
                    .recv_timeout(S3H_FAILSAFE)
                    .expect("writer completion signal after the definitive terminal");
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Writer),
                    0
                );
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Reader),
                    0
                );
            }
            CaseRunResult::ControlledReader(result, lane_out) => {
                if let Err(e) = result {
                    panic!("a registration-wins controlled read-class dispatch must succeed, got {e:?}");
                }
                assert_eq!(lane_out, Some("read"));
                hooks
                    .dispatch_done_rx
                    .recv_timeout(S3H_FAILSAFE)
                    .expect("dispatch completion signal after the definitive terminal");
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Reader),
                    0
                );
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Writer),
                    0
                );
            }
            CaseRunResult::ControlledWriter(result, lane_out) => {
                if let Err(e) = result {
                    panic!("a registration-wins controlled write must succeed, got {e:?}");
                }
                assert_eq!(lane_out, Some("write"));
                hooks
                    .write_done_rx
                    .recv_timeout(S3H_FAILSAFE)
                    .expect("writer completion signal after the definitive terminal");
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Writer),
                    0
                );
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Reader),
                    0
                );
            }
            CaseRunResult::AdminJob(result) => {
                let admin = match result {
                    Ok(v) => v,
                    Err(e) => panic!("a registration-wins admin job read must succeed, got {e:?}"),
                };
                hooks
                    .admin_done_rx
                    .recv_timeout(S3H_FAILSAFE)
                    .expect("admin completion signal after the definitive terminal");
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Reader),
                    1
                );
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Writer),
                    0
                );
                drop(admin);
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Reader),
                    0
                );
            }
            CaseRunResult::AdminIndexes(result) => {
                let admin = match result {
                    Ok(v) => v,
                    Err(e) => {
                        panic!("a registration-wins list_indexes read must succeed, got {e:?}")
                    }
                };
                hooks
                    .admin_done_rx
                    .recv_timeout(S3H_FAILSAFE)
                    .expect("admin completion signal after the definitive terminal");
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Reader),
                    1
                );
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Writer),
                    0
                );
                drop(admin);
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Reader),
                    0
                );
            }
            CaseRunResult::AdminSchema(result) => {
                let admin = match result {
                    Ok(v) => v,
                    Err(e) => panic!("a registration-wins schema read must succeed, got {e:?}"),
                };
                hooks
                    .admin_done_rx
                    .recv_timeout(S3H_FAILSAFE)
                    .expect("admin completion signal after the definitive terminal");
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Reader),
                    1
                );
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Writer),
                    0
                );
                drop(admin);
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Reader),
                    0
                );
            }
        }
    }

    /// Verify a losing outcome: the exact typed Busy error/code and `lane_out`, matched
    /// structurally, one arm per case type. Mirrors `admission_rejects_when_not_running`'s
    /// `match result { Ok(_) => panic!(..), Err(e) => e }` idiom — the success types here (a live
    /// handle, an `AdminRead`) are not `Debug`, so `Result::expect_err` cannot be used.
    fn verify_typed_busy(result: CaseRunResult) {
        match result {
            CaseRunResult::DirectRead(result) => {
                let err = match result {
                    Ok(_) => panic!("a losing direct read must be rejected"),
                    Err(e) => e,
                };
                assert!(matches!(err, ServerReadError::AdmissionClosed));
                assert_eq!(err.code(), ErrorCode::Busy);
            }
            CaseRunResult::DirectWrite(result) => {
                let err = match result {
                    Ok(_) => panic!("a losing direct write must be rejected"),
                    Err(e) => e,
                };
                assert!(matches!(err, ServerWriteError::AdmissionClosed));
                assert_eq!(err.code(), ErrorCode::Busy);
            }
            CaseRunResult::ControlledReader(result, lane_out) => {
                let err = match result {
                    Ok(_) => panic!("a losing controlled read-class dispatch must be rejected"),
                    Err(e) => e,
                };
                let code = err.code();
                match err {
                    ServerQueryError::Read(ServerReadError::AdmissionClosed) => {}
                    other => {
                        panic!("expected ServerQueryError::Read(AdmissionClosed), got {other:?}")
                    }
                }
                assert_eq!(code, ErrorCode::Busy);
                assert_eq!(lane_out, None);
            }
            CaseRunResult::ControlledWriter(result, lane_out) => {
                let err = match result {
                    Ok(_) => panic!("a losing controlled write must be rejected"),
                    Err(e) => e,
                };
                let code = err.code();
                match err {
                    ServerQueryError::Write(ServerWriteError::AdmissionClosed) => {}
                    other => {
                        panic!("expected ServerQueryError::Write(AdmissionClosed), got {other:?}")
                    }
                }
                assert_eq!(code, ErrorCode::Busy);
                assert_eq!(lane_out, None);
            }
            CaseRunResult::AdminJob(result) => {
                let err = match result {
                    Ok(_) => panic!("a losing admin job read must be rejected"),
                    Err(e) => e,
                };
                assert!(matches!(err, ServerAdminError::Admission));
                assert_eq!(err.code(), ErrorCode::Busy);
            }
            CaseRunResult::AdminIndexes(result) => {
                let err = match result {
                    Ok(_) => panic!("a losing list_indexes read must be rejected"),
                    Err(e) => e,
                };
                assert!(matches!(err, ServerAdminError::Admission));
                assert_eq!(err.code(), ErrorCode::Busy);
            }
            CaseRunResult::AdminSchema(result) => {
                let err = match result {
                    Ok(_) => panic!("a losing schema read must be rejected"),
                    Err(e) => e,
                };
                assert!(matches!(err, ServerAdminError::Admission));
                assert_eq!(err.code(), ErrorCode::Busy);
            }
        }
    }

    /// The resource/hook baselines, taken before a losing call and asserted unchanged after it
    /// (mirrors `admission_rejects_when_not_running`'s baseline/probe method). `guard_strong` is
    /// `Option<usize>` (Phase 5 Slice 20.2-S3r): this harness's caller-supplied coordinator (via
    /// `start_with_test_hooks_and_shutdown_coordinator`) installs its own no-op slot 9, so the
    /// service's own guard cell is never explicitly released here and stays `Some(count)` throughout —
    /// unlike `admission_rejects_when_not_running`, which drives the real production coordinator.
    struct Baseline {
        reserved_bytes: usize,
        queue_depth: usize,
        active_reads: usize,
        active_writes: usize,
        guard_strong: Option<usize>,
    }

    impl Baseline {
        fn capture(service: &Arc<ExecutionService>) -> Baseline {
            Baseline {
                reserved_bytes: service.reserved_bytes(),
                queue_depth: service.read_queue_depth(),
                active_reads: service.active_reads(),
                active_writes: service.active_writes(),
                guard_strong: service._guard.strong_count(),
            }
        }

        fn assert_unchanged(&self, service: &Arc<ExecutionService>) {
            assert_eq!(service.reserved_bytes(), self.reserved_bytes);
            assert_eq!(service.read_queue_depth(), self.queue_depth);
            assert_eq!(service.active_reads(), self.active_reads);
            assert_eq!(service.active_writes(), self.active_writes);
            assert_eq!(service._guard.strong_count(), self.guard_strong);
        }
    }

    /// Panic-safe cleanup: idempotently opens every gate/hold a cell installed, so a failed
    /// assertion between "parked" and "released" can never leave a worker thread, blocking-pool
    /// task, or the synchronous shutdown coordinator parked indefinitely. `TestGate::open`/
    /// `CapLatch::open`/`Latch::open` are all idempotent, so this is harmless even on a clean run
    /// that already released everything itself. Declared AFTER the data it borrows so it drops
    /// FIRST (LIFO) on any unwind, before a leaked, un-joined `JoinHandle` is dropped.
    struct CellCleanup<'a> {
        hooks: &'a CaseHooks,
        lock_gates: &'a [Arc<TestGate>],
    }

    impl Drop for CellCleanup<'_> {
        fn drop(&mut self) {
            for gate in self.lock_gates {
                gate.open();
            }
            self.hooks.open_all_holds();
        }
    }

    /// One registration-wins cell: registration linearizes while `Running` even though step 2
    /// is already contending, and the winning entry reaches its real owner and is proven tracked
    /// through the S3f boundary before shutdown is allowed to finish.
    fn registration_wins_cell(case: EntryCase) {
        let path = tmp_path("s3h_reg_wins");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        // Winning shape: every hold starts closed so exactly `case`'s own target can be parked at.
        let hooks = CaseHooks::new(false);
        let reg_gate = TestGate::new();
        let close_action_gate = TestGate::new();
        let lock_gates = [Arc::clone(&reg_gate), Arc::clone(&close_action_gate)];

        let (event_tx, event_rx) = std::sync::mpsc::channel::<TestEvent>();
        let actions = actions_with_close_admission_gate(Arc::clone(&close_action_gate));
        let coordinator = ShutdownCoordinator::new_with_admission_test_hook(
            actions,
            event_tx,
            Some(Arc::clone(&reg_gate)),
            None,
        );

        // 1-2. A real service around the gated coordinator, initially `Running`.
        let service = ExecutionService::start_with_test_hooks_and_shutdown_coordinator(
            db.clone(),
            ServerConfig::default(),
            hooks.read_hook.clone(),
            hooks.writer_hook.clone(),
            coordinator,
        )
        .expect("service starts");
        assert_eq!(service.state(), ServiceState::Running);

        // `std::thread::scope` (S3h review Finding 2), not raw `std::thread::spawn`: the entry and
        // shutdown threads are then structurally joined before this function returns on EVERY path,
        // including a mid-assertion panic, instead of being dropped/detached with the fixture's
        // temp-DB path torn down out from under them. `_cleanup` is declared INSIDE this closure
        // (not in the outer function) so its gate-opening `Drop` always runs during the closure's own
        // unwind, strictly BEFORE `scope`'s internal join loop (which only runs once the closure has
        // fully returned/unwound) — declaring it outside would deadlock that join on panic.
        std::thread::scope(|scope| {
            let _cleanup = CellCleanup {
                hooks: &hooks,
                lock_gates: &lock_gates,
            };

            // 3. Start the live entry on its own scoped thread with a test-owned current-thread runtime.
            let entry = scope.spawn({
                let service = Arc::clone(&service);
                move || run_case(case, &service)
            });

            // 4. `register_work` is parked holding the state lock at `registration_locked`.
            reg_gate.wait_until_arrived();

            // 5. Start synchronous shutdown; wait for step 2 to attempt (and block behind) the same lock.
            let shutdown = scope.spawn({
                let service = Arc::clone(&service);
                move || service.shutdown()
            });
            loop {
                let event = event_rx
                    .recv_timeout(S3H_FAILSAFE)
                    .expect("expected ClosureLockAttempted before the failsafe timeout");
                if event == TestEvent::ClosureLockAttempted {
                    break;
                }
            }

            // 6. Open `registration_locked`: the one registration inserts while state is still `Running`.
            reg_gate.open();

            // 7. Wait for the post-publication `CloseAdmission` action gate — causally after core
            //    `Draining` publication and before step 3's cancellation fan-out. A case already wired
            //    to the submission handoff (`EntryCase::wins_registration_but_loses_handoff`) is
            //    overwhelmingly likely to lose the SEPARATE submission race and so never
            //    reach its downstream hold (see that method's doc) — but not with an absolute,
            //    scheduler-independent guarantee, so this fixture must not unconditionally block waiting
            //    for an arrival that could legitimately never come.
            if !case.wins_registration_but_loses_handoff() {
                hooks.wait_for_arrival(case);
            }
            close_action_gate.wait_until_arrived();

            // 8. While parked and `Draining`, the opposite class is exactly zero — true unconditionally,
            //    since this case never registers it. The expected class is exactly one for every
            //    ordinary case: nothing else can remove its registration this early. A handoff-wired
            //    case is the one exception: its own SEPARATE submission race can already have been lost
            //    and fully unwound by the time this async snapshot runs — a rejection needs no
            //    snapshot/permit/`spawn_blocking` at all, so it can finish faster than this fixture's own
            //    gate-arrival observation wakes up — so its count here may already be 0, not only 1.
            assert_eq!(service.state(), ServiceState::Draining);
            assert_eq!(
                service
                    .lifecycle
                    .registered_work_count(opposite_class(case.expected_class())),
                0
            );
            if case.wins_registration_but_loses_handoff() {
                assert!(
                    matches!(
                        service.lifecycle.registered_work_count(case.expected_class()),
                        0 | 1
                    ),
                    "a handoff-wired case's registration count here must be 0 (already rejected and \
                     unwound) or 1 (not yet) — never anything else"
                );
            } else {
                assert_eq!(
                    service
                        .lifecycle
                        .registered_work_count(case.expected_class()),
                    1
                );
            }

            // 9-11. Always release the case's downstream hold BEFORE joining — harmless if the entry
            //       never reaches it (the overwhelmingly likely outcome for a handoff-wired case, whose
            //       own later `begin_submission` loses the separate race almost always), but this is
            //       what makes `entry.join()` itself UNCONDITIONALLY safe to call without a bound: if
            //       adversarial scheduling ever lets a handoff-wired case win that race after all, it
            //       WILL reach this hold, and it is already open, so the join still returns promptly.
            //       Dispatch verification on the ACTUALLY observed outcome, never an assumed one.
            hooks.open_target_hold(case);
            let result = entry.join().expect("the entry thread must not panic");
            if case.wins_registration_but_loses_handoff() {
                verify_registration_win_or_handoff_seal(&service, &hooks, result);
            } else {
                verify_registration_win(&service, &hooks, result);
            }

            // 12. Only now release the parked coordinator and require a clean terminal.
            close_action_gate.open();
            assert_eq!(
                shutdown.join().expect("the shutdown thread must not panic"),
                ShutdownResult::Stopped
            );
        });
    }

    /// One closure-wins cell: step 2 wins the handoff, so the contending entry returns its
    /// exact typed Busy result with no resource acquisition.
    fn closure_wins_cell(case: EntryCase) {
        let path = tmp_path("s3h_closure_wins");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        // Losing shape: every hold starts OPEN, so a bug that let a rejected call slip
        // through could never hang this fixture.
        let hooks = CaseHooks::new(true);
        let close_lock_gate = TestGate::new();
        let close_action_gate = TestGate::new();
        let lock_gates = [Arc::clone(&close_lock_gate), Arc::clone(&close_action_gate)];

        let (event_tx, event_rx) = std::sync::mpsc::channel::<TestEvent>();
        let actions = actions_with_close_admission_gate(Arc::clone(&close_action_gate));
        let coordinator = ShutdownCoordinator::new_with_admission_test_hook(
            actions,
            event_tx,
            None,
            Some(Arc::clone(&close_lock_gate)),
        );

        let service = ExecutionService::start_with_test_hooks_and_shutdown_coordinator(
            db.clone(),
            ServerConfig::default(),
            hooks.read_hook.clone(),
            hooks.writer_hook.clone(),
            coordinator,
        )
        .expect("service starts");

        // `std::thread::scope` (S3h review Finding 2), matching `registration_wins_cell`: the shutdown
        // and entry threads are structurally joined before this function returns on every path,
        // including a mid-assertion panic. `_cleanup` lives INSIDE this closure so its gate-opening
        // `Drop` runs during the closure's own unwind, before `scope`'s join loop (which runs only
        // after the closure has fully returned/unwound) — never after, which would deadlock the join.
        std::thread::scope(|scope| {
            let _cleanup = CellCleanup {
                hooks: &hooks,
                lock_gates: &lock_gates,
            };

            // 1-2. Start synchronous shutdown; wait for `closure_locked` to hold the state lock BEFORE
            //      `Draining` is published.
            let shutdown = scope.spawn({
                let service = Arc::clone(&service);
                move || service.shutdown()
            });
            close_lock_gate.wait_until_arrived();

            // 3. Take the baselines, then start the live entry and wait for its attempted lock.
            let baseline = Baseline::capture(&service);
            let entry = scope.spawn({
                let service = Arc::clone(&service);
                move || run_case(case, &service)
            });
            loop {
                let event = event_rx
                    .recv_timeout(S3H_FAILSAFE)
                    .expect("expected RegistrationLockAttempted before the failsafe timeout");
                if event == TestEvent::RegistrationLockAttempted {
                    break;
                }
            }

            // 4. Open `closure_locked`; wait for the post-publication action gate; require `Draining`;
            //    join the losing call.
            close_lock_gate.open();
            close_action_gate.wait_until_arrived();
            assert_eq!(service.state(), ServiceState::Draining);
            let result = entry
                .join()
                .expect("the losing entry thread must not panic");

            // 5. Exact typed Busy, zero registrations, unchanged baselines, silent hooks/log.
            verify_typed_busy(result);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                0
            );
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                0
            );
            baseline.assert_unchanged(&service);
            hooks.assert_silent();

            // 6. Release the parked coordinator and require a clean terminal.
            close_action_gate.open();
            assert_eq!(
                shutdown.join().expect("the shutdown thread must not panic"),
                ShutdownResult::Stopped
            );
        });
    }

    /// One entry case run against an already-`Draining` service: every otherwise-valid entry
    /// started after step 2 has published `Draining` returns the same typed Busy result.
    fn already_draining_case(case: EntryCase, service: &Arc<ExecutionService>, hooks: &CaseHooks) {
        let baseline = Baseline::capture(service);
        let entry = std::thread::spawn({
            let service = Arc::clone(service);
            move || run_case(case, &service)
        });
        let result = entry
            .join()
            .expect("the losing entry thread must not panic");
        verify_typed_busy(result);
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );
        baseline.assert_unchanged(service);
        hooks.assert_silent();
    }

    /// The already-`Draining` column: one shared service, held at the post-publication action
    /// gate, exercises every entry case sequentially while state is exactly `Draining`.
    fn already_draining_column() {
        let path = tmp_path("s3h_already_draining");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        let hooks = CaseHooks::new(true);
        let close_action_gate = TestGate::new();
        let lock_gates = [Arc::clone(&close_action_gate)];

        let (event_tx, _event_rx) = std::sync::mpsc::channel::<TestEvent>();
        let actions = actions_with_close_admission_gate(Arc::clone(&close_action_gate));
        let coordinator =
            ShutdownCoordinator::new_with_admission_test_hook(actions, event_tx, None, None);

        let service = ExecutionService::start_with_test_hooks_and_shutdown_coordinator(
            db.clone(),
            ServerConfig::default(),
            hooks.read_hook.clone(),
            hooks.writer_hook.clone(),
            coordinator,
        )
        .expect("service starts");

        // `std::thread::scope` (S3h review Finding 2), matching `registration_wins_cell`/
        // `closure_wins_cell`: the shutdown thread is structurally joined before this function returns
        // on every path, including a mid-assertion panic inside the `for` loop below (each
        // `already_draining_case` call already joins its own entry thread before returning, so only
        // this outer shutdown thread needs the scope). `_cleanup` lives INSIDE this closure so its
        // gate-opening `Drop` runs during the closure's own unwind, before `scope`'s join loop.
        std::thread::scope(|scope| {
            let _cleanup = CellCleanup {
                hooks: &hooks,
                lock_gates: &lock_gates,
            };

            let shutdown = scope.spawn({
                let service = Arc::clone(&service);
                move || service.shutdown()
            });

            // The action gate's arrival proves `publish_draining` already returned before the action ran.
            close_action_gate.wait_until_arrived();
            assert_eq!(service.state(), ServiceState::Draining);

            for case in EntryCase::ALL {
                already_draining_case(case, &service, &hooks);
            }

            close_action_gate.open();
            assert_eq!(
                shutdown.join().expect("the shutdown thread must not panic"),
                ShutdownResult::Stopped
            );
        });
    }

    /// The close-vs-register outcome table over the four live entry
    /// families — direct read, direct write, controlled Reader/Writer dispatch, and all three admin
    /// projections — proves that only `Running` admits/registers new work and that registration and
    /// step 2 are race-free, by composing the proved lifecycle-lock linearization with the live
    /// registration calls and the actual work-owner lifetime.
    ///
    /// Full cross-family closure: every production [`WorkKind`] is now wired through the
    /// same-registration [`WorkHandoff`], so this same table is
    /// ALSO the one path-table proof that no request accepted after `Draining` creates a new
    /// blocking task, writer job, snapshot, permit, or reservation. [`EntryCase::ALL`] is the
    /// exhaustive inventory of the seven centralized production registration paths (`DirectRead`,
    /// `DirectWrite`, `ControlledReader`, `ControlledWriter`, `AdminJob`, `AdminIndexes`,
    /// `AdminSchema`); each controlled row's one fixture statement stands in for every syntactic
    /// variant sharing that row's registration site — `ControlledReader` for both an
    /// `EXPLAIN`/`PROFILE`-of-a-read dispatch and, through the same `(Read, false)` seam the
    /// streaming-read handoff test already covers, a plain streaming read under `execute_query_controlled`; `ControlledWriter` for a
    /// controlled plain write, a write-`PROFILE`, and DDL with or without a modifier, all reaching
    /// the two writer-job builders' one shared `try_send`.
    ///
    /// The three interleaving columns compose with four focused physical-boundary handoff
    /// tests (one per production route family: `streaming_read_handoff_guards_both_production_routes`,
    /// `dispatch_read_handoff_guards_production_route`,
    /// `admin_projection_handoff_guards_all_production_routes`,
    /// `writer_handoff_guards_all_production_job_routes`): `registration_wins_cell` accepts only a
    /// real pre-publication submission win (those tests' happy halves) or a genuine sealed
    /// no-submission loss (their sealed halves) for the four handoff-wired routes, never a third
    /// outcome; `closure_wins_cell` and `already_draining_column` prove every one of the seven rows
    /// is rejected by the shared lifecycle fence before read admission, an execution permit, a
    /// writer-job builder, or any counted snapshot is reached. [`Baseline`] (governor-reserved bytes,
    /// read-queue depth, active reads/writes, the active-service guard share) and each family's
    /// downstream silence hooks are the resource half of the proof: a rejected call acquires no
    /// permit/reservation, and a snapshot cannot open because every snapshot open lives inside
    /// already-submitted blocking work (the streaming, dispatch and admin read routes) or the one
    /// already-submitted writer job (the writer route) — never inside a caller rejected before submission.
    ///
    /// Scope: this proves non-creation/non-submission of NEW admitted work after closure only. It
    /// does not own cancellation or aggregate unwind of already-admitted work,
    /// logging/backend-release/reopen/singleflight behavior, scheduler maintenance
    /// quiescence, or cross-surface embedded/HTTP/gRPC composition — those resources
    /// may legitimately remain alive during `Draining` and are separately owned.
    #[test]
    fn close_vs_register_outcome_table() {
        for case in EntryCase::ALL {
            registration_wins_cell(case);
        }
        for case in EntryCase::ALL {
            closure_wins_cell(case);
        }
        already_draining_column();
    }

    // ==============================================================================================
    // Phase 5 Slice 20.2-S3x — the A7 immutable terminal-failure matrix, through the LIVE
    // service-owned coordinator. Real scheduler/writer failures are already proven by S3o's
    // `stop_scheduler_reports_real_worker_panic` and S3p's
    // `join_writer_thread_panic_reaches_shutdown_core`, over the unmodified production default
    // table — cited here, never duplicated. `JoinLog` has no real 20.2 fault source (S3q's permanent
    // no-op; real ownership is 20.3), and no test anywhere exercises `ShutdownFailureCause::Panicked`/
    // `::Invariant` through a live, service-owned coordinator, nor `Failed`-terminal multi-caller
    // convergence (S3e's own convergence proof only ever reaches `Stopped`). The three tests below
    // close those remaining rows using `ShutdownCoordinator::replace_ready_action_for_test` — a
    // narrow #[cfg(test)] seam that substitutes exactly ONE slot of an already-built, otherwise-real
    // `default_shutdown_coordinator` before any shutdown caller exists, so every other slot, the
    // lifecycle, and the coordinator identity remain the real ones a live
    // `ExecutionService` owns.
    // ==============================================================================================

    use std::sync::atomic::AtomicUsize;

    /// Row: log. `JoinLog` is a
    /// permanent 20.2 no-op with no real production fault source (S3q), so this is a live-coordinator
    /// INTEGRATION proof over an otherwise-real `default_shutdown_coordinator` with exactly one typed-
    /// error substitution — never a claim that a real log resource failed, flushed, or joined.
    #[test]
    fn join_log_action_failure_is_retained_by_live_service_coordinator() {
        let path = tmp_path("s3x_join_log_failure");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let service = ExecutionService::start(db.clone(), ServerConfig::default())
            .expect("service starts through the production default coordinator");

        let attempts = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&attempts);
        service
            .shutdown_coordinator()
            .replace_ready_action_for_test(
                ShutdownStep::JoinLog,
                Box::new(move || {
                    counted.fetch_add(1, Ordering::SeqCst);
                    Err(ShutdownActionError::new("S3x injected JoinLog failure"))
                }),
            );

        let result = service.shutdown();
        assert_eq!(
            result,
            ShutdownResult::Failed(ShutdownFailure {
                step: ShutdownStep::JoinLog,
                cause: ShutdownFailureCause::Action(ShutdownActionError::new(
                    "S3x injected JoinLog failure"
                )),
            })
        );
        assert_eq!(service.state(), ServiceState::Failed);

        let barriers = service.shutdown_coordinator().barriers();
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());
        assert_eq!(barriers[7].step, ShutdownStep::JoinLog);
        assert_eq!(
            barriers[7].outcome,
            ShutdownStepOutcome::Failed(ShutdownActionError::new("S3x injected JoinLog failure"))
        );
        for barrier in barriers.iter().filter(|b| b.step != ShutdownStep::JoinLog) {
            assert_eq!(barrier.outcome, ShutdownStepOutcome::Completed);
        }
        assert!(
            !db.is_serving(),
            "the real slot-9 action must still release the claim after the slot-8 failure"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 1);

        // Non-regression: repeating shutdown replays the exact cached failure, never `Stopped`, and
        // never re-attempts the injected action.
        let snapshot = barriers;
        let repeat = service.shutdown();
        assert_eq!(repeat, result);
        assert_eq!(service.state(), ServiceState::Failed);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert_eq!(service.shutdown_coordinator().barriers(), snapshot);
    }

    /// Row: coordinator action panic + `Failed`-terminal multi-caller convergence.
    /// No production D7 action is expected
    /// to panic, so this substitutes the resource-free, already-permanent-no-op `CancelWork` slot with
    /// a closure that panics after being gated — proving both that the unchanged production
    /// `run_action` catches an action panic without it escaping any caller, AND (mirroring S3e's own
    /// mixed native/HTTP-adapter/gRPC-adapter convergence test, but for a `Failed` terminal instead of
    /// `Stopped`) that concurrent callers across all three entry families converge on one coordinator
    /// run and receive the identical retained result. Waiting for exactly `CALLER_COUNT - 1`
    /// `TestEvent::WaiterParked` events — emitted only from inside the real follower-park branch,
    /// under the lock, immediately before parking — proves genuine overlap with the gated leader, not
    /// a race that could coincidentally pass.
    #[test]
    fn panicking_coordinator_action_converges_to_immutable_failed() {
        let path = tmp_path("s3x_panicking_coordinator_action");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        // The hook-wired lifecycle observes the REAL default coordinator's own events (mirrors S3s):
        // `start_with_test_hooks_and_lifecycle` still selects `default_shutdown_coordinator`.
        let (events_tx, events_rx) = std::sync::mpsc::channel::<TestEvent>();
        let lifecycle = Lifecycle::new_with_test_event_sender(events_tx);

        let service = ExecutionService::start_with_test_hooks_and_lifecycle(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
            lifecycle,
        )
        .expect("service starts through the production default coordinator");

        let gate = TestGate::new();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let attempts = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&attempts);
        let gate_action = Arc::clone(&gate);
        service
            .shutdown_coordinator()
            .replace_ready_action_for_test(
                ShutdownStep::CancelWork,
                Box::new(move || {
                    counted.fetch_add(1, Ordering::SeqCst);
                    let _ = entered_tx.send(());
                    gate_action.enter();
                    panic!("S3x injected CancelWork panic");
                }),
            );

        let http_adapter = Arc::new(HttpAdapter::new(
            Arc::clone(&service),
            1_000_000,
            4 * 1024 * 1024,
        ));
        let grpc_adapter = Arc::new(GrpcAdapter::new(
            Arc::clone(&service),
            GrpcConfig::default(),
        ));
        assert!(Arc::ptr_eq(&service, http_adapter.execution_service()));
        assert!(Arc::ptr_eq(&service, grpc_adapter.execution_service()));

        const CALLER_COUNT: usize = 6;
        let launch = Arc::new(std::sync::Barrier::new(CALLER_COUNT + 1));

        // `std::thread::scope` (not bare `thread::spawn`): every spawned thread is GUARANTEED to be
        // joined before this call returns, even if the closure below panics/unwinds — a bare
        // `JoinHandle` dropped on unwind would merely detach the caller, leaving it running in the
        // background past this test's own teardown. The panic-safe `GateRelease` guard is declared
        // FIRST inside the closure, so on any unwind it opens the gate (unblocking the gated leader
        // and every parked follower) BEFORE the scope's own machinery blocks waiting for their joins.
        let results: Vec<ShutdownResult> = std::thread::scope(|scope| {
            struct GateRelease(Arc<TestGate>);
            impl Drop for GateRelease {
                fn drop(&mut self) {
                    self.0.open();
                }
            }
            let _release_guard = GateRelease(Arc::clone(&gate));

            let mut handles = Vec::with_capacity(CALLER_COUNT);
            for _ in 0..2 {
                let service = Arc::clone(&service);
                let launch = Arc::clone(&launch);
                handles.push(scope.spawn(move || {
                    launch.wait();
                    service.shutdown()
                }));
            }
            for _ in 0..2 {
                let http_adapter = Arc::clone(&http_adapter);
                let launch = Arc::clone(&launch);
                handles.push(scope.spawn(move || {
                    launch.wait();
                    http_adapter.shutdown()
                }));
            }
            for _ in 0..2 {
                let grpc_adapter = Arc::clone(&grpc_adapter);
                let launch = Arc::clone(&launch);
                handles.push(scope.spawn(move || {
                    launch.wait();
                    grpc_adapter.shutdown()
                }));
            }

            // Release every one of the six callers together; the barrier coordinates launch only.
            launch.wait();

            entered_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .expect("the leader must reach the gated CancelWork action");

            // The actual overlap checkpoint: every one of the five OTHER callers must have genuinely
            // parked as a follower while the leader is held — never merely inferred from launch
            // simultaneity.
            let mut parked = 0;
            while parked < CALLER_COUNT - 1 {
                match events_rx.recv_timeout(std::time::Duration::from_secs(10)) {
                    Ok(TestEvent::WaiterParked) => parked += 1,
                    Ok(_other) => continue,
                    Err(_) => panic!(
                        "timed out waiting for the {}th of {} follower TestEvent::WaiterParked \
                         events: the production follower-park branch must genuinely park",
                        parked + 1,
                        CALLER_COUNT - 1
                    ),
                }
            }

            gate.open();

            handles
                .into_iter()
                .map(|handle| {
                    handle
                        .join()
                        .expect("shutdown caller thread must not panic")
                })
                .collect()
        });

        assert_eq!(results.len(), CALLER_COUNT);
        let terminal = results[0].clone();
        assert!(
            results.iter().all(|result| *result == terminal),
            "every concurrent native/HTTP/gRPC caller must observe the identical retained failed \
             result"
        );
        assert_eq!(
            terminal,
            ShutdownResult::Failed(ShutdownFailure {
                step: ShutdownStep::CancelWork,
                cause: ShutdownFailureCause::Panicked,
            })
        );
        assert_eq!(service.state(), ServiceState::Failed);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);

        let barriers = service.shutdown_coordinator().barriers();
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());
        assert_eq!(barriers[2].step, ShutdownStep::CancelWork);
        assert_eq!(barriers[2].outcome, ShutdownStepOutcome::Panicked);
        for barrier in barriers
            .iter()
            .filter(|b| b.step != ShutdownStep::CancelWork)
        {
            assert_eq!(barrier.outcome, ShutdownStepOutcome::Completed);
        }

        // Non-regression across every one of the three original entry families: each still replays
        // the exact cached failure, never `Stopped`, never a fresh action attempt.
        let snapshot = barriers;
        assert_eq!(service.shutdown(), terminal);
        assert_eq!(http_adapter.shutdown(), terminal);
        assert_eq!(grpc_adapter.shutdown(), terminal);
        assert_eq!(service.state(), ServiceState::Failed);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert_eq!(service.shutdown_coordinator().barriers(), snapshot);
    }

    /// Row: coordinator terminal invariant — the currently-untested final classification.
    /// `DrainReaders` is replaced with a counted
    /// no-op while a real `WorkClass::Reader` registration is deliberately retained, so the real
    /// slot-3 cancellation fan-out and slot-6 `publish_stopping()` still run, but the coordinator's
    /// own post-loop "registry empty" check (never a per-step outcome) fails — exposing the real
    /// production `Invariant("work registry not empty at shutdown completion")` branch, attributed to
    /// `ReleaseBackend` (all nine barriers otherwise `Completed`).
    #[test]
    fn coordinator_terminal_invariant_remains_failed_after_repair() {
        let path = tmp_path("s3x_terminal_invariant");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let service = ExecutionService::start(db.clone(), ServerConfig::default())
            .expect("service starts through the production default coordinator");

        let cancel = CancellationToken::new();
        let registration = service
            .lifecycle
            .register_work(WorkKind::StreamingRead, cancel.clone())
            .expect("registration wins admission while Running");
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            1
        );

        let attempts = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&attempts);
        service
            .shutdown_coordinator()
            .replace_ready_action_for_test(
                ShutdownStep::DrainReaders,
                Box::new(move || {
                    counted.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }),
            );

        let result = service.shutdown();
        assert!(
            cancel.is_cancelled(),
            "the real slot-3 cancellation fan-out must still cancel the retained token"
        );
        assert_eq!(
            result,
            ShutdownResult::Failed(ShutdownFailure {
                step: ShutdownStep::ReleaseBackend,
                cause: ShutdownFailureCause::Invariant(
                    "work registry not empty at shutdown completion"
                ),
            })
        );
        assert_eq!(service.state(), ServiceState::Failed);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            1,
            "the retained registration keeps the Reader class registered"
        );

        let barriers = service.shutdown_coordinator().barriers();
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());
        assert!(
            barriers
                .iter()
                .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed),
            "the invariant failure comes from the coordinator's post-loop check, not a step outcome"
        );
        assert!(
            !db.is_serving(),
            "the real slot-9 action must still release the claim"
        );

        // Repair the underlying condition, then require the exact cached invariant failure to
        // replay — never a freshly recomputed `Stopped` now that the registry really is empty.
        let snapshot = barriers;
        drop(registration);
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0,
            "dropping the retained registration repairs the original invariant condition"
        );

        let repeat = service.shutdown();
        assert_eq!(repeat, result);
        assert_eq!(service.state(), ServiceState::Failed);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert_eq!(service.shutdown_coordinator().barriers(), snapshot);
    }

    // ---- Q01: the lifecycle work-kind taxonomy (Phase 5 Slice 20.3-Q01) ----------------------------

    /// Every one of the seven centralized
    /// service registration invocations records its exact `WorkKind`, in call order, and every kind
    /// projects to its unchanged D7 `WorkClass`. `QueryMode::Auto` is used for both unified-query calls
    /// so a parse/mode/pre-admission failure cannot make the history assertion pass for the wrong
    /// reason.
    #[tokio::test(flavor = "current_thread")]
    async fn work_kind_registry_maps_all_centralized_service_registrations() {
        let path = tmp_path("q01_work_kind_registry");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("service starts");

        // 1. `execute_read` -> StreamingRead. Draining to terminal alone does not release the
        //    registration (D9): a retained `ServerReadHandle` deliberately keeps its own share alive
        //    even once fully drained, so the handle itself must be explicitly dropped.
        let mut handle = service
            .execute_read("RETURN 1 AS n".to_string(), HashMap::new())
            .await
            .expect("execute_read succeeds");
        while handle
            .next_resolved_batch()
            .await
            .expect("streaming read drains without error")
            .is_some()
        {}
        drop(handle);

        // 2. `execute_write` -> PlainWrite.
        service
            .execute_write("CREATE (:Q01PlainWrite)".to_string(), HashMap::new())
            .await
            .expect("execute_write succeeds");

        // 3. `execute_query_controlled`, effective Read + a modifier -> ReadDispatch.
        let mut lane_out: Option<&'static str> = None;
        let outcome = service
            .execute_query_controlled(
                QueryMode::Auto,
                "EXPLAIN RETURN 1 AS n".to_string(),
                HashMap::new(),
                None,
                &mut lane_out,
                ExecutionControl::uncontrolled(),
            )
            .await
            .expect("EXPLAIN dispatch succeeds");
        assert_eq!(lane_out, Some("read"), "EXPLAIN routes on the read lane");
        assert!(
            matches!(outcome, ResolvedQueryOutcome::Write(_)),
            "EXPLAIN's completed plan folds into a Write outcome (D4)"
        );

        // 4. `execute_query_controlled`, effective Write + a modifier -> DispatchWrite.
        let mut lane_out: Option<&'static str> = None;
        let outcome = service
            .execute_query_controlled(
                QueryMode::Auto,
                "PROFILE CREATE (:Q01DispatchWrite)".to_string(),
                HashMap::new(),
                None,
                &mut lane_out,
                ExecutionControl::uncontrolled(),
            )
            .await
            .expect("PROFILE write dispatch succeeds");
        assert_eq!(
            lane_out,
            Some("write"),
            "PROFILE-of-write routes on the write lane"
        );
        assert!(matches!(outcome, ResolvedQueryOutcome::Write(_)));

        // 5-7. Three governed admin projections -> AdminProjection each. `index_job` on a
        //    nonexistent id still succeeds (`Ok(None)`), so no index needs to exist first.
        drop(
            service
                .index_job(u32::MAX)
                .await
                .expect("index_job succeeds"),
        );
        drop(service.list_indexes().await.expect("list_indexes succeeds"));
        drop(service.schema().await.expect("schema succeeds"));

        // The complete, exact, ordered kind history and its D7 class projection.
        let history = service.lifecycle.registration_kind_history();
        assert_eq!(
            history,
            vec![
                WorkKind::StreamingRead,
                WorkKind::PlainWrite,
                WorkKind::ReadDispatch,
                WorkKind::DispatchWrite,
                WorkKind::AdminProjection,
                WorkKind::AdminProjection,
                WorkKind::AdminProjection,
            ],
            "the seven centralized registrations must record this exact kind, in this exact order"
        );
        let classes: Vec<WorkClass> = history.iter().map(|kind| kind.class()).collect();
        assert_eq!(
            classes,
            vec![
                WorkClass::Reader,
                WorkClass::Writer,
                WorkClass::Reader,
                WorkClass::Writer,
                WorkClass::Reader,
                WorkClass::Reader,
                WorkClass::Reader,
            ],
            "WorkKind::class() must remain the unchanged D7 drain projection"
        );
        let distinct: std::collections::HashSet<WorkKind> = history.iter().copied().collect();
        assert_eq!(distinct.len(), 5, "all five WorkKind variants must occur");

        // Shut down BEFORE checking final counts: EXPLAIN's read-dispatch registration is held by a
        // detached `spawn_blocking` task whose `DispatchReadUnwindOwner` aggregate (Phase 5 Slice
        // 20.3-Q12) drops it physically LAST, after terminal publication — a genuine registration-last
        // guarantee on every normal return AND unwind, not merely a duration one — but terminal
        // publication still intentionally precedes serving-claim/payload/registration release, so this
        // task's own terminal send can still win the short race with its own registration removal: it
        // can be in flight for a few instructions after our `.await` above resolves. D7 slot 6
        // (`DrainReaders`) genuinely waits out exactly this case. PROFILE's write-dispatch registration
        // instead completes on the dedicated writer-lane thread and drains at slot 4 (`FinishCommits`);
        // shutdown waits that out too. Either way, shutdown is the correct, synchronization-real point
        // to assert both classes are empty — not an ad hoc poll/sleep.
        // `shutdown()` blocks on a real `Condvar`, so — matching every other async test in this
        // module that calls it — it runs on its own real OS thread via `std::thread::scope`, never
        // inline on this `#[tokio::test(flavor = "current_thread")]` runtime's one worker thread.
        let shutdown_service = Arc::clone(&service);
        let shutdown_result =
            std::thread::scope(|scope| scope.spawn(move || shutdown_service.shutdown()).join())
                .expect("the shutdown thread must not panic");
        assert_eq!(shutdown_result, ShutdownResult::Stopped);
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Reader),
            0
        );
        assert_eq!(
            service.lifecycle.registered_work_count(WorkClass::Writer),
            0
        );
    }

    // ---- 20.3-Q03: streaming-read submission handoff -----------------------------------------------

    /// Which production streaming-read route a `streaming_read_handoff_guards_both_production_routes`
    /// sub-case exercises: both converge on the SAME
    /// registered streaming entry (`execute_read_parsed_registered`) and the SAME physical
    /// `spawn_blocking` boundary, so covering both — not just one — is required to show that every
    /// production streaming-read entry is exercised.
    #[derive(Clone, Copy)]
    enum StreamRoute {
        Direct,
        ControlledPlainRead,
    }

    impl StreamRoute {
        const ALL: [StreamRoute; 2] = [StreamRoute::Direct, StreamRoute::ControlledPlainRead];
    }

    /// Run `route`'s real production call to completion, normalizing both routes' distinct return
    /// types onto the one `ServerReadHandle` result `Direct` already returns natively;
    /// `ControlledPlainRead`'s reported lane travels alongside for its own `Some("read")` assertion
    /// (`None` for `Direct`, which has no `lane_out` at all).
    async fn run_stream_route(
        route: StreamRoute,
        service: &ExecutionService,
        src: &str,
    ) -> (
        Result<ServerReadHandle, ServerReadError>,
        Option<&'static str>,
    ) {
        match route {
            StreamRoute::Direct => {
                let result = service.execute_read(src.to_string(), HashMap::new()).await;
                (result, None)
            }
            StreamRoute::ControlledPlainRead => {
                let mut lane_out: Option<&'static str> = None;
                let result = service
                    .execute_query_controlled(
                        QueryMode::Read,
                        src.to_string(),
                        HashMap::new(),
                        None,
                        &mut lane_out,
                        ExecutionControl::uncontrolled(),
                    )
                    .await;
                let mapped = match result {
                    Ok(ResolvedQueryOutcome::Read(handle)) => Ok(handle),
                    Ok(_) => panic!(
                        "a modifier-free Read query must resolve to ResolvedQueryOutcome::Read"
                    ),
                    Err(ServerQueryError::Read(e)) => Err(e),
                    Err(other) => panic!(
                        "a modifier-free Read query's error must be ServerQueryError::Read, got \
                         {other:?}"
                    ),
                };
                (mapped, lane_out)
            }
        }
    }

    /// Both
    /// production streaming-read routes — direct `execute_read` and `execute_query_controlled`'s
    /// modifier-free Read arm — still stream an ordinary successful read exactly as before, and each
    /// deterministically refuses admission at the real physical `spawn_blocking` boundary once a real
    /// `publish_draining` has sealed handoffs, returning the pre-existing `ServerReadError::
    /// AdmissionClosed`, emitting a real `HandoffRejected`, never `HandoffActivated`, and leaving every
    /// temporary read resource unwound. Ordering is race-free throughout: `CapLatch` arrival, the real
    /// `TestEvent` stream (never a poll/sleep), and thread joins.
    #[tokio::test(flavor = "current_thread")]
    async fn streaming_read_handoff_guards_both_production_routes() {
        for route in StreamRoute::ALL {
            // ---- Happy path: an ordinary streaming read still succeeds unchanged. ----
            let happy_path = tmp_path("q03_stream_handoff_happy");
            let _happy_guard = TempPath(happy_path.clone());
            let happy_db = TemporaryDatabase::create(&happy_path, |path| Database::create(path))
                .expect("create db");
            // The completion signal fires only AFTER the producer's own terminal publication AND its
            // own Reader registration share has dropped (S3f3, mirroring
            // `registration_outlives_work_until_completion`) — the deterministic boundary needed before
            // asserting the registry count below is race-free rather than vacuously passing ahead of
            // the producer's own remaining teardown.
            let (direct_done_tx, direct_done_rx) = std::sync::mpsc::channel::<()>();
            let mut happy_hook = TestHook::default();
            happy_hook.completed = Some(direct_done_tx);
            let happy_service = ExecutionService::start_with_test_hooks(
                happy_db.clone(),
                ServerConfig::default(),
                happy_hook,
                WriterHook::default(),
            )
            .expect("service starts");

            let (result, lane_out) = run_stream_route(route, &happy_service, "RETURN 1 AS n").await;
            let mut handle =
                result.expect("a normal streaming read still succeeds through the winning handoff");
            if matches!(route, StreamRoute::ControlledPlainRead) {
                assert_eq!(lane_out, Some("read"));
            }
            assert_eq!(handle.columns(), ["n".to_string()]);
            let batch = handle
                .next_resolved_batch()
                .await
                .expect("read batch")
                .expect("the single row batch");
            let rows = batch.rows();
            assert_eq!(rows.len(), 1, "a one-row fixture yields exactly one row");
            assert_eq!(rows[0].len(), 1, "RETURN 1 AS n yields exactly one column");
            match &rows[0][0] {
                ResultCell::Value(Value::Int(1)) => {}
                other => panic!("expected ResultCell::Value(Value::Int(1)), got {other:?}"),
            }
            let terminal = handle
                .next_resolved_batch()
                .await
                .expect("the stream terminal (Done)");
            assert!(
                terminal.is_none(),
                "a one-row fixture yields exactly one batch before Done"
            );
            direct_done_rx.recv_timeout(std::time::Duration::from_secs(10)).expect(
                "producer completion signal after terminal publication + task registration drop",
            );
            drop(batch);
            drop(handle);
            assert_eq!(
                happy_service.lifecycle.registered_work_count(WorkClass::Reader),
                0,
                "dropping the last retained owner releases the registration synchronously once the \
                 producer's own share is already gone"
            );
            let shutdown_happy_service = Arc::clone(&happy_service);
            let happy_shutdown_result = std::thread::scope(|scope| {
                scope
                    .spawn(move || shutdown_happy_service.shutdown())
                    .join()
            })
            .expect("the happy-path shutdown thread must not panic");
            assert_eq!(happy_shutdown_result, ShutdownResult::Stopped);

            // ---- Sealed path: a deterministic sealed loser, forced via a real publish_draining seal,
            // using the SAME `close_action_gate`/`ShutdownCoordinator::new_with_admission_test_hook`
            // mechanism `close_vs_register_outcome_table`'s own cells use, so this proof gets an
            // explicit `Draining` checkpoint, the real `HandoffRejected` core event, `ErrorCode::Busy`,
            // and full resource-baseline verification. ----
            let sealed_path = tmp_path("q03_stream_handoff_sealed");
            let _sealed_guard = TempPath(sealed_path.clone());
            let sealed_db = TemporaryDatabase::create(&sealed_path, |path| Database::create(path))
                .expect("create db");

            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
            let hold = Arc::new(CapLatch::new(arrived_tx));
            let mut read_hook = TestHook::default();
            read_hook.pre_stream_submission_hold = Some(Arc::clone(&hold));

            let close_action_gate = TestGate::new();
            let (event_tx, event_rx) = std::sync::mpsc::channel::<TestEvent>();
            let actions = actions_with_close_admission_gate(Arc::clone(&close_action_gate));
            let coordinator =
                ShutdownCoordinator::new_with_admission_test_hook(actions, event_tx, None, None);

            let sealed_service = ExecutionService::start_with_test_hooks_and_shutdown_coordinator(
                sealed_db.clone(),
                ServerConfig::default(),
                read_hook,
                WriterHook::default(),
                coordinator,
            )
            .expect("service starts");

            let baseline = Baseline::capture(&sealed_service);

            // `std::thread::scope` (mirrors `registration_wins_cell`/`closure_wins_cell`): the query
            // and shutdown threads are then structurally joined before this scope returns on EVERY
            // path, including a mid-assertion panic, instead of a raw `JoinHandle` being dropped
            // (detaching the thread, un-joined) mid-unwind. `_cleanup` lives INSIDE this closure so its
            // gate-opening `Drop` runs during the closure's own unwind, strictly BEFORE the scope's
            // internal join loop (which only runs once the closure has fully returned/unwound) —
            // declaring it outside would let the join loop block forever on a still-parked thread.
            std::thread::scope(|scope| {
                // Panic-safe cleanup: `CapLatch::open`/`TestGate::open` are idempotent, so a
                // redundant/early open on an unwind path is harmless, and a failed assertion below can
                // never strand the parked query or shutdown thread.
                struct SealedCleanup {
                    hold: Arc<CapLatch>,
                    close_action_gate: Arc<TestGate>,
                }
                impl Drop for SealedCleanup {
                    fn drop(&mut self) {
                        self.hold.open();
                        self.close_action_gate.open();
                    }
                }
                let _cleanup = SealedCleanup {
                    hold: Arc::clone(&hold),
                    close_action_gate: Arc::clone(&close_action_gate),
                };

                // Run the route on a dedicated OS thread with its own current-thread Tokio runtime, so
                // the real blocking `CapLatch::enter()` call inside `execute_read_parsed_impl` — which
                // runs directly in async code, immediately before `begin_submission`, by design —
                // never blocks this test's own runtime.
                let query_service = Arc::clone(&sealed_service);
                let query_thread = scope.spawn(move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("build a dedicated query runtime");
                    rt.block_on(run_stream_route(route, &query_service, "RETURN 2 AS n"))
                });

                arrived_rx
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .expect(
                    "the streaming call reaches the pre-submission hold before begin_submission",
                );

                let shutdown_sealed_service = Arc::clone(&sealed_service);
                let shutdown_thread = scope.spawn(move || shutdown_sealed_service.shutdown());

                // The action gate's arrival proves core `publish_draining` (the Q02 seal, then
                // `Draining` publication) already completed before this fixture's own `CloseAdmission`
                // action ran — `Lifecycle::run_shutdown`'s `CloseAdmission` arm runs
                // `publish_draining()` to full completion strictly before `run_action` for that step.
                close_action_gate.wait_until_arrived();
                assert_eq!(sealed_service.state(), ServiceState::Draining);

                hold.open();

                // Require the real core rejection event before joining — never a sleep/poll/inferred
                // silence — and confirm the handoff was never activated first.
                loop {
                    let event = event_rx
                        .recv_timeout(std::time::Duration::from_secs(10))
                        .expect(
                            "expected a real HandoffRejected event before the failsafe timeout",
                        );
                    assert!(
                        !matches!(event, TestEvent::HandoffActivated(_)),
                        "a sealed loser must never activate its handoff"
                    );
                    if matches!(event, TestEvent::HandoffRejected(_)) {
                        break;
                    }
                }

                let (result, lane_out) = query_thread.join().expect("query thread must not panic");
                if matches!(route, StreamRoute::ControlledPlainRead) {
                    assert_eq!(
                        lane_out,
                        Some("read"),
                        "lane is reported before the handoff is ever consulted"
                    );
                }
                let err = match result {
                    Err(e) => e,
                    Ok(_) => {
                        panic!(
                            "expected a sealed AdmissionClosed rejection, but the read succeeded"
                        )
                    }
                };
                assert!(matches!(err, ServerReadError::AdmissionClosed));
                assert_eq!(err.code(), ErrorCode::Busy);
                let retained = sealed_service.retained_query_handles_for_test();
                assert_eq!(retained.len(), 1);
                assert_eq!(
                    sealed_service.query_terminal_for_test(&retained[0]),
                    Some(QueryTerminalOutcome::Error(ErrorCode::Busy))
                );
                assert!(
                    sealed_service.expire_retained_query_for_test(&retained[0]),
                    "the sealed rejection's terminal entry remains explicitly expirable"
                );

                // Every temporary read resource (admission reservation, permit, registration) has
                // already unwound through its normal RAII owner: the baseline captured before the call
                // matches exactly, and the transient registration is gone.
                baseline.assert_unchanged(&sealed_service);
                assert_eq!(
                    sealed_service
                        .lifecycle
                        .registered_work_count(WorkClass::Reader),
                    0,
                    "the rejected entry's transient registration must already be gone"
                );

                close_action_gate.open();
                assert_eq!(
                    shutdown_thread
                        .join()
                        .expect("shutdown thread must not panic"),
                    ShutdownResult::Stopped
                );
            });
        }
    }

    /// Execute one real streaming route and consume every owned row before returning. The request
    /// construction block is intentionally complete before the server worker opens its product, so
    /// callers of this helper observe only owned batch values after the setup scope is gone.
    async fn scalar_rows_after_setup_scope(
        service: &ExecutionService,
        source: &str,
    ) -> (Vec<i64>, usize) {
        let (source, params) = {
            let source = source.to_owned();
            let params = HashMap::new();
            (source, params)
        };
        let mut handle = service
            .execute_read(source, params)
            .await
            .expect("the migrated server read succeeds after setup scope exits");
        assert_eq!(
            handle.columns().len(),
            1,
            "fixture selects one scalar column"
        );

        let mut values = Vec::new();
        let mut batches = 0;
        while let Some(batch) = handle
            .next_resolved_batch()
            .await
            .expect("the migrated server stream reaches a clean terminal")
        {
            batches += 1;
            for row in batch.rows() {
                assert_eq!(row.len(), 1, "fixture returns exactly one scalar per row");
                match &row[0] {
                    ResultCell::Value(Value::Int(value)) => values.push(*value),
                    other => panic!("expected ResultCell::Value(Value::Int(..)), got {other:?}"),
                }
            }
        }
        drop(handle);
        (values, batches)
    }

    /// Slice 3g criterion 2: durable point/topology/query data are built in a completed local
    /// setup scope, then the real bounded server workers independently open their explicit snapshot
    /// products. Point, topology, filtered-query, multi-batch streaming, and all three governed admin
    /// projections must preserve their results and leave no active or queued read after completion.
    /// Existing executor tests remain the terminal-path matrix for saturation, cancellation/disconnect,
    /// error/panic, and exact owner drop order; this test proves that matrix is exercised by the migrated
    /// product route rather than a bridge setup or borrowed caller state.
    #[tokio::test(flavor = "current_thread")]
    async fn product_worker_snapshot_handoff_survives_setup_scope() {
        const STREAM_ROWS: usize = 1_025;

        let (service, _temp_path_guard) = {
            let path = tmp_path("r3g_product_worker_snapshot_handoff");
            let temp_path_guard = TempPath(path.clone());
            let db = TemporaryDatabase::create(&path, |path| Database::create(path))
                .expect("create snapshot-handoff database");

            // This entire durable setup scope ends before `ExecutionService` starts any read. No
            // caller-local product or write view reaches the server worker.
            {
                let write = db.storage().begin_write().expect("begin seed write");
                let person = write
                    .intern_label("R3gPerson")
                    .expect("intern person label");
                let stream = write
                    .intern_label("R3gStream")
                    .expect("intern stream label");
                let name = write.intern_propkey("name").expect("intern name key");
                let age = write.intern_propkey("age").expect("intern age key");
                let ordinal = write.intern_propkey("ordinal").expect("intern ordinal key");
                let knows = write
                    .intern_reltype("R3gKnows")
                    .expect("intern relationship type");

                let person_props = |name_value: &str, age_value: i64| {
                    let mut props = PropMap::new();
                    props.insert(name, Value::Str(name_value.to_owned()));
                    props.insert(age, Value::Int(age_value));
                    props
                };
                let ada = write
                    .create_node(vec![person], person_props("Ada", 36))
                    .expect("create Ada");
                let grace = write
                    .create_node(vec![person], person_props("Grace", 45))
                    .expect("create Grace");
                write
                    .create_node(vec![person], person_props("Alan", 41))
                    .expect("create Alan");
                write
                    .create_edge(ada, grace, knows, PropMap::new())
                    .expect("create directed topology edge");

                for value in 0..STREAM_ROWS {
                    let mut props = PropMap::new();
                    props.insert(ordinal, Value::Int(value as i64));
                    write
                        .create_node(vec![stream], props)
                        .expect("create streaming fixture node");
                }
                write.commit().expect("commit completed setup scope");
            }

            // Capacity one forces the 1,025-row drive to coordinate its two real row batches through
            // the server's bounded channel; there is no special test executor or alternative drive.
            let config = ServerConfig {
                max_read_concurrency: 1,
                max_inflight_reads: 2,
                batch_channel_capacity: 1,
                ..ServerConfig::default()
            };
            let service =
                ExecutionService::start(db.clone(), config).expect("start service after setup");
            (service, temp_path_guard)
        };

        let (point, point_batches) = scalar_rows_after_setup_scope(
            &service,
            "MATCH (p:R3gPerson {name: 'Ada'}) RETURN p.age",
        )
        .await;
        assert_eq!(point, [36]);
        assert_eq!(point_batches, 1);
        assert_eq!(service.active_reads(), 0);
        assert_eq!(service.read_queue_depth(), 0);

        let (topology, topology_batches) = scalar_rows_after_setup_scope(
            &service,
            "MATCH (a:R3gPerson {name: 'Ada'})-[:R3gKnows]->(b:R3gPerson) RETURN b.age",
        )
        .await;
        assert_eq!(topology, [45]);
        assert_eq!(topology_batches, 1);
        assert_eq!(service.active_reads(), 0);
        assert_eq!(service.read_queue_depth(), 0);

        let (mut filtered, filtered_batches) = scalar_rows_after_setup_scope(
            &service,
            "MATCH (p:R3gPerson) WHERE p.age > 40 RETURN p.age",
        )
        .await;
        filtered.sort_unstable();
        assert_eq!(filtered, [41, 45]);
        assert_eq!(filtered_batches, 1);
        assert_eq!(service.active_reads(), 0);
        assert_eq!(service.read_queue_depth(), 0);

        let (mut streamed, streamed_batches) =
            scalar_rows_after_setup_scope(&service, "MATCH (p:R3gStream) RETURN p.ordinal").await;
        streamed.sort_unstable();
        assert_eq!(streamed, (0..STREAM_ROWS as i64).collect::<Vec<_>>());
        assert_eq!(
            streamed_batches, 2,
            "1,025 rows cross the 1,024-row server chunk cap"
        );
        assert_eq!(service.active_reads(), 0);
        assert_eq!(service.read_queue_depth(), 0);

        let index_job = service
            .index_job(u32::MAX)
            .await
            .expect("missing job projection succeeds");
        assert!(index_job.value().is_none());
        drop(index_job);
        assert_eq!(service.active_reads(), 0);
        assert_eq!(service.read_queue_depth(), 0);

        let indexes = service
            .list_indexes()
            .await
            .expect("empty index projection succeeds");
        assert!(indexes.value().is_empty());
        drop(indexes);
        assert_eq!(service.active_reads(), 0);
        assert_eq!(service.read_queue_depth(), 0);

        let schema = service.schema().await.expect("schema projection succeeds");
        assert_eq!(schema.value().labels, ["R3gPerson", "R3gStream"]);
        assert_eq!(schema.value().relationship_types, ["R3gKnows"]);
        assert_eq!(schema.value().property_keys, ["name", "age", "ordinal"]);
        drop(schema);
        assert_eq!(service.active_reads(), 0);
        assert_eq!(service.read_queue_depth(), 0);

        assert_eq!(service.shutdown(), ShutdownResult::Stopped);
    }

    // ---- 20.3-Q04: read-class dispatch submission handoff -------------------------------------------

    /// The sole production Read-class
    /// modifier route
    /// (`execute_query_controlled`'s `(Read, true)` arm) still resolves its existing concrete plan
    /// unchanged, and deterministically refuses admission at the real physical `spawn_blocking`
    /// boundary once a real `publish_draining` has sealed handoffs, returning the pre-existing
    /// `ServerQueryError::Read(ServerReadError::AdmissionClosed)`, emitting a real `HandoffRejected`,
    /// never `HandoffActivated`, and never reaching the post-submission dispatch drive. Ordering is
    /// race-free throughout: `CapLatch` arrival, the real `TestEvent` stream, and panic-safe scoped
    /// joins.
    #[tokio::test(flavor = "current_thread")]
    async fn dispatch_read_handoff_guards_production_route() {
        // ---- Happy path: an ordinary read-class dispatch still resolves its exact plan unchanged. ----
        let happy_path = tmp_path("q04_dispatch_handoff_happy");
        let _happy_guard = TempPath(happy_path.clone());
        let happy_db = TemporaryDatabase::create(&happy_path, |path| Database::create(path))
            .expect("create db");
        let (happy_done_tx, happy_done_rx) = std::sync::mpsc::channel::<()>();
        let mut happy_hook = TestHook::default();
        happy_hook.dispatch_completed = Some(happy_done_tx);
        let happy_service = ExecutionService::start_with_test_hooks(
            happy_db.clone(),
            ServerConfig::default(),
            happy_hook,
            WriterHook::default(),
        )
        .expect("service starts");

        let mut happy_lane_out: Option<&'static str> = None;
        let happy_result = happy_service
            .execute_query_controlled(
                QueryMode::Read,
                "EXPLAIN RETURN 1 AS n".to_string(),
                HashMap::new(),
                None,
                &mut happy_lane_out,
                ExecutionControl::uncontrolled(),
            )
            .await
            .expect("a normal read-class dispatch still succeeds through the winning handoff");
        assert_eq!(happy_lane_out, Some("read"));
        let resolved = match happy_result {
            ResolvedQueryOutcome::Write(resolved) => resolved,
            ResolvedQueryOutcome::Read(_) => {
                panic!("a modifier query must resolve to ResolvedQueryOutcome::Write")
            }
        };
        let plan = match resolved.outcome {
            StatementOutcome::Plan { plan } => plan,
            _ => panic!("EXPLAIN must resolve to StatementOutcome::Plan"),
        };
        assert_eq!(
            plan.segments.len(),
            1,
            "EXPLAIN produces exactly one plan segment"
        );
        assert_eq!(
            plan.segments[0],
            PublicPlanNode {
                id: 0,
                name: "Projection".to_string(),
                args: vec![
                    PublicPlanArg {
                        name: "distinct".to_string(),
                        value: "false".to_string(),
                    },
                    PublicPlanArg {
                        name: "items".to_string(),
                        value: "[ReturnItem { expr: Expr { kind: Literal(Int(1)), span: Span \
                                 { start: 15, end: 16 } }, alias: Some(\"n\"), span: Span { start: \
                                 15, end: 21 } }]"
                            .to_string(),
                    },
                ],
                children: vec![PublicPlanNode {
                    id: 1,
                    name: "Unit".to_string(),
                    args: vec![],
                    children: vec![],
                    profile: None,
                }],
                profile: None,
            },
            "EXPLAIN RETURN 1 AS n must resolve to this exact, unprofiled Projection-over-Unit plan"
        );
        happy_done_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect(
                "dispatch completion signal after terminal publication + task registration drop",
            );
        assert_eq!(
            happy_service
                .lifecycle
                .registered_work_count(WorkClass::Reader),
            0,
            "the dispatch closure's own registration drop is the sole owner for this family"
        );
        assert_eq!(
            happy_service
                .lifecycle
                .registered_work_count(WorkClass::Writer),
            0
        );
        let shutdown_happy_service = Arc::clone(&happy_service);
        let happy_shutdown_result = std::thread::scope(|scope| {
            scope
                .spawn(move || shutdown_happy_service.shutdown())
                .join()
        })
        .expect("the happy-path shutdown thread must not panic");
        assert_eq!(happy_shutdown_result, ShutdownResult::Stopped);

        // ---- Sealed path: a deterministic sealed loser, forced via a real publish_draining seal,
        // using the SAME `close_action_gate`/`ShutdownCoordinator::new_with_admission_test_hook`
        // mechanism `close_vs_register_outcome_table`'s own cells and Q03's final sealed-path test use.
        // ----
        let sealed_path = tmp_path("q04_dispatch_handoff_sealed");
        let _sealed_guard = TempPath(sealed_path.clone());
        let sealed_db = TemporaryDatabase::create(&sealed_path, |path| Database::create(path))
            .expect("create db");

        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let hold = Arc::new(CapLatch::new(arrived_tx));
        let (drive_arrived_tx, drive_arrived_rx) = std::sync::mpsc::channel::<()>();
        let drive_hold = Arc::new(CapLatch::new(drive_arrived_tx));
        // Pre-open the drive hold: if a rare submission win reaches it, the closure must run to
        // completion (never park), so this fixture's own cleanup never needs to touch it.
        drive_hold.open();
        let mut read_hook = TestHook::default();
        read_hook.pre_dispatch_submission_hold = Some(Arc::clone(&hold));
        read_hook.dispatch_drive_hold = Some(Arc::clone(&drive_hold));

        let close_action_gate = TestGate::new();
        let (event_tx, event_rx) = std::sync::mpsc::channel::<TestEvent>();
        let actions = actions_with_close_admission_gate(Arc::clone(&close_action_gate));
        let coordinator =
            ShutdownCoordinator::new_with_admission_test_hook(actions, event_tx, None, None);

        let sealed_service = ExecutionService::start_with_test_hooks_and_shutdown_coordinator(
            sealed_db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
            coordinator,
        )
        .expect("service starts");

        let baseline = Baseline::capture(&sealed_service);

        // `std::thread::scope` (mirrors Q03's own final, code-reviewed sealed-path shape): the query
        // and shutdown threads are structurally joined before this scope returns on EVERY path,
        // including a mid-assertion panic, instead of a raw `JoinHandle` being dropped (detaching the
        // thread, un-joined) mid-unwind.
        std::thread::scope(|scope| {
            struct SealedCleanup {
                hold: Arc<CapLatch>,
                close_action_gate: Arc<TestGate>,
            }
            impl Drop for SealedCleanup {
                fn drop(&mut self) {
                    self.hold.open();
                    self.close_action_gate.open();
                }
            }
            let _cleanup = SealedCleanup {
                hold: Arc::clone(&hold),
                close_action_gate: Arc::clone(&close_action_gate),
            };

            // Run the dispatch call on a dedicated OS thread with its own current-thread Tokio
            // runtime, so the real blocking `CapLatch::enter()` call inside
            // `execute_dispatch_read_parsed_impl` — which runs directly in async code, immediately
            // before `begin_submission`, by design — never blocks this test's own runtime.
            let query_service = Arc::clone(&sealed_service);
            let query_thread = scope.spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("build a dedicated query runtime");
                let mut lane_out: Option<&'static str> = None;
                let result = rt.block_on(query_service.execute_query_controlled(
                    QueryMode::Read,
                    "EXPLAIN RETURN 2 AS n".to_string(),
                    HashMap::new(),
                    None,
                    &mut lane_out,
                    ExecutionControl::uncontrolled(),
                ));
                (result, lane_out)
            });

            arrived_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .expect(
                    "the dispatch call reaches the pre-submission hold before begin_submission",
                );

            let shutdown_sealed_service = Arc::clone(&sealed_service);
            let shutdown_thread = scope.spawn(move || shutdown_sealed_service.shutdown());

            close_action_gate.wait_until_arrived();
            assert_eq!(sealed_service.state(), ServiceState::Draining);

            hold.open();

            loop {
                let event = event_rx
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .expect("expected a real HandoffRejected event before the failsafe timeout");
                assert!(
                    !matches!(event, TestEvent::HandoffActivated(_)),
                    "a sealed loser must never activate its handoff"
                );
                if matches!(event, TestEvent::HandoffRejected(_)) {
                    break;
                }
            }

            let (result, lane_out) = query_thread.join().expect("query thread must not panic");
            assert_eq!(
                lane_out,
                Some("read"),
                "lane is reported before the handoff is ever consulted"
            );
            let err = match result {
                Err(ServerQueryError::Read(e)) => e,
                Ok(_) => {
                    panic!("expected a sealed AdmissionClosed rejection, but the query succeeded")
                }
                Err(other) => {
                    panic!("expected ServerQueryError::Read, got a different error: {other:?}")
                }
            };
            assert!(matches!(err, ServerReadError::AdmissionClosed));
            assert_eq!(err.code(), ErrorCode::Busy);
            let retained = sealed_service.retained_query_handles_for_test();
            assert_eq!(retained.len(), 1);
            assert_eq!(
                sealed_service.query_terminal_for_test(&retained[0]),
                Some(QueryTerminalOutcome::Error(ErrorCode::Busy))
            );
            assert!(
                sealed_service.expire_retained_query_for_test(&retained[0]),
                "the sealed rejection's terminal entry remains explicitly expirable"
            );

            assert!(
                drive_arrived_rx.try_recv().is_err(),
                "a sealed loser must never reach the post-submission dispatch drive"
            );
            baseline.assert_unchanged(&sealed_service);
            assert_eq!(
                sealed_service
                    .lifecycle
                    .registered_work_count(WorkClass::Reader),
                0,
                "the rejected entry's transient registration must already be gone"
            );
            assert_eq!(
                sealed_service
                    .lifecycle
                    .registered_work_count(WorkClass::Writer),
                0
            );

            close_action_gate.open();
            assert_eq!(
                shutdown_thread
                    .join()
                    .expect("shutdown thread must not panic"),
                ShutdownResult::Stopped
            );
        });
    }

    // ---- 20.3-Q05: admin-projection submission handoff ----------------------------------------------

    /// Which production admin route a `admin_projection_handoff_guards_all_production_routes`
    /// sub-case exercises: all three converge on the SAME
    /// generic registered admin entry (`execute_admin_read_registered`) and the SAME physical
    /// `spawn_blocking` boundary, so covering all three — not just one — is required to show that every
    /// production admin entry is exercised.
    #[derive(Clone, Copy)]
    enum AdminRoute {
        Job,
        Indexes,
        Schema,
    }

    impl AdminRoute {
        const ALL: [AdminRoute; 3] = [AdminRoute::Job, AdminRoute::Indexes, AdminRoute::Schema];
    }

    /// A normalizing result enum whose three variants retain each route's own real, distinct
    /// `AdminRead<T>` type — mirroring `CaseRunResult`'s own established "an internal test enum may
    /// erase differing successful result types" convention.
    enum AdminRouteResult {
        Job(Result<AdminRead<Option<IndexJobView>>, ServerAdminError>),
        Indexes(Result<AdminRead<Vec<IndexDescriptorView>>, ServerAdminError>),
        Schema(Result<AdminRead<SchemaView>, ServerAdminError>),
    }

    async fn run_admin_route(route: AdminRoute, service: &ExecutionService) -> AdminRouteResult {
        match route {
            AdminRoute::Job => AdminRouteResult::Job(service.index_job(u32::MAX).await),
            AdminRoute::Indexes => AdminRouteResult::Indexes(service.list_indexes().await),
            AdminRoute::Schema => AdminRouteResult::Schema(service.schema().await),
        }
    }

    /// Each of
    /// the three production admin entries — `index_job`, `list_indexes`, `schema` — still returns its
    /// actual governed projection value unchanged, positively invokes its generic projection exactly
    /// once, and keeps the travelling `AdminRead` as the Reader class's sole owner after task
    /// completion; each also deterministically refuses admission at the real physical `spawn_blocking`
    /// boundary once a real `publish_draining` has sealed handoffs, returning the pre-existing
    /// `ServerAdminError::Admission`, emitting a real `HandoffRejected`, never `HandoffActivated`, never
    /// reaching the post-submission admin drive, and never invoking its generic projection. Ordering is
    /// race-free throughout: `CapLatch` arrival, the real `TestEvent` stream, the invocation counter,
    /// and panic-safe scoped joins.
    #[tokio::test(flavor = "current_thread")]
    async fn admin_projection_handoff_guards_all_production_routes() {
        // ---- Happy path: all three admin routes still return their real governed value unchanged. ----
        let happy_path = tmp_path("q05_admin_handoff_happy");
        let _happy_guard = TempPath(happy_path.clone());
        let happy_db = TemporaryDatabase::create(&happy_path, |path| Database::create(path))
            .expect("create db");
        let invocations = Arc::new(AtomicUsize::new(0));
        let (happy_done_tx, happy_done_rx) = std::sync::mpsc::channel::<()>();
        let mut happy_hook = TestHook::default();
        happy_hook.admin_projection_invocations = Some(Arc::clone(&invocations));
        happy_hook.admin_completed = Some(happy_done_tx);
        let happy_service = ExecutionService::start_with_test_hooks(
            happy_db.clone(),
            ServerConfig::default(),
            happy_hook,
            WriterHook::default(),
        )
        .expect("service starts");

        for route in AdminRoute::ALL {
            let before = invocations.load(Ordering::SeqCst);
            let result = run_admin_route(route, &happy_service).await;
            assert_eq!(
                invocations.load(Ordering::SeqCst),
                before + 1,
                "exactly one real projection invocation per route"
            );
            happy_done_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .expect(
                    "admin completion signal after terminal publication + task registration drop",
                );
            assert_eq!(
                happy_service
                    .lifecycle
                    .registered_work_count(WorkClass::Reader),
                1,
                "the travelling AdminRead keeps the Reader class registered after task completion"
            );
            assert_eq!(
                happy_service
                    .lifecycle
                    .registered_work_count(WorkClass::Writer),
                0
            );
            match result {
                AdminRouteResult::Job(result) => {
                    let admin =
                        result.expect("index_job still succeeds through the winning handoff");
                    assert!(
                        admin.value().is_none(),
                        "a nonexistent job id resolves to None"
                    );
                    drop(admin);
                }
                AdminRouteResult::Indexes(result) => {
                    let admin =
                        result.expect("list_indexes still succeeds through the winning handoff");
                    assert!(
                        admin.value().is_empty(),
                        "a fresh database has no index definitions"
                    );
                    drop(admin);
                }
                AdminRouteResult::Schema(result) => {
                    let admin = result.expect("schema still succeeds through the winning handoff");
                    let schema = admin.value();
                    assert!(schema.labels.is_empty());
                    assert!(schema.relationship_types.is_empty());
                    assert!(schema.property_keys.is_empty());
                    drop(admin);
                }
            }
            assert_eq!(
                happy_service
                    .lifecycle
                    .registered_work_count(WorkClass::Reader),
                0,
                "dropping the last retained AdminRead releases the registration synchronously"
            );
            assert_eq!(
                happy_service
                    .lifecycle
                    .registered_work_count(WorkClass::Writer),
                0
            );
        }
        let shutdown_happy_service = Arc::clone(&happy_service);
        let happy_shutdown_result = std::thread::scope(|scope| {
            scope
                .spawn(move || shutdown_happy_service.shutdown())
                .join()
        })
        .expect("the happy-path shutdown thread must not panic");
        assert_eq!(happy_shutdown_result, ShutdownResult::Stopped);

        // ---- Sealed path: a deterministic sealed loser, forced via a real publish_draining seal, for
        // EACH of the three routes (sealing is monotonic, so each gets its own fresh database/service/
        // coordinator while remaining in this same Rust test). ----
        for route in AdminRoute::ALL {
            let sealed_path = tmp_path("q05_admin_handoff_sealed");
            let _sealed_guard = TempPath(sealed_path.clone());
            let sealed_db = TemporaryDatabase::create(&sealed_path, |path| Database::create(path))
                .expect("create db");

            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
            let hold = Arc::new(CapLatch::new(arrived_tx));
            let (drive_arrived_tx, drive_arrived_rx) = std::sync::mpsc::channel::<()>();
            let drive_hold = Arc::new(CapLatch::new(drive_arrived_tx));
            // Pre-open the drive hold: if a rare submission win reaches it, the closure must run to
            // completion (never park), so this fixture's own cleanup never needs to touch it.
            drive_hold.open();
            let sealed_invocations = Arc::new(AtomicUsize::new(0));
            let mut read_hook = TestHook::default();
            read_hook.pre_admin_submission_hold = Some(Arc::clone(&hold));
            read_hook.admin_drive_hold = Some(Arc::clone(&drive_hold));
            read_hook.admin_projection_invocations = Some(Arc::clone(&sealed_invocations));

            let close_action_gate = TestGate::new();
            let (event_tx, event_rx) = std::sync::mpsc::channel::<TestEvent>();
            let actions = actions_with_close_admission_gate(Arc::clone(&close_action_gate));
            let coordinator =
                ShutdownCoordinator::new_with_admission_test_hook(actions, event_tx, None, None);

            let sealed_service = ExecutionService::start_with_test_hooks_and_shutdown_coordinator(
                sealed_db.clone(),
                ServerConfig::default(),
                read_hook,
                WriterHook::default(),
                coordinator,
            )
            .expect("service starts");

            let baseline = Baseline::capture(&sealed_service);

            // `std::thread::scope` (mirrors Q03/Q04's own final, code-reviewed sealed-path shape): the
            // query and shutdown threads are structurally joined before this scope returns on EVERY
            // path, including a mid-assertion panic, instead of a raw `JoinHandle` being dropped
            // (detaching the thread, un-joined) mid-unwind.
            std::thread::scope(|scope| {
                struct SealedCleanup {
                    hold: Arc<CapLatch>,
                    close_action_gate: Arc<TestGate>,
                }
                impl Drop for SealedCleanup {
                    fn drop(&mut self) {
                        self.hold.open();
                        self.close_action_gate.open();
                    }
                }
                let _cleanup = SealedCleanup {
                    hold: Arc::clone(&hold),
                    close_action_gate: Arc::clone(&close_action_gate),
                };

                // Run the admin call on a dedicated OS thread with its own current-thread Tokio
                // runtime, so the real blocking `CapLatch::enter()` call inside
                // `execute_admin_read_impl` — which runs directly in async code, immediately before
                // `begin_submission`, by design — never blocks this test's own runtime.
                let query_service = Arc::clone(&sealed_service);
                let query_thread = scope.spawn(move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("build a dedicated query runtime");
                    rt.block_on(run_admin_route(route, &query_service))
                });

                arrived_rx
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .expect(
                        "the admin call reaches the pre-submission hold before begin_submission",
                    );

                let shutdown_sealed_service = Arc::clone(&sealed_service);
                let shutdown_thread = scope.spawn(move || shutdown_sealed_service.shutdown());

                close_action_gate.wait_until_arrived();
                assert_eq!(sealed_service.state(), ServiceState::Draining);

                hold.open();

                loop {
                    let event = event_rx
                        .recv_timeout(std::time::Duration::from_secs(10))
                        .expect(
                            "expected a real HandoffRejected event before the failsafe timeout",
                        );
                    assert!(
                        !matches!(event, TestEvent::HandoffActivated(_)),
                        "a sealed loser must never activate its handoff"
                    );
                    if matches!(event, TestEvent::HandoffRejected(_)) {
                        break;
                    }
                }

                let result = query_thread.join().expect("query thread must not panic");
                let err = match result {
                    AdminRouteResult::Job(Err(e)) => e,
                    AdminRouteResult::Indexes(Err(e)) => e,
                    AdminRouteResult::Schema(Err(e)) => e,
                    _ => panic!(
                        "expected a sealed Admission rejection, but the admin call succeeded"
                    ),
                };
                assert!(matches!(err, ServerAdminError::Admission));
                assert_eq!(err.code(), ErrorCode::Busy);

                assert!(
                    drive_arrived_rx.try_recv().is_err(),
                    "a sealed loser must never reach the post-submission admin drive"
                );
                assert_eq!(
                    sealed_invocations.load(Ordering::SeqCst),
                    0,
                    "a sealed loser must never invoke its generic projection"
                );
                baseline.assert_unchanged(&sealed_service);
                assert_eq!(
                    sealed_service
                        .lifecycle
                        .registered_work_count(WorkClass::Reader),
                    0,
                    "the rejected entry's transient registration must already be gone"
                );
                assert_eq!(
                    sealed_service
                        .lifecycle
                        .registered_work_count(WorkClass::Writer),
                    0
                );

                close_action_gate.open();
                assert_eq!(
                    shutdown_thread
                        .join()
                        .expect("shutdown thread must not panic"),
                    ShutdownResult::Stopped
                );
            });
        }
    }

    // ---- 20.3-Q06: writer-job submission handoff --------------------------------------------------

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum WriterRoute {
        DirectPlain,
        ControlledPlain,
        ControlledProfile,
        ControlledDdl,
    }

    impl WriterRoute {
        const ALL: [WriterRoute; 4] = [
            WriterRoute::DirectPlain,
            WriterRoute::ControlledPlain,
            WriterRoute::ControlledProfile,
            WriterRoute::ControlledDdl,
        ];

        fn source(self) -> &'static str {
            match self {
                WriterRoute::DirectPlain => "CREATE (:Q06Direct)",
                WriterRoute::ControlledPlain => "CREATE (:Q06Controlled)",
                WriterRoute::ControlledProfile => "PROFILE CREATE (:Q06Profile)",
                WriterRoute::ControlledDdl => "CREATE INDEX ON :Q06Direct(name)",
            }
        }

        fn expected_nodes(self) -> u64 {
            match self {
                WriterRoute::DirectPlain => 1,
                WriterRoute::ControlledPlain => 2,
                WriterRoute::ControlledProfile | WriterRoute::ControlledDdl => 3,
            }
        }
    }

    enum WriterRouteResult {
        Direct(Result<StatementOutcome, ServerWriteError>),
        Controlled(
            Result<ResolvedQueryOutcome, ServerQueryError>,
            Option<&'static str>,
        ),
    }

    async fn run_writer_route(route: WriterRoute, service: &ExecutionService) -> WriterRouteResult {
        if route == WriterRoute::DirectPlain {
            return WriterRouteResult::Direct(
                service
                    .execute_write(route.source().to_string(), HashMap::new())
                    .await,
            );
        }
        let mut lane_out: Option<&'static str> = None;
        let result = service
            .execute_query_controlled(
                QueryMode::Auto,
                route.source().to_string(),
                HashMap::new(),
                None,
                &mut lane_out,
                ExecutionControl::uncontrolled(),
            )
            .await;
        WriterRouteResult::Controlled(result, lane_out)
    }

    fn assert_writer_route_happy(route: WriterRoute, result: WriterRouteResult) {
        let outcome = match result {
            WriterRouteResult::Direct(result) => {
                assert_eq!(route, WriterRoute::DirectPlain);
                result.expect("the direct plain write succeeds")
            }
            WriterRouteResult::Controlled(result, lane_out) => {
                assert_ne!(route, WriterRoute::DirectPlain);
                assert_eq!(lane_out, Some("write"));
                match result.expect("the controlled Writer route succeeds") {
                    ResolvedQueryOutcome::Write(resolved) => resolved.outcome,
                    ResolvedQueryOutcome::Read(_) => {
                        panic!("the route must resolve on the Writer lane")
                    }
                }
            }
        };
        let expected = match route {
            WriterRoute::DirectPlain | WriterRoute::ControlledPlain => {
                matches!(&outcome, StatementOutcome::Write { .. })
            }
            WriterRoute::ControlledProfile => {
                matches!(&outcome, StatementOutcome::Plan { .. })
            }
            WriterRoute::ControlledDdl => matches!(
                &outcome,
                StatementOutcome::Ddl {
                    state: grax_core::IndexJobState::Building,
                    ..
                }
            ),
        };
        assert!(
            expected,
            "{route:?} returned the wrong outcome: {outcome:?}"
        );
    }

    fn assert_writer_route_sealed(route: WriterRoute, result: WriterRouteResult) {
        match result {
            WriterRouteResult::Direct(result) => {
                assert_eq!(route, WriterRoute::DirectPlain);
                let err = result.expect_err("a sealed direct Writer route must be rejected");
                assert!(matches!(err, ServerWriteError::AdmissionClosed));
                assert_eq!(err.code(), ErrorCode::Busy);
            }
            WriterRouteResult::Controlled(result, lane_out) => {
                assert_ne!(route, WriterRoute::DirectPlain);
                let err = match result {
                    Ok(_) => panic!("a sealed controlled Writer route must be rejected"),
                    Err(err) => err,
                };
                let code = err.code();
                assert!(matches!(
                    err,
                    ServerQueryError::Write(ServerWriteError::AdmissionClosed)
                ));
                assert_eq!(code, ErrorCode::Busy);
                assert_eq!(lane_out, Some("write"));
            }
        }
    }

    /// All production Writer route shapes still return their concrete outcomes and invoke
    /// the shared `try_send` once; after a real handoff seal each returns Busy without invoking it.
    #[tokio::test(flavor = "current_thread")]
    async fn writer_handoff_guards_all_production_job_routes() {
        let happy_path = tmp_path("q06_writer_handoff_happy");
        let _happy_guard = TempPath(happy_path.clone());
        let happy_db = TemporaryDatabase::create(&happy_path, |path| Database::create(path))
            .expect("create db");
        let happy_invocations = Arc::new(AtomicUsize::new(0));
        let (happy_done_tx, happy_done_rx) = std::sync::mpsc::channel::<()>();
        let happy_service = ExecutionService::start_with_test_hooks(
            happy_db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook {
                try_send_invocations: Some(Arc::clone(&happy_invocations)),
                completed: Some(happy_done_tx),
                ..WriterHook::default()
            },
        )
        .expect("service starts");

        for route in WriterRoute::ALL {
            let before = happy_invocations.load(Ordering::SeqCst);
            let result = run_writer_route(route, &happy_service).await;
            assert_eq!(happy_invocations.load(Ordering::SeqCst), before + 1);
            assert_writer_route_happy(route, result);
            happy_done_rx
                .recv_timeout(S3H_FAILSAFE)
                .expect("writer completion after terminal publication and registration drop");
            assert_eq!(
                (
                    happy_service
                        .lifecycle
                        .registered_work_count(WorkClass::Writer),
                    happy_service
                        .lifecycle
                        .registered_work_count(WorkClass::Reader),
                ),
                (0, 0)
            );
            assert_eq!(
                happy_db.storage().node_count().expect("node count"),
                route.expected_nodes(),
                "{route:?} durable node count"
            );
        }
        let shutdown_service = Arc::clone(&happy_service);
        assert_eq!(
            std::thread::scope(|scope| scope.spawn(move || shutdown_service.shutdown()).join())
                .expect("happy-path shutdown must not panic"),
            ShutdownResult::Stopped
        );

        // Sealing is monotonic, so each deterministic loser uses a fresh service/coordinator.
        for route in WriterRoute::ALL {
            let path = tmp_path("q06_writer_handoff_sealed");
            let _guard = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            let (pre_tx, pre_rx) = std::sync::mpsc::channel::<()>();
            let pre_hold = Arc::new(Latch::new(pre_tx));
            let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
            let entry = Arc::new(Latch::new(entry_tx));
            entry.open();
            let start_log = Arc::new(std::sync::Mutex::new(Vec::new()));
            let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
            let invocations = Arc::new(AtomicUsize::new(0));
            let close_gate = TestGate::new();
            let (event_tx, event_rx) = std::sync::mpsc::channel::<TestEvent>();
            let coordinator = ShutdownCoordinator::new_with_admission_test_hook(
                actions_with_close_admission_gate(Arc::clone(&close_gate)),
                event_tx,
                None,
                None,
            );
            let service = ExecutionService::start_with_test_hooks_and_shutdown_coordinator(
                db.clone(),
                ServerConfig::default(),
                TestHook::default(),
                WriterHook {
                    pre_submission_hold: Some(Arc::clone(&pre_hold)),
                    try_send_invocations: Some(Arc::clone(&invocations)),
                    start_log: Some(Arc::clone(&start_log)),
                    entry_latch: Some(Arc::clone(&entry)),
                    completed: Some(done_tx),
                    ..WriterHook::default()
                },
                coordinator,
            )
            .expect("service starts");
            let baseline = Baseline::capture(&service);
            let invocation_snapshot = invocations.load(Ordering::SeqCst);

            std::thread::scope(|scope| {
                struct SealedCleanup {
                    pre: Arc<Latch>,
                    entry: Arc<Latch>,
                    close: Arc<TestGate>,
                }
                impl Drop for SealedCleanup {
                    fn drop(&mut self) {
                        self.pre.open();
                        self.entry.open();
                        self.close.open();
                    }
                }
                let _cleanup = SealedCleanup {
                    pre: Arc::clone(&pre_hold),
                    entry: Arc::clone(&entry),
                    close: Arc::clone(&close_gate),
                };

                let route_service = Arc::clone(&service);
                let route_thread = scope.spawn(move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("build Writer-route runtime");
                    rt.block_on(run_writer_route(route, &route_service))
                });
                pre_rx
                    .recv_timeout(S3H_FAILSAFE)
                    .expect("route reaches the pre-submission hold");
                let shutdown_service = Arc::clone(&service);
                let shutdown_thread = scope.spawn(move || shutdown_service.shutdown());
                close_gate.wait_until_arrived();
                assert_eq!(service.state(), ServiceState::Draining);
                pre_hold.open();

                loop {
                    let event = event_rx
                        .recv_timeout(S3H_FAILSAFE)
                        .expect("expected HandoffRejected");
                    assert!(!matches!(event, TestEvent::HandoffActivated(_)));
                    if matches!(event, TestEvent::HandoffRejected(_)) {
                        break;
                    }
                }
                let result = route_thread.join().expect("Writer route must not panic");
                assert_writer_route_sealed(route, result);
                assert_eq!(invocations.load(Ordering::SeqCst), invocation_snapshot);
                assert!(entry_rx.try_recv().is_err());
                assert!(start_log.lock().unwrap().is_empty());
                assert!(done_rx.try_recv().is_err());
                baseline.assert_unchanged(&service);
                assert_eq!(
                    (
                        service.lifecycle.registered_work_count(WorkClass::Writer),
                        service.lifecycle.registered_work_count(WorkClass::Reader),
                    ),
                    (0, 0)
                );
                close_gate.open();
                assert_eq!(
                    shutdown_thread.join().expect("shutdown must not panic"),
                    ShutdownResult::Stopped
                );
            });
        }
    }

    // ---- 20.3-Q17: queued-writer cancellation races Q16a's real production frontier ----------------

    /// A real queued writer cancellation
    /// and the sole writer's real physical dequeue share one Q16a arbiter and one payload. Four isolated
    /// sub-scenarios (fresh service/database each) prove: (A) a live-receiver queue-control win releases
    /// promptly and the later physical dequeue is a genuine storage-free no-op; (B) a too-late
    /// cancellation loses to a real dequeue and the writer's unchanged behavior proceeds with the intact
    /// payload; (C) a token cancelled strictly after the service's own pre-resource checkpoint fires
    /// `CancellationToken::register`'s real immediate-fire branch inline; (D) a dropped response
    /// receiver still lets the queue-control winner release the payload/registration exactly once.
    #[tokio::test(flavor = "current_thread")]
    async fn queued_writer_cancel_releases_promptly_and_late_dequeue_is_noop() {
        // Panic-safe idempotent opener (S3s discipline): declared immediately after constructing a
        // `Latch` — but only AFTER the owning `service` is also already constructed, so that on an
        // unwind this guard drops (opening the latch) BEFORE `service`'s own drop tries to
        // `close()`/join the still-parked writer thread — and held until the end of its scenario block.
        struct LatchRelease(Arc<Latch>);
        impl Drop for LatchRelease {
            fn drop(&mut self) {
                self.0.open();
            }
        }
        // The `TestGate` counterpart (Scenario D only): opening is idempotent, so this may be
        // constructed more than once per scenario (an outer, whole-scenario-lived guard AND a
        // tightly-scoped inner one) without any double-open hazard.
        struct GateRelease(Arc<TestGate>);
        impl Drop for GateRelease {
            fn drop(&mut self) {
                self.0.open();
            }
        }

        // ---- Scenario A: queue control wins while the target is physically queued -----------------
        {
            let path = tmp_path("q17_scenario_a");
            let _guard = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
            let entry_latch = Arc::new(Latch::new(arrived_tx));
            let start_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
            let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();

            let service = ExecutionService::start_with_test_hooks(
                db.clone(),
                ServerConfig::default(),
                TestHook::default(),
                WriterHook {
                    entry_latch: Some(Arc::clone(&entry_latch)),
                    start_log: Some(Arc::clone(&start_log)),
                    completed: Some(completed_tx),
                    ..WriterHook::default()
                },
            )
            .expect("service starts");
            // Declared AFTER `service` (S3s discipline): local variables drop in REVERSE declaration
            // order, so on an unwind this guard drops BEFORE `service`, opening the latch and letting
            // the parked writer thread proceed before `service`'s own `Arc`/`WriterLaneInner` drop can
            // synchronously `close()`/join that same thread — declaring it any earlier would risk that
            // join deadlocking on a latch nothing has opened yet.
            let _entry_release_guard = LatchRelease(Arc::clone(&entry_latch));

            // 1. Submit a sentinel and let it dequeue/park, occupying the writer thread so the target
            //    stays physically queued behind it.
            let mut sentinel_fut = Box::pin(
                service.execute_write("CREATE (:Q17SentinelA)".to_string(), HashMap::new()),
            );
            assert!(
                poll_once(&mut sentinel_fut).is_pending(),
                "one poll must enqueue and dequeue the sentinel onto the writer thread"
            );
            arrived_rx
                .recv_timeout(S3H_FAILSAFE)
                .expect("sentinel entry latch arrival");
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                1
            );
            assert_eq!(service.active_writes(), 1);

            // 2. Submit the target through the controlled production route with a caller-retained
            //    token; poll once so its real `try_send` succeeds and its callback/subscription arms.
            let target_cancel = CancellationToken::new();
            let mut lane_out: Option<&'static str> = None;
            let mut target_fut = Box::pin(service.execute_query_controlled(
                QueryMode::Write,
                "CREATE (:Q17TargetA)".to_string(),
                HashMap::new(),
                None,
                &mut lane_out,
                ExecutionControl::new(target_cancel.clone(), None),
            ));
            assert!(
                poll_once(&mut target_fut).is_pending(),
                "one poll must enqueue the target and arm its real queue-control callback"
            );
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                2
            );
            assert_eq!(service.active_writes(), 1);
            assert_eq!(
                start_log.lock().unwrap().len(),
                1,
                "only the sentinel has reached the writer thread"
            );
            assert!(completed_rx.try_recv().is_err());

            // 3. Cancel the target while the sentinel remains parked. Callbacks are synchronous: by the
            //    time `cancel()` returns, the real queue-control win/release has already happened.
            target_cancel.cancel();
            match poll_once(&mut target_fut) {
                Poll::Ready(Err(ServerQueryError::Write(ServerWriteError::Cancelled))) => {}
                Poll::Ready(Ok(_)) => {
                    panic!("expected the target to be cancelled, but it resolved successfully")
                }
                Poll::Ready(Err(_)) => {
                    panic!("expected ServerQueryError::Write(Cancelled), got a different error")
                }
                Poll::Pending => panic!(
                    "expected the target's queue-control cancellation to resolve immediately"
                ),
            }
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                1,
                "the target's real Writer registration must already be released"
            );
            assert_eq!(service.active_writes(), 1);
            assert_eq!(
                start_log.lock().unwrap().len(),
                1,
                "the start log must still show only the sentinel"
            );
            assert!(
                completed_rx.try_recv().is_err(),
                "no target process completion hook fired"
            );
            assert_eq!(db.storage().node_count().expect("node count"), 0);

            // 5. Release the sentinel and receive exactly its one completion.
            entry_latch.open();
            completed_rx
                .recv_timeout(S3H_FAILSAFE)
                .expect("sentinel completion");
            match poll_once(&mut sentinel_fut) {
                Poll::Ready(Ok(StatementOutcome::Write { .. })) => {}
                Poll::Ready(Ok(_)) => {
                    panic!("expected the sentinel's success to be a StatementOutcome::Write")
                }
                Poll::Ready(Err(_)) => panic!("expected the sentinel to succeed, got an error"),
                Poll::Pending => panic!(
                    "expected the sentinel's terminal to already be ready after its completion signal"
                ),
            }

            // 6. Real shutdown/join: closing the sole sender and joining the blocking receiver proves
            //    every physically queued shell — including the target's now-empty one — was received
            //    before `recv()` observed disconnection.
            let shutdown_service = Arc::clone(&service);
            let shutdown_result = std::thread::scope(|scope| {
                scope
                    .spawn(move || shutdown_service.shutdown())
                    .join()
                    .expect("shutdown thread must not panic")
            });
            assert_eq!(shutdown_result, ShutdownResult::Stopped);

            // 7. This is the later-dequeue no-op and no-storage-touch proof — not an inference from
            //    response timing alone.
            assert_eq!(
                start_log.lock().unwrap().len(),
                1,
                "the target must never appear in the start log"
            );
            assert!(
                completed_rx.try_recv().is_err(),
                "no second completion signal exists"
            );
            assert_eq!(service.active_writes(), 0);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                0
            );
            assert_eq!(
                db.storage().node_count().expect("node count"),
                1,
                "only the sentinel's mutation is durable"
            );
        }

        // ---- Scenario B: dequeue wins; cancellation fires too late for queue ownership -------------
        {
            let path = tmp_path("q17_scenario_b");
            let _guard = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
            let entry_latch = Arc::new(Latch::new(arrived_tx));
            let start_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
            let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();

            let service = ExecutionService::start_with_test_hooks(
                db.clone(),
                ServerConfig::default(),
                TestHook::default(),
                WriterHook {
                    entry_latch: Some(Arc::clone(&entry_latch)),
                    start_log: Some(Arc::clone(&start_log)),
                    completed: Some(completed_tx),
                    ..WriterHook::default()
                },
            )
            .expect("service starts");
            // Declared AFTER `service` (S3s discipline): see Scenario A's identical comment — this
            // ordering is required so an unwind opens the latch before `service`'s own drop can try to
            // join the still-parked writer thread.
            let _entry_release_guard = LatchRelease(Arc::clone(&entry_latch));

            let target_cancel = CancellationToken::new();
            let mut lane_out: Option<&'static str> = None;
            let mut target_fut = Box::pin(service.execute_query_controlled(
                QueryMode::Write,
                "CREATE (:Q17TargetB)".to_string(),
                HashMap::new(),
                None,
                &mut lane_out,
                ExecutionControl::new(target_cancel.clone(), None),
            ));
            assert!(
                poll_once(&mut target_fut).is_pending(),
                "one poll must enqueue the target onto the writer thread"
            );
            // The hook fires AFTER Q17's required dequeue CAS: arrival here is deterministic proof that
            // `Queued -> Dequeued` has already won.
            arrived_rx
                .recv_timeout(S3H_FAILSAFE)
                .expect("target entry latch arrival: Dequeued already won");
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                1
            );
            assert_eq!(service.active_writes(), 1);
            assert_eq!(start_log.lock().unwrap().len(), 1);

            // Cancel now: too late for queue control. The retired/losing callback must not touch
            // anything — no take, no send, no registration release.
            target_cancel.cancel();
            assert!(
                poll_once(&mut target_fut).is_pending(),
                "a losing queue-control callback must not resolve the target future"
            );
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                1
            );
            assert_eq!(service.active_writes(), 1);
            assert!(completed_rx.try_recv().is_err());

            // Open the latch: the writer's UNCHANGED cancel-first queue-wait check produces the one
            // `Cancelled` terminal, then the existing tail releases active count/registration and
            // emits one completion signal.
            entry_latch.open();
            match target_fut.await {
                Err(ServerQueryError::Write(ServerWriteError::Cancelled)) => {}
                Ok(_) => panic!(
                    "expected the writer's own unchanged cancel-first check to cancel this job"
                ),
                Err(_) => {
                    panic!("expected ServerQueryError::Write(Cancelled), got a different error")
                }
            }
            completed_rx
                .recv_timeout(S3H_FAILSAFE)
                .expect("writer completion after the definitive terminal");
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                0
            );
            assert_eq!(service.active_writes(), 0);
            assert_eq!(db.storage().node_count().expect("node count"), 0);

            // A clean, uncancelled follow-up proves the writer thread and common process path remain
            // usable after the losing-callback race.
            let follow_up = service
                .execute_write("CREATE (:Q17FollowUpB)".to_string(), HashMap::new())
                .await
                .expect("a clean follow-up write must still succeed");
            assert!(matches!(follow_up, StatementOutcome::Write { .. }));
            completed_rx
                .recv_timeout(S3H_FAILSAFE)
                .expect("second writer completion");
            assert_eq!(db.storage().node_count().expect("node count"), 1);

            let shutdown_service = Arc::clone(&service);
            let shutdown_result = std::thread::scope(|scope| {
                scope
                    .spawn(move || shutdown_service.shutdown())
                    .join()
                    .expect("shutdown thread must not panic")
            });
            assert_eq!(shutdown_result, ShutdownResult::Stopped);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                0
            );
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                0
            );
            assert_eq!(service.active_writes(), 0);
        }

        // ---- Scenario C: cancellation after the service checkpoint forces the real immediate-fire --
        {
            let path = tmp_path("q17_scenario_c");
            let _guard = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

            let (pre_tx, pre_rx) = std::sync::mpsc::channel::<()>();
            let pre_hold = Arc::new(Latch::new(pre_tx));
            let start_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
            let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();
            let try_send_invocations = Arc::new(AtomicUsize::new(0));

            let service = ExecutionService::start_with_test_hooks(
                db.clone(),
                ServerConfig::default(),
                TestHook::default(),
                WriterHook {
                    pre_submission_hold: Some(Arc::clone(&pre_hold)),
                    try_send_invocations: Some(Arc::clone(&try_send_invocations)),
                    start_log: Some(Arc::clone(&start_log)),
                    completed: Some(completed_tx),
                    ..WriterHook::default()
                },
            )
            .expect("service starts");

            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                0
            );
            assert_eq!(try_send_invocations.load(Ordering::SeqCst), 0);

            let target_cancel = CancellationToken::new();
            std::thread::scope(|scope| {
                // Panic-safe cleanup (S3s discipline): release the hold if any assertion below panics,
                // so the scoped route thread can never strand the suite.
                struct HoldRelease(Arc<Latch>);
                impl Drop for HoldRelease {
                    fn drop(&mut self) {
                        self.0.open();
                    }
                }
                let _release_guard = HoldRelease(Arc::clone(&pre_hold));

                let route_service = Arc::clone(&service);
                let route_cancel = target_cancel.clone();
                let route_thread = scope.spawn(move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("build Q17 scenario-C runtime");
                    let mut lane_out: Option<&'static str> = None;
                    rt.block_on(route_service.execute_query_controlled(
                        QueryMode::Write,
                        "CREATE (:Q17TargetC)".to_string(),
                        HashMap::new(),
                        None,
                        &mut lane_out,
                        ExecutionControl::new(route_cancel, None),
                    ))
                });

                // Wait for the request to reach the pre-submission hold: registered, observed false at
                // the service's own pre-resource checkpoint, `lane_out` set, the plain Writer arm
                // selected, the job constructed — but before `WorkHandoff::begin_submission`/`try_send`.
                pre_rx
                    .recv_timeout(S3H_FAILSAFE)
                    .expect("route reaches the pre-submission hold");
                assert!(!target_cancel.is_cancelled());
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Writer),
                    1
                );
                assert_eq!(try_send_invocations.load(Ordering::SeqCst), 0);
                assert!(start_log.lock().unwrap().is_empty());
                assert!(completed_rx.try_recv().is_err());

                // Cancel while parked here: strictly after the service checkpoint, strictly before
                // queue-control registration. No Q17 callback exists yet.
                target_cancel.cancel();
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Writer),
                    1
                );
                assert_eq!(try_send_invocations.load(Ordering::SeqCst), 0);
                assert!(start_log.lock().unwrap().is_empty());

                // Release the hold: the request completes its real handoff, one real `try_send`,
                // `CancelOnDrop`, and `arm_after_enqueue` — whose `register()` call, since the token is
                // already cancelled, synchronously fires Q17's callback right here, inline, on this
                // registering thread.
                pre_hold.open();
                let result = route_thread
                    .join()
                    .expect("Q17 scenario-C route thread must not panic");
                match result {
                    Err(ServerQueryError::Write(ServerWriteError::Cancelled)) => {}
                    Ok(_) => {
                        panic!("expected the already-cancelled target to resolve as Cancelled")
                    }
                    Err(_) => {
                        panic!("expected ServerQueryError::Write(Cancelled), got a different error")
                    }
                }
                assert_eq!(try_send_invocations.load(Ordering::SeqCst), 1);
            });

            // The inline callback and the writer are legitimately racing after the successful send: do
            // not turn scheduler timing into an oracle. Accept only the two legal, internally
            // consistent shapes.
            let shutdown_service = Arc::clone(&service);
            let shutdown_result = std::thread::scope(|scope| {
                scope
                    .spawn(move || shutdown_service.shutdown())
                    .join()
                    .expect("shutdown thread must not panic")
            });
            assert_eq!(shutdown_result, ShutdownResult::Stopped);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                0
            );
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Reader),
                0
            );
            assert_eq!(service.active_writes(), 0);
            assert_eq!(
                db.storage().node_count().expect("node count"),
                0,
                "no target mutation"
            );

            let log_len = start_log.lock().unwrap().len();
            let mut completed_count = 0;
            while completed_rx.try_recv().is_ok() {
                completed_count += 1;
            }
            assert!(
                (log_len == 0 && completed_count == 0) || (log_len == 1 && completed_count == 1),
                "expected either an inline queue-control win (no start, no completion) or a dequeue \
                 win (one start, one completion); got start_log len {log_len}, completions \
                 {completed_count}"
            );
        }

        // ---- Scenario D: a dropped response receiver still releases the queued owner exactly once --
        {
            let path = tmp_path("q17_scenario_d");
            let _guard = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
            let entry_latch = Arc::new(Latch::new(arrived_tx));
            let start_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
            let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();

            let service = ExecutionService::start_with_test_hooks(
                db.clone(),
                ServerConfig::default(),
                TestHook::default(),
                WriterHook {
                    entry_latch: Some(Arc::clone(&entry_latch)),
                    start_log: Some(Arc::clone(&start_log)),
                    completed: Some(completed_tx),
                    ..WriterHook::default()
                },
            )
            .expect("service starts");
            // Declared AFTER `service` (S3s discipline): see Scenario A's identical comment — this
            // ordering is required so an unwind opens the latch before `service`'s own drop can try to
            // join the still-parked writer thread.
            let _entry_release_guard = LatchRelease(Arc::clone(&entry_latch));

            // 1. Submit/poll a sentinel until its entry-latch arrival proves the real writer has
            //    dequeued and parked it.
            let mut sentinel_fut = Box::pin(
                service.execute_write("CREATE (:Q17SentinelD)".to_string(), HashMap::new()),
            );
            assert!(poll_once(&mut sentinel_fut).is_pending());
            arrived_rx
                .recv_timeout(S3H_FAILSAFE)
                .expect("sentinel entry latch arrival");
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                1
            );
            assert_eq!(service.active_writes(), 1);

            // 2. Create the target token. Before polling the target, register an already-existing
            //    test-only `TestGate` blocker on it and retain its subscription. The audited `cancel()`
            //    drains the callback `Vec` and invokes it in insertion order, so this already-registered
            //    blocker runs BEFORE the later Q17 callback (engine wakers, if any, still keep their
            //    documented first-tier precedence). This is test coordination only, not a writer hook or
            //    production change.
            let target_cancel = CancellationToken::new();
            let blocker_gate = TestGate::new();
            let blocker_gate_for_callback = Arc::clone(&blocker_gate);
            let blocker_subscription = target_cancel.register(move || {
                blocker_gate_for_callback.enter();
            });

            // 3. Create and poll the target once so its real `try_send` succeeds and Q17 installs its
            //    own callback after the blocker.
            let mut lane_out: Option<&'static str> = None;
            let mut target_fut = Box::pin(service.execute_query_controlled(
                QueryMode::Write,
                "CREATE (:Q17TargetD)".to_string(),
                HashMap::new(),
                None,
                &mut lane_out,
                ExecutionControl::new(target_cancel.clone(), None),
            ));
            // Declared immediately after `target_fut`'s construction and before its first poll (S3s
            // discipline): on an unwind, this guard — declared AFTER `target_fut` — drops BEFORE it
            // (reverse local-drop order), opening `blocker_gate` before `target_fut`'s own
            // `CancelOnDrop` can synchronously re-enter (and block forever on) that still-closed gate.
            // Kept alive for the rest of this scenario; `TestGate::open` is idempotent, so its eventual
            // drop here is a harmless no-op once the normal flow has already opened the gate below.
            let _outer_gate_release_guard = GateRelease(Arc::clone(&blocker_gate));
            assert!(poll_once(&mut target_fut).is_pending());
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                2
            );
            assert_eq!(service.active_writes(), 1);
            assert_eq!(start_log.lock().unwrap().len(), 1);
            assert!(completed_rx.try_recv().is_err());
            assert_eq!(db.storage().node_count().expect("node count"), 0);

            // 4. Cancel on a scoped OS thread. It parks in the blocker, BEFORE reaching Q17's own
            //    callback — proving cancellation is published and callback dispatch is synchronously
            //    parked ahead of Q17's callback.
            let cancel_thread_token = target_cancel.clone();
            std::thread::scope(|scope| {
                // Panic-safe cleanup (S3s discipline), declared as the FIRST statement in this closure
                // — strictly before `scope.spawn` and any other operation that could itself panic: an
                // assertion panic anywhere below (including a `scope.spawn` failure) unwinds THIS
                // closure's own stack first, opening the gate before `thread::scope`'s own
                // join-before-propagate machinery would otherwise wait forever on a still-parked
                // `cancel_thread` — the outer guard above cannot run early enough to prevent that,
                // since it only drops once this WHOLE closure call has already returned/unwound past.
                let _inner_gate_release_guard = GateRelease(Arc::clone(&blocker_gate));

                let cancel_thread = scope.spawn(move || cancel_thread_token.cancel());
                blocker_gate.wait_until_arrived();

                // While parked, drop the pinned target future itself. This drops the real
                // `submit_and_await` oneshot response receiver; its armed `CancelOnDrop` repeats
                // `cancel()`, an idempotent no-op since the flag is already published.
                drop(target_fut);
                assert_eq!(
                    service.lifecycle.registered_work_count(WorkClass::Writer),
                    2,
                    "the queued claim, not the vanished future, still owns the real registration"
                );
                assert_eq!(start_log.lock().unwrap().len(), 1);
                assert!(completed_rx.try_recv().is_err());
                assert_eq!(db.storage().node_count().expect("node count"), 0);

                // 5. Open the gate and join the cancelling thread. It now reaches the real Q17 callback
                //    while the sentinel still prevents dequeue: the callback must win queue control,
                //    construct its one `Cancelled` candidate, attempt the direct send after the
                //    receiver is known gone, receive that candidate back from `send`, drop it, and
                //    release the payload/subscription/Writer registration.
                blocker_gate.open();
                cancel_thread
                    .join()
                    .expect("cancelling thread must not panic");
            });

            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                1,
                "the target's registration must fall exactly from 2 to 1"
            );
            assert_eq!(service.active_writes(), 1);
            assert_eq!(start_log.lock().unwrap().len(), 1, "no target start exists");
            assert!(
                completed_rx.try_recv().is_err(),
                "no target completion exists"
            );
            // Cancellation already drained/invoked this subscription; dropping it now cannot affect the
            // Writer count.
            drop(blocker_subscription);

            // 6. Release/await the sentinel and receive exactly its one completion, then shutdown/join
            //    the real writer so the target shell is physically received before disconnection.
            entry_latch.open();
            completed_rx
                .recv_timeout(S3H_FAILSAFE)
                .expect("sentinel completion");
            match poll_once(&mut sentinel_fut) {
                Poll::Ready(Ok(StatementOutcome::Write { .. })) => {}
                Poll::Ready(Ok(_)) => {
                    panic!("expected the sentinel's success to be a StatementOutcome::Write")
                }
                Poll::Ready(Err(_)) => panic!("expected the sentinel to succeed, got an error"),
                Poll::Pending => panic!(
                    "expected the sentinel's terminal to already be ready after its completion signal"
                ),
            }

            let shutdown_service = Arc::clone(&service);
            let shutdown_result = std::thread::scope(|scope| {
                scope
                    .spawn(move || shutdown_service.shutdown())
                    .join()
                    .expect("shutdown thread must not panic")
            });
            assert_eq!(shutdown_result, ShutdownResult::Stopped);

            // This proves receiver loss changes delivery only: cleanup is prompt and the late dequeue
            // remains a no-op, with no leak or double release.
            assert_eq!(
                start_log.lock().unwrap().len(),
                1,
                "the target must never appear in the start log"
            );
            assert!(
                completed_rx.try_recv().is_err(),
                "no second completion exists"
            );
            assert_eq!(service.active_writes(), 0);
            assert_eq!(
                service.lifecycle.registered_work_count(WorkClass::Writer),
                0
            );
            assert_eq!(
                db.storage().node_count().expect("node count"),
                1,
                "only the sentinel's mutation is durable"
            );
        }
    }

    // ---- 20.3-Q18: dispatch cancellation while queued and after dequeue -------------------------

    /// For both real
    /// `DispatchWrite` families — write-`PROFILE` and index DDL — a Q17 token cancellation while
    /// `Queued` returns exactly `ServerWriteError::Cancelled` without touching storage. After the
    /// writer wins `Dequeued`, a cancelled write-`PROFILE` still drains to its real typed result,
    /// while index DDL, which waits for the write lane under its token, is refused and stores
    /// nothing. Q16a edge 5 closes both before the publication tail.
    #[tokio::test(flavor = "current_thread")]
    async fn dispatch_writer_after_dequeue_drains_a_profile_and_refuses_index_ddl() {
        struct LatchRelease(Arc<Latch>);
        impl Drop for LatchRelease {
            fn drop(&mut self) {
                self.0.open();
            }
        }

        #[derive(Clone, Copy, Debug)]
        enum DispatchRoute {
            WriteProfile,
            Ddl,
        }

        #[derive(Clone, Copy, Debug)]
        enum ExecutionPoint {
            Queued,
            Dequeued,
        }

        // An already-expired deadline: created from an instant already in the past so `is_expired()`
        // is true from the moment of construction, with no sleep or polling required.
        let expired_deadline =
            Deadline::at_instant(std::time::Instant::now() - std::time::Duration::from_millis(5));

        let rows: &[(DispatchRoute, ExecutionPoint)] = &[
            (DispatchRoute::WriteProfile, ExecutionPoint::Queued),
            (DispatchRoute::Ddl, ExecutionPoint::Queued),
            (DispatchRoute::WriteProfile, ExecutionPoint::Dequeued),
            (DispatchRoute::Ddl, ExecutionPoint::Dequeued),
        ];

        for &(route, point) in rows {
            let tag = format!("q18_{route:?}_{point:?}").to_lowercase();
            let path = tmp_path(&tag);
            let _guard = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

            let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
            let entry_latch = Arc::new(Latch::new(arrived_tx));
            let start_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
            let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();

            let service = ExecutionService::start_with_test_hooks(
                db.clone(),
                ServerConfig::default(),
                TestHook::default(),
                WriterHook {
                    entry_latch: Some(Arc::clone(&entry_latch)),
                    start_log: Some(Arc::clone(&start_log)),
                    completed: Some(completed_tx),
                    ..WriterHook::default()
                },
            )
            .expect("service starts");
            // Declared AFTER `service` (S3s discipline): on an unwind this drops before `service`, so
            // an open latch lets the parked writer proceed before the join in `service`'s own Drop.
            let _entry_release_guard = LatchRelease(Arc::clone(&entry_latch));

            let src = match route {
                DispatchRoute::WriteProfile => "PROFILE CREATE (:Q18Profile)".to_string(),
                DispatchRoute::Ddl => "CREATE INDEX ON :Q18Indexed(name)".to_string(),
            };

            let target_cancel = CancellationToken::new();
            let deadline = match point {
                ExecutionPoint::Queued => Some(expired_deadline),
                // Story 10 made a pre-closure deadline a real Dispatch cause. This row isolates the
                // older Q17 token-callback loser after Dequeued; it therefore supplies no deadline.
                ExecutionPoint::Dequeued => None,
            };
            let control = ExecutionControl::new(target_cancel.clone(), deadline);

            match point {
                // ---- Queued row: Q17 callback must win before the writer dequeues --------------
                ExecutionPoint::Queued => {
                    // 1. Park a plain-write sentinel so the target stays physically queued behind it.
                    let mut sentinel_fut = Box::pin(
                        service.execute_write("CREATE (:Q18Sentinel)".to_string(), HashMap::new()),
                    );
                    assert!(
                        poll_once(&mut sentinel_fut).is_pending(),
                        "[{route:?} Queued] sentinel must enqueue and park the writer thread"
                    );
                    arrived_rx
                        .recv_timeout(S3H_FAILSAFE)
                        .expect("sentinel entry-latch arrival");
                    assert_eq!(
                        service.lifecycle.registered_work_count(WorkClass::Writer),
                        1,
                        "[{route:?} Queued] one writer registration (sentinel)"
                    );
                    assert_eq!(service.active_writes(), 1);

                    // 2. Submit the dispatch target; one poll arms the real Q17 callback.
                    let mut lane_out: Option<&'static str> = None;
                    let mut target_fut = Box::pin(service.execute_query_controlled(
                        QueryMode::Write,
                        src.clone(),
                        HashMap::new(),
                        None,
                        &mut lane_out,
                        control,
                    ));
                    assert!(
                        poll_once(&mut target_fut).is_pending(),
                        "[{route:?} Queued] one poll enqueues the target and arms its callback"
                    );
                    assert_eq!(
                        service.lifecycle.registered_work_count(WorkClass::Writer),
                        2,
                        "[{route:?} Queued] two writer registrations after target enqueues"
                    );
                    assert_eq!(service.active_writes(), 1);
                    assert_eq!(
                        start_log.lock().unwrap().len(),
                        1,
                        "[{route:?} Queued] only the sentinel has entered process_job"
                    );
                    assert!(completed_rx.try_recv().is_err());

                    // 3. Cancel while the sentinel is parked — the synchronous Q17 callback wins
                    //    queue control and the target future resolves immediately.
                    target_cancel.cancel();
                    match poll_once(&mut target_fut) {
                        Poll::Ready(Err(ServerQueryError::Write(ServerWriteError::Cancelled))) => {
                        }
                        Poll::Ready(_other) => panic!(
                            "[{route:?} Queued] expected Cancelled immediately; got unexpected result"
                        ),
                        Poll::Pending => panic!(
                            "[{route:?} Queued] Q17 callback must resolve synchronously on cancel"
                        ),
                    }
                    assert_eq!(
                        service.lifecycle.registered_work_count(WorkClass::Writer),
                        1,
                        "[{route:?} Queued] target registration released by Q17 callback"
                    );
                    assert_eq!(service.active_writes(), 1);
                    assert_eq!(
                        start_log.lock().unwrap().len(),
                        1,
                        "[{route:?} Queued] target never entered process_job"
                    );
                    assert!(
                        completed_rx.try_recv().is_err(),
                        "[{route:?} Queued] no target completion hook"
                    );
                    assert_eq!(
                        db.storage().node_count().expect("node count"),
                        0,
                        "[{route:?} Queued] no storage effect before sentinel releases"
                    );
                    let indexes = service
                        .list_indexes()
                        .await
                        .expect("list_indexes must succeed");
                    assert!(
                        indexes.value().is_empty(),
                        "[{route:?} Queued] no index registered"
                    );
                    // Drop before shutdown: the AdminRead holds a Reader registration and shutdown's
                    // DrainReaders step waits for it; dropping here prevents a deadlock.
                    drop(indexes);

                    // 4. Release the sentinel; require exactly one completion, then observe effects.
                    entry_latch.open();
                    completed_rx
                        .recv_timeout(S3H_FAILSAFE)
                        .expect("sentinel completion");
                    let sentinel_result = poll_once(&mut sentinel_fut);
                    assert!(
                        matches!(
                            sentinel_result,
                            Poll::Ready(Ok(StatementOutcome::Write { .. }))
                        ),
                        "[{route:?} Queued] sentinel must succeed with StatementOutcome::Write"
                    );
                    // Sentinel committed one node; the cancelled dispatch target left no side-effect.
                    assert_eq!(
                        db.storage().node_count().expect("node count"),
                        1,
                        "[{route:?} Queued] only the sentinel's node is durable after release"
                    );
                    {
                        let final_indexes = service
                            .list_indexes()
                            .await
                            .expect("list_indexes after sentinel");
                        assert!(
                            final_indexes.value().is_empty(),
                            "[{route:?} Queued] no index after cancelled dispatch target"
                        );
                    }

                    // 5. Shutdown/join proves the target's physical empty shell was no-op'd.
                    let shutdown_service = Arc::clone(&service);
                    let shutdown_result = std::thread::scope(|scope| {
                        scope
                            .spawn(move || shutdown_service.shutdown())
                            .join()
                            .expect("shutdown must not panic")
                    });
                    assert_eq!(shutdown_result, ShutdownResult::Stopped);
                    assert_eq!(
                        start_log.lock().unwrap().len(),
                        1,
                        "[{route:?} Queued] target never appeared in start_log after join"
                    );
                    assert!(
                        completed_rx.try_recv().is_err(),
                        "[{route:?} Queued] no second completion after join"
                    );
                    assert_eq!(service.active_writes(), 0);
                    assert_eq!(
                        service.lifecycle.registered_work_count(WorkClass::Writer),
                        0
                    );
                    assert_eq!(
                        service.lifecycle.registered_work_count(WorkClass::Reader),
                        0
                    );
                }

                // ---- Dequeued row: a late cancellation reaches index DDL only -------------------
                ExecutionPoint::Dequeued => {
                    // 1. Submit the target; one poll enqueues it and the writer thread starts it.
                    let mut lane_out: Option<&'static str> = None;
                    let mut target_fut = Box::pin(service.execute_query_controlled(
                        QueryMode::Write,
                        src.clone(),
                        HashMap::new(),
                        None,
                        &mut lane_out,
                        control,
                    ));
                    assert!(
                        poll_once(&mut target_fut).is_pending(),
                        "[{route:?} Dequeued] one poll enqueues the target"
                    );
                    // The entry latch fires AFTER Q17's immediate post-recv CAS: arrival is proof that
                    // `Queued -> Dequeued` has already won.
                    arrived_rx
                        .recv_timeout(S3H_FAILSAFE)
                        .expect("target entry-latch arrival: Dequeued already won");
                    assert_eq!(
                        service.lifecycle.registered_work_count(WorkClass::Writer),
                        1,
                        "[{route:?} Dequeued] one writer registration (target)"
                    );
                    assert_eq!(service.active_writes(), 1);
                    assert_eq!(
                        start_log.lock().unwrap().len(),
                        1,
                        "[{route:?} Dequeued] target entered process_job"
                    );
                    assert!(completed_rx.try_recv().is_err());

                    // 2. Cancel after dequeue: the Q17 callback loses to `Dequeued` and must be a
                    //    no-op — no send, no registration release, future stays Pending.
                    target_cancel.cancel();
                    assert!(
                        poll_once(&mut target_fut).is_pending(),
                        "[{route:?} Dequeued] losing Q17 callback must not resolve the target future"
                    );
                    assert_eq!(
                        service.lifecycle.registered_work_count(WorkClass::Writer),
                        1,
                        "[{route:?} Dequeued] registration still held after losing callback"
                    );
                    assert_eq!(service.active_writes(), 1);
                    assert!(
                        completed_rx.try_recv().is_err(),
                        "[{route:?} Dequeued] no completion before latch opens"
                    );

                    // 3. Open the latch. The engine is entered either way: a profiled write drains to
                    //    its real result, and index DDL is refused at the write lane by its token.
                    entry_latch.open();
                    let result = target_fut.await;
                    completed_rx
                        .recv_timeout(S3H_FAILSAFE)
                        .expect("target completion after existing tail");
                    // Writer registration and active writes must already reflect completion before
                    // the route-effect oracles run.
                    assert_eq!(
                        service.lifecycle.registered_work_count(WorkClass::Writer),
                        0,
                        "[{route:?} Dequeued] Writer registration released before route check"
                    );
                    assert_eq!(
                        service.active_writes(),
                        0,
                        "[{route:?} Dequeued] active_writes zero before route check"
                    );

                    // 4. Verify the route-specific result and durable effect.
                    match route {
                        DispatchRoute::WriteProfile => {
                            let outcome = match result {
                                Ok(ResolvedQueryOutcome::Write(resolved)) => resolved.outcome,
                                Ok(ResolvedQueryOutcome::Read(_)) => {
                                    panic!("[WriteProfile Dequeued] must not resolve to a read")
                                }
                                Err(e) => panic!(
                                    "[WriteProfile Dequeued] expected the engine result, got {e:?}"
                                ),
                            };
                            assert!(
                                matches!(outcome, StatementOutcome::Plan { .. }),
                                "[WriteProfile Dequeued] expected StatementOutcome::Plan, got {outcome:?}"
                            );
                            assert_eq!(
                                db.storage().node_count().expect("node count"),
                                1,
                                "[WriteProfile Dequeued] PROFILE CREATE must commit one node"
                            );
                        }
                        DispatchRoute::Ddl => {
                            assert!(
                                matches!(
                                    &result,
                                    Err(ServerQueryError::Write(error))
                                        if error.code() == ErrorCode::Cancelled
                                ),
                                "[Ddl Dequeued] expected Cancelled"
                            );
                            assert_eq!(
                                db.storage().node_count().expect("node count"),
                                0,
                                "[Ddl Dequeued] CREATE INDEX must not create nodes"
                            );
                        }
                    }
                    let indexes = service
                        .list_indexes()
                        .await
                        .expect("list_indexes must succeed");
                    assert!(
                        indexes.value().is_empty(),
                        "[{route:?} Dequeued] no index should exist"
                    );
                    // Drop before shutdown: holds a Reader registration.
                    drop(indexes);

                    // 5. Shutdown/join — no duplicate completion or result.
                    let shutdown_service = Arc::clone(&service);
                    let shutdown_result = std::thread::scope(|scope| {
                        scope
                            .spawn(move || shutdown_service.shutdown())
                            .join()
                            .expect("shutdown must not panic")
                    });
                    assert_eq!(shutdown_result, ShutdownResult::Stopped);
                    assert!(
                        completed_rx.try_recv().is_err(),
                        "[{route:?} Dequeued] no duplicate completion after join"
                    );
                    assert_eq!(
                        service.lifecycle.registered_work_count(WorkClass::Writer),
                        0
                    );
                    assert_eq!(
                        service.lifecycle.registered_work_count(WorkClass::Reader),
                        0
                    );
                    assert_eq!(service.active_writes(), 0);
                }
            }
        }
    }
}
