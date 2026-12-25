//! Shared error scaffolding. Each downstream crate defines its own `thiserror` enum; they unify
//! into `grax::Error` at the facade.
//!
//! [`ErrorCode`] (Phase 5 Slice 05e1) is the complete, transport-neutral, core-owned classification
//! every reachable lower-layer error maps to, plus its static [`ErrorCode::public_message`]. Owner
//! crates/files add their own exhaustive `code(&self) -> ErrorCode` mapping alongside their error
//! type (this module carries the mappings for [`ResourceLimit`]/[`CoreError`] since they are defined
//! here); `grax-core` itself never depends on another Grax crate to produce a code.

use crate::resource::MemoryOwner;

/// A budgeted-memory reservation was refused (the governor cap would be exceeded). Returned by
/// [`crate::resource::MemoryGovernor::try_reserve`] / `try_grow`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("memory limit: owner {owner:?} requested {requested} B would exceed cap {cap} B (in use {in_use} B)")]
pub struct ResourceLimit {
    pub owner: MemoryOwner,
    pub requested: usize,
    pub in_use: usize,
    pub cap: usize,
}

impl ResourceLimit {
    /// A single concrete type (not an enum), so this returns directly rather than matching.
    pub const fn code(&self) -> ErrorCode {
        ErrorCode::ResourceLimit
    }
}

/// Errors originating in `grax-core`.
#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    #[error(transparent)]
    Resource(#[from] ResourceLimit),
    /// Checked arithmetic overflowed (e.g. a counter or `sum` at `i64::MAX`) — never wraps.
    #[error("arithmetic overflow (checked)")]
    ArithmeticOverflow,
    /// A serving session is already active for this database (Phase 5 Slice 09a): a second serving
    /// claim was refused **before** allocating another service (`crate::serving::ActiveServiceClaim`).
    /// Deterministic RAII release (the active guard's drop) makes a later claim succeed.
    #[error("a serving session is already active for this database")]
    AlreadyServing,
}

impl CoreError {
    /// Exhaustive, no wildcard: a future `CoreError` variant must be classified here to compile.
    pub const fn code(&self) -> ErrorCode {
        match self {
            CoreError::Resource(_) => ErrorCode::ResourceLimit,
            CoreError::ArithmeticOverflow => ErrorCode::ArithmeticOverflow,
            CoreError::AlreadyServing => ErrorCode::AlreadyServing,
        }
    }
}

/// The complete, transport-neutral, core-owned error classification (Phase 5 Slice 05e1). Every
/// reachable core/storage/topology/index/traverse/query error maps to exactly one of these through
/// an owner-local, exhaustive `code(&self) -> ErrorCode` method defined alongside its source type.
///
/// Deliberately **not** `non_exhaustive`: an exhaustive downstream `match` is an intentional change
/// detector — adding a variant here must break every mapping/consumer until it is consciously
/// updated. No payload, numeric `repr`, wire discriminant, serde, retryability, or HTTP/gRPC status
/// belongs on this type; see [`ErrorCode::public_message`] for the separate sanitized-text seam.
///
/// This is the complete enum for the errors reachable as of Phase 5 Slice 20.2. Codes with no
/// distinct typed source yet (`DiskFull`, an execution panic, transport cancellation,
/// `OutcomeUnknown`) are intentionally absent — later owning slices add them when a real typed
/// source exists, rather than speculating them in now. `ResponseBufferOverflow` (Phase 5 Slice 12a)
/// is present for bounded response encoding; `UnsupportedVersion` and `RequestTooLarge` are present
/// for Slice 17b's validated wire-version and bounded-request paths; `SchedulerStopped` (Phase 5
/// Slice 20.2) is present for a permanently-stopped scheduler refusing a new in-process service.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    SyntaxError,
    UnsupportedStatement,
    UnsupportedVersion,
    ResourceLimit,
    UndefinedVariable,
    UnknownFunction,
    InvalidQuery,
    UnknownParameter,
    InvalidArgument,
    TypeError,
    DdlRequiresAutoCommit,
    RequestTooLarge,
    WriteTooLarge,
    ArithmeticOverflow,
    CapacityError,
    Cancelled,
    DeadlineExceeded,
    Busy,
    DatabaseBusy,
    SchedulerAlreadyRunning,
    SchedulerPanicked,
    AlreadyServing,
    InvalidConfiguration,
    UnsupportedFile,
    MigrationRequired,
    IoError,
    CodecError,
    Corruption,
    NodeNotFound,
    EdgeNotFound,
    MissingEndpoint,
    NodeHasEdges,
    IndexEncodingError,
    IndexAlreadyExists,
    IndexNotFound,
    IndexJobNotFound,
    InternalError,
    /// A response exceeded the maximum buffered response size before it could be fully serialized
    /// (Phase 5 Slice 12a). Its typed source is `grax_wire::WireError::ResponseBufferOverflow`
    /// (the bounded buffered-response codec landing in Slice 12b).
    ResponseBufferOverflow,
    /// A database's index scheduler is no longer `Running` (`ShutdownRequested`, `Stopped`, or
    /// `Panicked`) after a prior owning service already fully started on that same in-process database
    /// handle (Phase 5 Slice 20.2) — its OS thread cannot resume once past `Running`, whatever the
    /// exact terminal shape. Distinct from [`ErrorCode::SchedulerAlreadyRunning`] (a live scheduler
    /// already registered) and [`ErrorCode::SchedulerPanicked`] (returned by a direct `join()` call
    /// that itself observed the panic): this code is returned by `grax::Error::SchedulerStopped` from
    /// `ExecutionService::start` refusing to admit a SECOND service over a handle whose scheduler it
    /// cannot restart — the caller must reopen the database to get a fresh scheduler.
    SchedulerStopped,
    /// The store can no longer write, so the request was refused before it reached the engine.
    StorageUnavailable,
    /// The server refused the request for who sent it or how it was addressed. Nothing ran.
    NotPermitted,
    /// A change may or may not have been stored: check before repeating it.
    OutcomeUnknown,
}

impl ErrorCode {
    /// A fixed, allowlisted public message depending **only** on the enum discriminant — never an
    /// error payload, path, parameter, identifier, span, backend string, or `Display`/`Debug` output.
    /// Raw `Display`/`Debug` remain available separately for correlated internal logs/diagnostics;
    /// this is a structurally distinct, payload-free path. Exhaustive, no wildcard.
    pub const fn public_message(self) -> &'static str {
        match self {
            ErrorCode::SyntaxError => "The statement is not valid.",
            ErrorCode::UnsupportedStatement => "The statement uses an unsupported feature.",
            ErrorCode::UnsupportedVersion => "The wire format version is not supported.",
            ErrorCode::ResourceLimit => "The operation exceeded a configured resource limit.",
            ErrorCode::UndefinedVariable => "The statement references an undefined variable.",
            ErrorCode::UnknownFunction => "The statement references an unknown function.",
            ErrorCode::InvalidQuery => "The query is not valid for this operation.",
            ErrorCode::UnknownParameter => "A required query parameter was not provided.",
            ErrorCode::InvalidArgument => "The operation received an invalid argument.",
            ErrorCode::TypeError => "The operation encountered an incompatible value type.",
            ErrorCode::DdlRequiresAutoCommit => "Index DDL requires auto-commit.",
            ErrorCode::RequestTooLarge => "The request exceeds the configured size limit.",
            ErrorCode::WriteTooLarge => "The write exceeds the configured transaction limits.",
            ErrorCode::ArithmeticOverflow => "Checked arithmetic overflowed.",
            ErrorCode::CapacityError => "A persistent identifier or counter reached capacity.",
            ErrorCode::Cancelled => "The operation was cancelled before commit.",
            ErrorCode::DeadlineExceeded => "The operation deadline expired before commit.",
            ErrorCode::Busy => "The database is busy; try again later.",
            ErrorCode::DatabaseBusy => "The database is already open by another owner.",
            ErrorCode::SchedulerAlreadyRunning => "Index maintenance is already running.",
            ErrorCode::SchedulerPanicked => "Index maintenance stopped unexpectedly.",
            ErrorCode::AlreadyServing => "A serving session is already active for this database.",
            ErrorCode::InvalidConfiguration => "The database configuration is invalid.",
            ErrorCode::UnsupportedFile => "The database file layout is unsupported.",
            ErrorCode::MigrationRequired => "The database requires an explicit migration.",
            ErrorCode::IoError => "The storage operation failed.",
            ErrorCode::CodecError => "Stored data could not be encoded or decoded.",
            ErrorCode::Corruption => "The database contains invalid or corrupted data.",
            ErrorCode::NodeNotFound => "The requested node does not exist.",
            ErrorCode::EdgeNotFound => "The requested edge does not exist.",
            ErrorCode::MissingEndpoint => "A relationship endpoint does not exist.",
            ErrorCode::NodeHasEdges => "The node still has relationships; use detach delete.",
            ErrorCode::IndexEncodingError => "An indexed value cannot be encoded.",
            ErrorCode::IndexAlreadyExists => "The index already exists.",
            ErrorCode::IndexNotFound => "The requested index does not exist.",
            ErrorCode::IndexJobNotFound => "The requested index job does not exist.",
            ErrorCode::InternalError => "An internal error occurred.",
            ErrorCode::ResponseBufferOverflow => "The response exceeded the maximum buffered size.",
            ErrorCode::SchedulerStopped => {
                "The database's index scheduler has stopped; reopen the database to restart serving."
            }
            ErrorCode::StorageUnavailable => {
                "The store cannot accept writes. This request was not applied."
            }
            ErrorCode::NotPermitted => "This request is not permitted.",
            ErrorCode::OutcomeUnknown => {
                "The outcome of the change is unknown. Check before repeating it."
            }
        }
    }
}
