//! The execution error vocabulary. Every Display text is a fixed string. `Storage`, `Topology` and
//! `Resource` are real `source()` hops, never transparent, and each
//! adds its own prefix: callers tell a nested cancellation from the direct `Cancelled` by text alone.

use grax_core::{EdgeId, ErrorCode, NodeId, ResourceLimit};
use grax_storage::StorageError;
use grax_topology::TopologyError;

/// Why an operator pipeline stopped. Exhaustive on purpose: consumers match it, and a new variant
/// must be classified in [`TraverseError::code`].
#[derive(Debug, thiserror::Error)]
pub enum TraverseError {
    #[error("execution cancelled")]
    Cancelled,
    #[error("execution deadline exceeded")]
    DeadlineExceeded,
    /// A configured cap was hit; the payload is the cap's static tag (for example `"max_rows"`), so
    /// it can never carry row data.
    #[error("resource cap exceeded: {0}")]
    Cap(&'static str),
    #[error("resource limit: {0}")]
    Resource(#[from] ResourceLimit),
    #[error("storage error: {0}")]
    Storage(#[from] StorageError),
    #[error("topology error: {0}")]
    Topology(#[from] TopologyError),
    #[error("write too large: {0}")]
    WriteTooLarge(String),
    /// An id that must resolve did not: an engine invariant broke, so it classifies as internal.
    #[error("dangling reference: {0}")]
    Dangling(&'static str),
    /// A node a row names has no record. Internal, unless this statement deleted it: then
    /// [`MaterializeResults`](crate::MaterializeResults) reports it as missing.
    #[error("dangling reference: node")]
    DanglingNode(NodeId),
    /// As [`TraverseError::DanglingNode`], for a relationship.
    #[error("dangling reference: edge")]
    DanglingEdge(EdgeId),
    #[error("node {0} still has relationships; use DETACH DELETE")]
    NodeHasEdges(NodeId),
    #[error("slot {0} is not bound to a node")]
    SlotNotNode(usize),
    #[error("slot {0} is not bound to a node or relationship")]
    SlotNotEntity(usize),
    /// The payload names the kind of value found; a static string, so no runtime value leaks.
    #[error("expected a node or relationship, found {0}")]
    NotAnEntity(&'static str),
    #[error("{0} cannot be stored as a property value")]
    NotAPropertyValue(&'static str),
    /// The payload names the operation, for example `"sum"`.
    #[error("arithmetic overflow in {0}")]
    Arithmetic(&'static str),
    #[error("division by zero")]
    DivisionByZero,
    /// An operator or function was given a value of a type it does not take; the payload names it.
    #[error("a value of the wrong type for {0}")]
    OperandType(&'static str),
}

impl TraverseError {
    /// The stable classification. `const` because `grax_query::ExecError::code` is `const` and
    /// delegates here. No wildcard: a new variant must be classified to compile.
    pub const fn code(&self) -> ErrorCode {
        match self {
            TraverseError::Cancelled => ErrorCode::Cancelled,
            TraverseError::DeadlineExceeded => ErrorCode::DeadlineExceeded,
            TraverseError::Cap(_) => ErrorCode::ResourceLimit,
            TraverseError::Resource(r) => r.code(),
            TraverseError::Storage(e) => e.code(),
            TraverseError::Topology(e) => e.code(),
            TraverseError::WriteTooLarge(_) => ErrorCode::WriteTooLarge,
            TraverseError::Dangling(_)
            | TraverseError::DanglingNode(_)
            | TraverseError::DanglingEdge(_) => ErrorCode::InternalError,
            TraverseError::NodeHasEdges(_) => ErrorCode::NodeHasEdges,
            TraverseError::SlotNotNode(_)
            | TraverseError::SlotNotEntity(_)
            | TraverseError::NotAnEntity(_)
            | TraverseError::NotAPropertyValue(_)
            | TraverseError::OperandType(_) => ErrorCode::TypeError,
            TraverseError::Arithmetic(_) | TraverseError::DivisionByZero => {
                ErrorCode::ArithmeticOverflow
            }
        }
    }
}

/// Maps a write-path storage failure. `WriteTooLarge` stays structured so callers can report the
/// reason; the 29 other variants are wrapped in [`TraverseError::Storage`] unchanged.
///
/// Every variant is named and there is no wildcard, so a future `StorageError` variant must be
/// classified here to compile. `NodeHasEdges` is wrapped like the rest: `Delete` turns storage's
/// own refusal into [`TraverseError::NodeHasEdges`] before it gets here.
pub fn map_write_error(e: StorageError) -> TraverseError {
    match e {
        StorageError::WriteTooLarge { reason } => TraverseError::WriteTooLarge(reason),
        e @ (StorageError::PartialCompletion { .. }
        | StorageError::Io(_)
        | StorageError::Codec(_)
        | StorageError::Corrupt(_)
        | StorageError::UnsupportedFile
        | StorageError::MigrationRequired { .. }
        | StorageError::TargetExists { .. }
        | StorageError::MissingEndpoint(_)
        | StorageError::MissingNode(_)
        | StorageError::MissingEdge(_)
        | StorageError::NodeHasEdges(_)
        | StorageError::CounterOverflow(_)
        | StorageError::DatabaseBusy { .. }
        | StorageError::Busy { .. }
        | StorageError::BulkIngestActive
        | StorageError::Cancelled
        | StorageError::DeadlineExceeded
        | StorageError::SchedulerAlreadyRunning
        | StorageError::MemoryConfigInvalid { .. }
        | StorageError::InvalidArgument { .. }
        | StorageError::IndexEncodingError { .. }
        | StorageError::IndexAlreadyExists { .. }
        | StorageError::IndexNotFound { .. }
        | StorageError::IndexJobNotFound { .. }
        | StorageError::Resource(_)
        | StorageError::NoSpace
        | StorageError::BackgroundFailure(_)
        | StorageError::WriteStopped
        | StorageError::CommitSequenceExhausted
        | StorageError::WriteRefused { .. }
        | StorageError::CommitUnknown { .. }) => TraverseError::Storage(e),
    }
}
