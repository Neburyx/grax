//! Typed wire errors and the wire-owned spelling of every core error code.

use std::fmt;

use grax_core::ErrorCode;
use serde::{Deserialize, Serialize};

/// A failure to encode, decode, validate or convert a wire value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WireError {
    /// A catalog id with no name; `kind` is `"label"`, `"relationship type"` or `"property key"`.
    UnresolvedName {
        kind: &'static str,
        id: u32,
    },
    Codec(String),
    ResponseBufferOverflow,
    ValueTooLarge,
    NestingTooDeep,
    InvalidEntity,
    InvalidTaggedInt,
    /// A malformed tagged-value envelope, or a missing protobuf oneof or required sub-message
    /// (U-45).
    InvalidEnvelope,
    UnsupportedVersion,
    UnknownTag,
    UnknownEnum,
    NonCanonicalBase64,
    MapEscapeRequired,
    DuplicateKey,
    UnsupportedValue,
    /// A missing, `null`, non-string or non-canonical `query_handle`.
    InvalidQueryHandle,
    /// Any capability-carrier fault: metadata over a `MAX_CAPABILITY_METADATA_*` bound or with a
    /// non-string value, an invalid capability id, more than `MAX_CAPABILITY_ENTRIES` entries, or
    /// unsorted, duplicate or conflicting ids (U-36).
    InvalidMetadata,
}

impl WireError {
    /// The stable core code this error surfaces as.
    pub fn code(&self) -> ErrorCode {
        match self {
            WireError::NestingTooDeep => ErrorCode::InvalidArgument,
            WireError::ValueTooLarge => ErrorCode::InvalidArgument,
            WireError::InvalidQueryHandle => ErrorCode::InvalidArgument,
            WireError::InvalidMetadata => ErrorCode::InvalidArgument,
            WireError::ResponseBufferOverflow => ErrorCode::ResponseBufferOverflow,
            WireError::UnsupportedVersion => ErrorCode::UnsupportedVersion,
            WireError::Codec(_) => ErrorCode::CodecError,
            // Rejects a wire feature (tagged values) outside the native value model, matching the
            // closest existing stable code.
            WireError::UnsupportedValue => ErrorCode::UnsupportedStatement,
            // Unpinned (owner item U-13): the server failed to name its own catalog id.
            WireError::UnresolvedName { .. } => ErrorCode::InternalError,
            // Unpinned (owner item U-13): request-shape faults found during structural decode.
            WireError::InvalidEntity => ErrorCode::InvalidArgument,
            WireError::InvalidTaggedInt => ErrorCode::InvalidArgument,
            WireError::InvalidEnvelope => ErrorCode::InvalidArgument,
            WireError::UnknownTag => ErrorCode::InvalidArgument,
            WireError::UnknownEnum => ErrorCode::InvalidArgument,
            WireError::NonCanonicalBase64 => ErrorCode::InvalidArgument,
            WireError::MapEscapeRequired => ErrorCode::InvalidArgument,
            WireError::DuplicateKey => ErrorCode::InvalidArgument,
        }
    }
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WireError::UnresolvedName { kind, id } => write!(f, "unresolved {kind} id {id}"),
            WireError::Codec(message) => write!(f, "wire codec error: {message}"),
            WireError::ResponseBufferOverflow => {
                f.write_str("response exceeds the maximum response size")
            }
            WireError::ValueTooLarge => f.write_str("value exceeds the maximum encoded size"),
            WireError::NestingTooDeep => f.write_str("value exceeds the maximum nesting depth"),
            WireError::InvalidEntity => f.write_str("invalid entity value"),
            WireError::InvalidTaggedInt => f.write_str("invalid tagged integer"),
            WireError::InvalidEnvelope => f.write_str("invalid tagged-value envelope"),
            WireError::UnsupportedVersion => f.write_str("unsupported wire format version"),
            WireError::UnknownTag => f.write_str("unknown tagged-value tag"),
            WireError::UnknownEnum => f.write_str("unknown enum value"),
            WireError::NonCanonicalBase64 => f.write_str("non-canonical base64 payload"),
            WireError::MapEscapeRequired => {
                f.write_str("a map key with the reserved prefix requires the map escape")
            }
            WireError::DuplicateKey => f.write_str("duplicate object key"),
            WireError::UnsupportedValue => f.write_str("value is not natively encodable"),
            WireError::InvalidQueryHandle => f.write_str("invalid query handle"),
            WireError::InvalidMetadata => f.write_str("invalid metadata"),
        }
    }
}

impl std::error::Error for WireError {}

/// The wire spelling of [`ErrorCode`], one variant per core code (spec `wire-format.md`, error
/// codes table).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WireErrorCode {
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
    ResponseBufferOverflow,
    SchedulerStopped,
    StorageUnavailable,
    NotPermitted,
    OutcomeUnknown,
}

impl From<ErrorCode> for WireErrorCode {
    fn from(code: ErrorCode) -> Self {
        match code {
            ErrorCode::SyntaxError => WireErrorCode::SyntaxError,
            ErrorCode::UnsupportedStatement => WireErrorCode::UnsupportedStatement,
            ErrorCode::UnsupportedVersion => WireErrorCode::UnsupportedVersion,
            ErrorCode::ResourceLimit => WireErrorCode::ResourceLimit,
            ErrorCode::UndefinedVariable => WireErrorCode::UndefinedVariable,
            ErrorCode::UnknownFunction => WireErrorCode::UnknownFunction,
            ErrorCode::InvalidQuery => WireErrorCode::InvalidQuery,
            ErrorCode::UnknownParameter => WireErrorCode::UnknownParameter,
            ErrorCode::InvalidArgument => WireErrorCode::InvalidArgument,
            ErrorCode::TypeError => WireErrorCode::TypeError,
            ErrorCode::DdlRequiresAutoCommit => WireErrorCode::DdlRequiresAutoCommit,
            ErrorCode::RequestTooLarge => WireErrorCode::RequestTooLarge,
            ErrorCode::WriteTooLarge => WireErrorCode::WriteTooLarge,
            ErrorCode::ArithmeticOverflow => WireErrorCode::ArithmeticOverflow,
            ErrorCode::CapacityError => WireErrorCode::CapacityError,
            ErrorCode::Cancelled => WireErrorCode::Cancelled,
            ErrorCode::DeadlineExceeded => WireErrorCode::DeadlineExceeded,
            ErrorCode::Busy => WireErrorCode::Busy,
            ErrorCode::DatabaseBusy => WireErrorCode::DatabaseBusy,
            ErrorCode::SchedulerAlreadyRunning => WireErrorCode::SchedulerAlreadyRunning,
            ErrorCode::SchedulerPanicked => WireErrorCode::SchedulerPanicked,
            ErrorCode::AlreadyServing => WireErrorCode::AlreadyServing,
            ErrorCode::InvalidConfiguration => WireErrorCode::InvalidConfiguration,
            ErrorCode::UnsupportedFile => WireErrorCode::UnsupportedFile,
            ErrorCode::MigrationRequired => WireErrorCode::MigrationRequired,
            ErrorCode::IoError => WireErrorCode::IoError,
            ErrorCode::CodecError => WireErrorCode::CodecError,
            ErrorCode::Corruption => WireErrorCode::Corruption,
            ErrorCode::NodeNotFound => WireErrorCode::NodeNotFound,
            ErrorCode::EdgeNotFound => WireErrorCode::EdgeNotFound,
            ErrorCode::MissingEndpoint => WireErrorCode::MissingEndpoint,
            ErrorCode::NodeHasEdges => WireErrorCode::NodeHasEdges,
            ErrorCode::IndexEncodingError => WireErrorCode::IndexEncodingError,
            ErrorCode::IndexAlreadyExists => WireErrorCode::IndexAlreadyExists,
            ErrorCode::IndexNotFound => WireErrorCode::IndexNotFound,
            ErrorCode::IndexJobNotFound => WireErrorCode::IndexJobNotFound,
            ErrorCode::InternalError => WireErrorCode::InternalError,
            ErrorCode::ResponseBufferOverflow => WireErrorCode::ResponseBufferOverflow,
            ErrorCode::SchedulerStopped => WireErrorCode::SchedulerStopped,
            ErrorCode::StorageUnavailable => WireErrorCode::StorageUnavailable,
            ErrorCode::NotPermitted => WireErrorCode::NotPermitted,
            ErrorCode::OutcomeUnknown => WireErrorCode::OutcomeUnknown,
        }
    }
}

impl From<WireErrorCode> for ErrorCode {
    fn from(code: WireErrorCode) -> Self {
        match code {
            WireErrorCode::SyntaxError => ErrorCode::SyntaxError,
            WireErrorCode::UnsupportedStatement => ErrorCode::UnsupportedStatement,
            WireErrorCode::UnsupportedVersion => ErrorCode::UnsupportedVersion,
            WireErrorCode::ResourceLimit => ErrorCode::ResourceLimit,
            WireErrorCode::UndefinedVariable => ErrorCode::UndefinedVariable,
            WireErrorCode::UnknownFunction => ErrorCode::UnknownFunction,
            WireErrorCode::InvalidQuery => ErrorCode::InvalidQuery,
            WireErrorCode::UnknownParameter => ErrorCode::UnknownParameter,
            WireErrorCode::InvalidArgument => ErrorCode::InvalidArgument,
            WireErrorCode::TypeError => ErrorCode::TypeError,
            WireErrorCode::DdlRequiresAutoCommit => ErrorCode::DdlRequiresAutoCommit,
            WireErrorCode::RequestTooLarge => ErrorCode::RequestTooLarge,
            WireErrorCode::WriteTooLarge => ErrorCode::WriteTooLarge,
            WireErrorCode::ArithmeticOverflow => ErrorCode::ArithmeticOverflow,
            WireErrorCode::CapacityError => ErrorCode::CapacityError,
            WireErrorCode::Cancelled => ErrorCode::Cancelled,
            WireErrorCode::DeadlineExceeded => ErrorCode::DeadlineExceeded,
            WireErrorCode::Busy => ErrorCode::Busy,
            WireErrorCode::DatabaseBusy => ErrorCode::DatabaseBusy,
            WireErrorCode::SchedulerAlreadyRunning => ErrorCode::SchedulerAlreadyRunning,
            WireErrorCode::SchedulerPanicked => ErrorCode::SchedulerPanicked,
            WireErrorCode::AlreadyServing => ErrorCode::AlreadyServing,
            WireErrorCode::InvalidConfiguration => ErrorCode::InvalidConfiguration,
            WireErrorCode::UnsupportedFile => ErrorCode::UnsupportedFile,
            WireErrorCode::MigrationRequired => ErrorCode::MigrationRequired,
            WireErrorCode::IoError => ErrorCode::IoError,
            WireErrorCode::CodecError => ErrorCode::CodecError,
            WireErrorCode::Corruption => ErrorCode::Corruption,
            WireErrorCode::NodeNotFound => ErrorCode::NodeNotFound,
            WireErrorCode::EdgeNotFound => ErrorCode::EdgeNotFound,
            WireErrorCode::MissingEndpoint => ErrorCode::MissingEndpoint,
            WireErrorCode::NodeHasEdges => ErrorCode::NodeHasEdges,
            WireErrorCode::IndexEncodingError => ErrorCode::IndexEncodingError,
            WireErrorCode::IndexAlreadyExists => ErrorCode::IndexAlreadyExists,
            WireErrorCode::IndexNotFound => ErrorCode::IndexNotFound,
            WireErrorCode::IndexJobNotFound => ErrorCode::IndexJobNotFound,
            WireErrorCode::InternalError => ErrorCode::InternalError,
            WireErrorCode::ResponseBufferOverflow => ErrorCode::ResponseBufferOverflow,
            WireErrorCode::SchedulerStopped => ErrorCode::SchedulerStopped,
            WireErrorCode::StorageUnavailable => ErrorCode::StorageUnavailable,
            WireErrorCode::NotPermitted => ErrorCode::NotPermitted,
            WireErrorCode::OutcomeUnknown => ErrorCode::OutcomeUnknown,
        }
    }
}
