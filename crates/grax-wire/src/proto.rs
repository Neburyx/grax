//! Hand-authored prost mirror of `crates/grax-server/proto/grax.proto` (package `grax.v1`).
//!
//! `grax-server/build.rs` maps `.grax.v1` onto this module through `extern_path`, so the generated
//! tonic service uses these types directly. Names, tags and attributes follow what prost-build
//! would emit; `tests/proto_tags.rs` proves every tag against the `.proto`.

use std::collections::BTreeMap;
use std::convert::Infallible;

use grax_core::{DatabaseId, EdgeId, NodeId};

use crate::cell::deeper;
use crate::codec::{check_health_identity, check_readiness, check_storage_health};
use crate::plan::{canonical_time_coarse, NON_CANONICAL_TIME_COARSE};
use crate::{
    WireCancelRequest, WireCancelResponse, WireCapabilityAdvertisement, WireCapabilityEntry,
    WireCapabilityId, WireCapabilityMetadata, WireCell, WireConditionObserved, WireControlMetadata,
    WireEdge, WireEffectiveDeadline, WireError, WireErrorCode, WireExecutionMode,
    WireHealthResponse, WireIndexJobState, WireMemoryPressure, WireNode, WirePath, WirePlanArg,
    WirePlanDocument, WirePlanNode, WirePlanProfile, WireQueryHandle, WireReadiness,
    WireReadinessHold, WireReadinessReason, WireResponseBody, WireSchemaResponse, WireServiceState,
    WireStorageHealth, WireStorageHealthState, WireTerminalBody, WireTerminalEnvelope,
    WireTerminalReason, WireTerminalStats, WireVersion, MAX_CAPABILITY_ENTRIES,
    MAX_PARAMETER_BYTES, MAX_VALUE_BYTES,
};

pub use crate::proto_bound::{proto_request_memory_bound, ProtoRequest};
pub use crate::proto_params::{run_request_values, run_request_values_with_limit};

/// A statement-execution request (server-streaming `Run`).
#[derive(Clone, PartialEq, prost::Message)]
pub struct RunRequest {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
    #[prost(string, tag = "2")]
    pub statement: String,
    #[prost(message, repeated, tag = "3")]
    pub parameters: Vec<Parameter>,
    #[prost(enumeration = "ExecutionMode", tag = "4")]
    pub mode: i32,
    #[prost(message, optional, tag = "5")]
    pub query_handle: Option<QueryHandle>,
    #[prost(message, optional, tag = "6")]
    pub requested_deadline: Option<RequestedDeadline>,
}

/// One named request parameter.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Parameter {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(message, optional, tag = "2")]
    pub value: Option<Value>,
}

/// The execution lane a client requests; `Unspecified` (0) is rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ExecutionMode {
    Unspecified = 0,
    Auto = 1,
    Read = 2,
    Write = 3,
}

/// The unary `Schema`/`Health` request: nothing but the version envelope.
#[derive(Clone, PartialEq, prost::Message)]
pub struct AdminRequest {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
}

/// A single logical value; exactly one `kind` must be set.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Value {
    #[prost(oneof = "value::Kind", tags = "1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11")]
    pub kind: Option<value::Kind>,
}

/// The oneof of [`Value`].
pub mod value {
    /// The logical value case.
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Kind {
        #[prost(message, tag = "1")]
        NullValue(super::NullValue),
        #[prost(bool, tag = "2")]
        BoolValue(bool),
        #[prost(int64, tag = "3")]
        IntValue(i64),
        #[prost(double, tag = "4")]
        DoubleValue(f64),
        #[prost(string, tag = "5")]
        StringValue(String),
        #[prost(bytes = "vec", tag = "6")]
        BytesValue(Vec<u8>),
        #[prost(message, tag = "7")]
        ListValue(super::ListValue),
        #[prost(message, tag = "8")]
        MapValue(super::MapValue),
        #[prost(message, tag = "9")]
        Node(super::Node),
        #[prost(message, tag = "10")]
        Edge(super::Edge),
        #[prost(message, tag = "11")]
        Path(super::Path),
    }
}

/// An explicit logical null.
#[derive(Clone, PartialEq, prost::Message)]
pub struct NullValue {}

/// An ordered list of logical values.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ListValue {
    #[prost(message, repeated, tag = "1")]
    pub values: Vec<Value>,
}

/// A logical map as repeated entries, so duplicate keys are detectable.
#[derive(Clone, PartialEq, prost::Message)]
pub struct MapValue {
    #[prost(message, repeated, tag = "1")]
    pub entries: Vec<MapEntry>,
}

/// One logical map or property entry.
#[derive(Clone, PartialEq, prost::Message)]
pub struct MapEntry {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(message, optional, tag = "2")]
    pub value: Option<Value>,
}

/// The protobuf mirror of `WireQueryHandle`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct QueryHandle {
    #[prost(string, tag = "1")]
    pub value: String,
}

/// The protobuf mirror of `WireControlMetadata`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ControlMetadata {
    #[prost(message, repeated, tag = "1")]
    pub reserved: Vec<ControlMetadataEntry>,
}

/// One reserved control-metadata entry.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ControlMetadataEntry {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(string, tag = "2")]
    pub value: String,
}

/// The protobuf mirror of `WireRequestedDeadline`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct RequestedDeadline {
    #[prost(uint64, tag = "1")]
    pub timeout_ms: u64,
}

/// The protobuf mirror of `WireEffectiveDeadline`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct EffectiveDeadline {
    #[prost(uint64, tag = "1")]
    pub timeout_ms: u64,
    #[prost(bool, tag = "2")]
    pub clamped: bool,
}

/// The owner-cancel request of the `Cancel` RPC.
#[derive(Clone, PartialEq, prost::Message)]
pub struct CancelRequest {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
    #[prost(message, optional, tag = "2")]
    pub handle: Option<QueryHandle>,
    #[prost(message, optional, tag = "3")]
    pub control: Option<ControlMetadata>,
}

/// The protobuf mirror of `WireCancelResponse`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct CancelResponse {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
}

/// A graph node; `db` is the 16 big-endian bytes of the database UUID.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Node {
    #[prost(bytes = "vec", tag = "1")]
    pub db: Vec<u8>,
    #[prost(uint64, tag = "2")]
    pub id: u64,
    #[prost(string, repeated, tag = "3")]
    pub labels: Vec<String>,
    #[prost(message, repeated, tag = "4")]
    pub properties: Vec<MapEntry>,
}

/// A graph edge; `db` is the 16 big-endian bytes of the database UUID.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Edge {
    #[prost(bytes = "vec", tag = "1")]
    pub db: Vec<u8>,
    #[prost(uint64, tag = "2")]
    pub id: u64,
    #[prost(string, tag = "3")]
    pub r#type: String,
    #[prost(uint64, tag = "4")]
    pub src: u64,
    #[prost(uint64, tag = "5")]
    pub dst: u64,
    #[prost(message, repeated, tag = "6")]
    pub properties: Vec<MapEntry>,
}

/// A path; `edges.len() + 1 == nodes.len()` is checked by `value_to_wire_cell`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Path {
    #[prost(bytes = "vec", tag = "1")]
    pub db: Vec<u8>,
    #[prost(uint64, repeated, tag = "2")]
    pub nodes: Vec<u64>,
    #[prost(uint64, repeated, tag = "3")]
    pub edges: Vec<u64>,
}

/// The protobuf mirror of `WireCapabilityId`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct CapabilityId {
    #[prost(string, tag = "1")]
    pub value: String,
}

/// One reserved capability-metadata entry.
#[derive(Clone, PartialEq, prost::Message)]
pub struct CapabilityMetadataEntry {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(string, tag = "2")]
    pub value: String,
}

/// The protobuf mirror of `WireCapabilityMetadata`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct CapabilityMetadata {
    #[prost(message, repeated, tag = "1")]
    pub reserved: Vec<CapabilityMetadataEntry>,
}

/// The protobuf mirror of `WireCapabilityEntry`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct CapabilityEntry {
    #[prost(message, optional, tag = "1")]
    pub id: Option<CapabilityId>,
    #[prost(message, optional, tag = "2")]
    pub metadata: Option<CapabilityMetadata>,
}

/// The protobuf mirror of `WireCapabilityAdvertisement`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct CapabilityAdvertisement {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
    #[prost(message, repeated, tag = "2")]
    pub entries: Vec<CapabilityEntry>,
}

/// The durable terminal-completion cause; `Unspecified` (0) is rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum TerminalReason {
    Unspecified = 0,
    Deadline = 1,
    Cancelled = 2,
    Disconnect = 3,
    AdministrativeTermination = 4,
    CommitCritical = 5,
}

/// The protobuf mirror of `WireTerminalStats`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct TerminalStats {
    #[prost(uint64, tag = "1")]
    pub rows_returned: u64,
}

/// The protobuf mirror of the `WireTerminalBody::Error` case.
#[derive(Clone, PartialEq, prost::Message)]
pub struct TerminalError {
    #[prost(enumeration = "ErrorCode", tag = "1")]
    pub code: i32,
    #[prost(string, tag = "2")]
    pub message: String,
}

/// The protobuf mirror of the `WireTerminalBody::Reason` case.
#[derive(Clone, PartialEq, prost::Message)]
pub struct TerminalReasonBody {
    #[prost(enumeration = "TerminalReason", tag = "1")]
    pub reason: i32,
    #[prost(message, optional, tag = "2")]
    pub stats: Option<TerminalStats>,
}

/// The protobuf mirror of `WireTerminalEnvelope`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct TerminalEnvelope {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
    #[prost(message, optional, tag = "2")]
    pub handle: Option<QueryHandle>,
    #[prost(message, optional, tag = "3")]
    pub effective_deadline: Option<EffectiveDeadline>,
    #[prost(oneof = "terminal_envelope::Body", tags = "4, 5, 6")]
    pub body: Option<terminal_envelope::Body>,
}

/// The oneof of [`TerminalEnvelope`].
pub mod terminal_envelope {
    /// The terminal completion: clean, a sanitized error, or a reason.
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Body {
        #[prost(message, tag = "4")]
        Clean(super::TerminalStats),
        #[prost(message, tag = "5")]
        Error(super::TerminalError),
        #[prost(message, tag = "6")]
        Reason(super::TerminalReasonBody),
    }
}

/// One `Run` stream record.
#[derive(Clone, PartialEq, prost::Message)]
pub struct RowBatch {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
    #[prost(message, optional, tag = "9")]
    pub handle: Option<QueryHandle>,
    #[prost(oneof = "row_batch::Body", tags = "2, 3, 4, 5, 6, 7, 8")]
    pub body: Option<row_batch::Body>,
}

/// The oneof of [`RowBatch`].
pub mod row_batch {
    /// The record kind.
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Body {
        #[prost(message, tag = "2")]
        Header(super::RunHeader),
        #[prost(message, tag = "3")]
        Rows(super::Rows),
        #[prost(message, tag = "4")]
        Terminal(super::TerminalEnvelope),
        #[prost(message, tag = "5")]
        WriteResult(super::WriteResult),
        #[prost(message, tag = "6")]
        DdlResult(super::DdlResult),
        #[prost(message, tag = "7")]
        Plan(super::PlanDocument),
        #[prost(message, tag = "8")]
        Committed(super::Committed),
    }
}

/// The first `Run` record: the ordered column names.
#[derive(Clone, PartialEq, prost::Message)]
pub struct RunHeader {
    #[prost(string, repeated, tag = "1")]
    pub columns: Vec<String>,
}

/// One result row, aligned to the header columns.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Row {
    #[prost(message, repeated, tag = "1")]
    pub values: Vec<Value>,
}

/// A bounded chunk of result rows.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Rows {
    #[prost(message, repeated, tag = "1")]
    pub rows: Vec<Row>,
}

/// A write's terminal tabular result.
#[derive(Clone, PartialEq, prost::Message)]
pub struct WriteResult {
    #[prost(string, repeated, tag = "1")]
    pub columns: Vec<String>,
    #[prost(message, repeated, tag = "2")]
    pub rows: Vec<Row>,
    #[prost(uint64, tag = "3")]
    pub rows_returned: u64,
}

/// The asynchronous index-DDL registration result.
#[derive(Clone, PartialEq, prost::Message)]
pub struct DdlResult {
    #[prost(uint32, tag = "1")]
    pub job_id: u32,
    #[prost(uint32, tag = "2")]
    pub index_id: u32,
    #[prost(uint32, tag = "3")]
    pub generation: u32,
    #[prost(enumeration = "IndexJobState", tag = "4")]
    pub state: i32,
}

/// The durable index-job lifecycle state; `Unspecified` (0) is rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum IndexJobState {
    Unspecified = 0,
    Building = 1,
    Online = 2,
    Failed = 3,
    Cancelled = 4,
    Dropping = 5,
    Removed = 6,
}

/// A payload-free acknowledgement that a mutation durably committed.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Committed {}

/// An EXPLAIN or PROFILE plan document.
#[derive(Clone, PartialEq, prost::Message)]
pub struct PlanDocument {
    #[prost(message, repeated, tag = "1")]
    pub segments: Vec<PlanNode>,
}

/// One plan operator.
#[derive(Clone, PartialEq, prost::Message)]
pub struct PlanNode {
    #[prost(uint64, tag = "1")]
    pub id: u64,
    #[prost(string, tag = "2")]
    pub name: String,
    #[prost(message, repeated, tag = "3")]
    pub args: Vec<PlanArg>,
    #[prost(message, repeated, tag = "4")]
    pub children: Vec<PlanNode>,
    #[prost(message, optional, tag = "5")]
    pub profile: Option<PlanProfile>,
}

/// One named operator argument.
#[derive(Clone, PartialEq, prost::Message)]
pub struct PlanArg {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub value: String,
}

/// PROFILE counters; `time_coarse` is a canonical decimal total-nanoseconds string.
#[derive(Clone, PartialEq, prost::Message)]
pub struct PlanProfile {
    #[prost(uint64, tag = "1")]
    pub rows: u64,
    #[prost(uint64, tag = "2")]
    pub work: u64,
    #[prost(string, tag = "3")]
    pub time_coarse: String,
}

/// The `Schema` RPC response.
#[derive(Clone, PartialEq, prost::Message)]
pub struct SchemaResponse {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
    #[prost(string, repeated, tag = "2")]
    pub labels: Vec<String>,
    #[prost(string, repeated, tag = "3")]
    pub relationship_types: Vec<String>,
    #[prost(string, repeated, tag = "4")]
    pub property_keys: Vec<String>,
}

/// The `Health` RPC response.
#[derive(Clone, PartialEq, prost::Message)]
pub struct HealthResponse {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
    #[prost(enumeration = "ServiceState", tag = "2")]
    pub state: i32,
    #[prost(uint64, tag = "3")]
    pub active_reads: u64,
    #[prost(uint64, tag = "4")]
    pub active_writes: u64,
    #[prost(uint64, tag = "5")]
    pub read_queue_depth: u64,
    #[prost(uint64, tag = "6")]
    pub reserved_bytes: u64,
    #[prost(uint64, tag = "7")]
    pub scheduler_id: u64,
    #[prost(uint64, tag = "8")]
    pub config_fingerprint: u64,
    #[prost(message, optional, tag = "9")]
    pub capabilities: Option<CapabilityAdvertisement>,
    #[prost(string, tag = "10")]
    pub storage_engine: String,
    #[prost(uint32, tag = "11")]
    pub schema_version: u32,
    #[prost(string, tag = "12")]
    pub build_version: String,
    #[prost(message, optional, tag = "13")]
    pub storage_health: Option<StorageHealth>,
    #[prost(enumeration = "MemoryPressure", tag = "14")]
    pub memory_pressure: i32,
    #[prost(enumeration = "Readiness", tag = "15")]
    pub readiness: i32,
    #[prost(enumeration = "ReadinessReason", repeated, tag = "16")]
    pub reasons: Vec<i32>,
    #[prost(uint64, tag = "17")]
    pub generation: u64,
    #[prost(message, repeated, tag = "18")]
    pub holds: Vec<ReadinessHold>,
}

/// A held condition, in [`HealthResponse`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct ReadinessHold {
    #[prost(enumeration = "ReadinessReason", tag = "1")]
    pub reason: i32,
    #[prost(enumeration = "ConditionObserved", tag = "2")]
    pub condition_observed: i32,
    #[prost(uint64, tag = "3")]
    pub remaining_ms: u64,
}

/// What was last observed of a held condition; `Unspecified` (0) is rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ConditionObserved {
    Unspecified = 0,
    Absent = 1,
    Unknown = 2,
}

/// Whether the server should be given work; `Unspecified` (0) is rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum Readiness {
    Unspecified = 0,
    Ready = 1,
    Degraded = 2,
    NotReady = 3,
}

/// A condition against readiness, most severe first; `Unspecified` (0) is rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ReadinessReason {
    Unspecified = 0,
    LifecycleFailed = 1,
    Stopped = 2,
    Stopping = 3,
    Draining = 4,
    StorageFailed = 5,
    WriteUnavailable = 6,
    WriteCheckFailing = 7,
    ReadCheckFailing = 8,
    StorageUnknown = 9,
    WriterStopped = 10,
    SchedulerStopped = 11,
    Stalled = 12,
    MemoryPressure = 13,
    SchedulerFailing = 14,
    Maintenance = 15,
}

/// The `storage_health` member of [`HealthResponse`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct StorageHealth {
    #[prost(enumeration = "StorageHealthState", tag = "1")]
    pub state: i32,
    #[prost(enumeration = "StorageHealthState", optional, tag = "2")]
    pub observed_state: Option<i32>,
    #[prost(uint64, optional, tag = "3")]
    pub observed_age_ms: Option<u64>,
    #[prost(uint64, optional, tag = "4")]
    pub background_errors: Option<u64>,
}

/// A store's health; `Unspecified` (0) is rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum StorageHealthState {
    Unspecified = 0,
    Healthy = 1,
    Stalled = 2,
    Unknown = 3,
    WriteUnavailable = 4,
    Failed = 5,
}

/// Whether memory is under pressure; `Unspecified` (0) is rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum MemoryPressure {
    Unspecified = 0,
    Clear = 1,
    Pressured = 2,
    Unknown = 3,
}

/// The service lifecycle state; `Unspecified` (0) is rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ServiceState {
    Unspecified = 0,
    Running = 1,
    Draining = 2,
    Stopping = 3,
    Stopped = 4,
    Failed = 5,
}

/// The error carried in a `tonic::Status` details payload.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ErrorDetail {
    #[prost(uint32, tag = "1")]
    pub format_version: u32,
    #[prost(enumeration = "ErrorCode", tag = "2")]
    pub code: i32,
    #[prost(string, tag = "3")]
    pub message: String,
    #[prost(message, optional, tag = "4")]
    pub partial_plan: Option<PlanDocument>,
}

/// The stable, nonzero protobuf error code; `Unspecified` (0) is never emitted and is rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ErrorCode {
    Unspecified = 0,
    SyntaxError = 1,
    UnsupportedStatement = 2,
    UnsupportedVersion = 3,
    ResourceLimit = 4,
    UndefinedVariable = 5,
    UnknownFunction = 6,
    InvalidQuery = 7,
    UnknownParameter = 8,
    InvalidArgument = 9,
    TypeError = 10,
    DdlRequiresAutoCommit = 11,
    RequestTooLarge = 12,
    WriteTooLarge = 13,
    ArithmeticOverflow = 14,
    CapacityError = 15,
    Cancelled = 16,
    DeadlineExceeded = 17,
    Busy = 18,
    DatabaseBusy = 19,
    SchedulerAlreadyRunning = 20,
    SchedulerPanicked = 21,
    AlreadyServing = 22,
    InvalidConfiguration = 23,
    UnsupportedFile = 24,
    MigrationRequired = 25,
    IoError = 26,
    CodecError = 27,
    Corruption = 28,
    NodeNotFound = 29,
    EdgeNotFound = 30,
    MissingEndpoint = 31,
    NodeHasEdges = 32,
    IndexEncodingError = 33,
    IndexAlreadyExists = 34,
    IndexNotFound = 35,
    IndexJobNotFound = 36,
    InternalError = 37,
    ResponseBufferOverflow = 38,
    SchedulerStopped = 39,
    StorageUnavailable = 40,
    NotPermitted = 41,
    OutcomeUnknown = 42,
}

// ---------------------------------------------------------------------------------------------
// Scalar, enum, handle and deadline conversions
// ---------------------------------------------------------------------------------------------

/// The protobuf code of a wire error code. Wildcard-free, so a new code fails to compile here.
pub fn wire_error_code_to_proto(code: WireErrorCode) -> ErrorCode {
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

/// The wire error code of a protobuf code; `Unspecified` is never emitted, so it is rejected.
pub fn proto_error_code_to_wire(code: ErrorCode) -> Result<WireErrorCode, WireError> {
    Ok(match code {
        ErrorCode::Unspecified => return Err(WireError::UnknownEnum),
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
    })
}

/// A `RunRequest.mode`; `Unspecified` and unknown discriminants are rejected, never defaulted.
pub fn proto_execution_mode(mode: i32) -> Result<WireExecutionMode, WireError> {
    match ExecutionMode::try_from(mode).map_err(|_| WireError::UnknownEnum)? {
        ExecutionMode::Unspecified => Err(WireError::UnknownEnum),
        ExecutionMode::Auto => Ok(WireExecutionMode::Auto),
        ExecutionMode::Read => Ok(WireExecutionMode::Read),
        ExecutionMode::Write => Ok(WireExecutionMode::Write),
    }
}

/// An index-job state; `Unspecified` is rejected.
pub fn proto_job_state_to_wire(state: IndexJobState) -> Result<WireIndexJobState, WireError> {
    match state {
        IndexJobState::Unspecified => Err(WireError::UnknownEnum),
        IndexJobState::Building => Ok(WireIndexJobState::Building),
        IndexJobState::Online => Ok(WireIndexJobState::Online),
        IndexJobState::Failed => Ok(WireIndexJobState::Failed),
        IndexJobState::Cancelled => Ok(WireIndexJobState::Cancelled),
        IndexJobState::Dropping => Ok(WireIndexJobState::Dropping),
        IndexJobState::Removed => Ok(WireIndexJobState::Removed),
    }
}

/// A query handle under the JSON format's canonical-form rule.
pub fn proto_query_handle_to_wire(handle: &QueryHandle) -> Result<WireQueryHandle, WireError> {
    WireQueryHandle::parse(&handle.value)
}

/// The protobuf form of a query handle.
pub fn wire_query_handle_to_proto(handle: &WireQueryHandle) -> QueryHandle {
    QueryHandle {
        value: handle.as_str().to_owned(),
    }
}

/// The wire form of an effective deadline.
pub fn proto_effective_deadline_to_wire(deadline: &EffectiveDeadline) -> WireEffectiveDeadline {
    WireEffectiveDeadline {
        timeout_ms: deadline.timeout_ms,
        clamped: deadline.clamped,
    }
}

/// The protobuf form of an effective deadline.
pub fn wire_effective_deadline_to_proto(deadline: &WireEffectiveDeadline) -> EffectiveDeadline {
    EffectiveDeadline {
        timeout_ms: deadline.timeout_ms,
        clamped: deadline.clamped,
    }
}

// ---------------------------------------------------------------------------------------------
// Value conversions (spec :642-679)
// ---------------------------------------------------------------------------------------------

/// A cell under one value's limits (a request's parameters have their own: see
/// [`run_request_params`]): depth, then protobuf size, then structure (U-48). Depth goes first
/// because `encoded_len` recurses without a bound.
pub fn value_to_wire_cell(value: &Value) -> Result<WireCell, WireError> {
    check_depth(value, 0)?;
    if prost::Message::encoded_len(value) > MAX_VALUE_BYTES {
        return Err(WireError::ValueTooLarge);
    }
    value_to_cell(value)
}

/// The limits of a request parameter, checked before its structure: depth, then size. A list or map
/// may take `max_bytes`, never less than `MAX_VALUE_BYTES`; everything else, at the top or inside,
/// stays within that.
pub(crate) fn check_parameter(value: &Value, max_bytes: usize) -> Result<(), WireError> {
    check_depth(value, 0)?;
    if prost::Message::encoded_len(value) > max_bytes.max(MAX_VALUE_BYTES) {
        return Err(WireError::ValueTooLarge);
    }
    check_parameter_parts(value)
}

/// Measures only what is not a list or a map, and each map key as a text, so no level is measured
/// again for each level above it.
fn check_parameter_parts(value: &Value) -> Result<(), WireError> {
    match &value.kind {
        Some(value::Kind::ListValue(list)) => {
            list.values.iter().try_for_each(check_parameter_parts)
        }
        Some(value::Kind::MapValue(map)) => map.entries.iter().try_for_each(|entry| {
            let key = entry.key.len();
            if 1 + prost::length_delimiter_len(key) + key > MAX_VALUE_BYTES {
                return Err(WireError::ValueTooLarge);
            }
            entry.value.as_ref().map_or(Ok(()), check_parameter_parts)
        }),
        _ if prost::Message::encoded_len(value) > MAX_VALUE_BYTES => Err(WireError::ValueTooLarge),
        _ => Ok(()),
    }
}

/// The protobuf form of a cell; total, with maps and properties in ascending key order.
pub fn wire_cell_to_value(cell: &WireCell) -> Value {
    let kind = match cell {
        WireCell::Null => value::Kind::NullValue(NullValue {}),
        WireCell::Bool(b) => value::Kind::BoolValue(*b),
        WireCell::Int(n) => value::Kind::IntValue(*n),
        WireCell::Float(f) => value::Kind::DoubleValue(*f),
        WireCell::Str(s) => value::Kind::StringValue(s.clone()),
        WireCell::Bytes(bytes) => value::Kind::BytesValue(bytes.clone()),
        WireCell::List(items) => value::Kind::ListValue(ListValue {
            values: items.iter().map(wire_cell_to_value).collect(),
        }),
        WireCell::Map(map) => value::Kind::MapValue(MapValue {
            entries: map_to_entries(map),
        }),
        WireCell::Node(node) => value::Kind::Node(Node {
            db: node.db.0.to_be_bytes().to_vec(),
            id: node.id.0,
            labels: node.labels.clone(),
            properties: map_to_entries(&node.props),
        }),
        WireCell::Edge(edge) => value::Kind::Edge(Edge {
            db: edge.db.0.to_be_bytes().to_vec(),
            id: edge.id.0,
            r#type: edge.ty.clone(),
            src: edge.src.0,
            dst: edge.dst.0,
            properties: map_to_entries(&edge.props),
        }),
        WireCell::Path(path) => value::Kind::Path(Path {
            db: path.db.0.to_be_bytes().to_vec(),
            nodes: path.nodes.iter().map(|id| id.0).collect(),
            edges: path.edges.iter().map(|id| id.0).collect(),
        }),
    };
    Value { kind: Some(kind) }
}

/// Every value of a result row, each checked as a top-level cell.
pub fn row_to_wire_cells(row: &Row) -> Result<Vec<WireCell>, WireError> {
    row.values.iter().map(value_to_wire_cell).collect()
}

/// The named parameters of a `RunRequest`, each held to the depth and size limits of a request
/// parameter (enforced here, not by `convert_wire_params`); a repeated name is `DuplicateKey`.
pub fn run_request_params(request: &RunRequest) -> Result<BTreeMap<String, WireCell>, WireError> {
    run_request_params_with_limit(request, MAX_PARAMETER_BYTES)
}

/// [`run_request_params`] with another size limit for a list or map parameter; a limit below
/// `MAX_VALUE_BYTES` acts as that.
pub fn run_request_params_with_limit(
    request: &RunRequest,
    max_parameter_bytes: usize,
) -> Result<BTreeMap<String, WireCell>, WireError> {
    let mut params = BTreeMap::new();
    for parameter in &request.parameters {
        let value = parameter.value.as_ref().ok_or(WireError::InvalidEnvelope)?;
        check_parameter(value, max_parameter_bytes)?;
        let cell = value_to_cell(value)?;
        if params.insert(parameter.name.clone(), cell).is_some() {
            return Err(WireError::DuplicateKey);
        }
    }
    Ok(params)
}

/// The depth preflight. Absent `kind` and `MapEntry.value` are left to the structure pass.
fn check_depth(value: &Value, depth: usize) -> Result<(), WireError> {
    let entries = match &value.kind {
        Some(value::Kind::ListValue(list)) => {
            return list
                .values
                .iter()
                .try_for_each(|item| check_depth(item, deeper(depth)?));
        }
        Some(value::Kind::MapValue(MapValue { entries }))
        | Some(value::Kind::Node(Node {
            properties: entries,
            ..
        }))
        | Some(value::Kind::Edge(Edge {
            properties: entries,
            ..
        })) => entries,
        Some(
            value::Kind::NullValue(_)
            | value::Kind::BoolValue(_)
            | value::Kind::IntValue(_)
            | value::Kind::DoubleValue(_)
            | value::Kind::StringValue(_)
            | value::Kind::BytesValue(_)
            | value::Kind::Path(_),
        )
        | None => return Ok(()),
    };
    entries
        .iter()
        .filter_map(|entry| entry.value.as_ref())
        .try_for_each(|item| check_depth(item, deeper(depth)?))
}

fn value_to_cell(value: &Value) -> Result<WireCell, WireError> {
    Ok(
        match value.kind.as_ref().ok_or(WireError::InvalidEnvelope)? {
            value::Kind::NullValue(_) => WireCell::Null,
            value::Kind::BoolValue(b) => WireCell::Bool(*b),
            value::Kind::IntValue(n) => WireCell::Int(*n),
            value::Kind::DoubleValue(f) => WireCell::Float(*f),
            value::Kind::StringValue(s) => WireCell::Str(s.clone()),
            value::Kind::BytesValue(bytes) => WireCell::Bytes(bytes.clone()),
            value::Kind::ListValue(list) => WireCell::List(
                list.values
                    .iter()
                    .map(value_to_cell)
                    .collect::<Result<_, _>>()?,
            ),
            value::Kind::MapValue(map) => WireCell::Map(entries_to_map(&map.entries)?),
            value::Kind::Node(node) => WireCell::Node(WireNode {
                db: database_id(&node.db)?,
                id: NodeId(node.id),
                labels: node.labels.clone(),
                props: entries_to_map(&node.properties)?,
            }),
            value::Kind::Edge(edge) => WireCell::Edge(WireEdge {
                db: database_id(&edge.db)?,
                id: EdgeId(edge.id),
                ty: edge.r#type.clone(),
                src: NodeId(edge.src),
                dst: NodeId(edge.dst),
                props: entries_to_map(&edge.properties)?,
            }),
            value::Kind::Path(path) => {
                if path.edges.len() + 1 != path.nodes.len() {
                    return Err(WireError::InvalidEntity);
                }
                WireCell::Path(WirePath {
                    db: database_id(&path.db)?,
                    nodes: path.nodes.iter().copied().map(NodeId).collect(),
                    edges: path.edges.iter().copied().map(EdgeId).collect(),
                })
            }
        },
    )
}

/// Entries in any order; a repeated key or an absent value is rejected.
fn entries_to_map(entries: &[MapEntry]) -> Result<BTreeMap<String, WireCell>, WireError> {
    let mut map = BTreeMap::new();
    for entry in entries {
        let value = entry.value.as_ref().ok_or(WireError::InvalidEnvelope)?;
        if map
            .insert(entry.key.clone(), value_to_cell(value)?)
            .is_some()
        {
            return Err(WireError::DuplicateKey);
        }
    }
    Ok(map)
}

fn map_to_entries(map: &BTreeMap<String, WireCell>) -> Vec<MapEntry> {
    map.iter()
        .map(|(key, cell)| MapEntry {
            key: key.clone(),
            value: Some(wire_cell_to_value(cell)),
        })
        .collect()
}

pub(crate) fn database_id(bytes: &[u8]) -> Result<DatabaseId, WireError> {
    <[u8; 16]>::try_from(bytes)
        .map(|bytes| DatabaseId(u128::from_be_bytes(bytes)))
        .map_err(|_| WireError::InvalidEntity)
}

// ---------------------------------------------------------------------------------------------
// Admin and control conversions (stamped on encode, version checked first on decode; U-49)
// ---------------------------------------------------------------------------------------------

/// The protobuf schema response, stamped `CURRENT`.
pub fn wire_schema_to_proto(schema: &WireSchemaResponse) -> SchemaResponse {
    SchemaResponse {
        format_version: WireVersion::CURRENT.0,
        labels: schema.labels.clone(),
        relationship_types: schema.relationship_types.clone(),
        property_keys: schema.property_keys.clone(),
    }
}

/// The protobuf health response; it and its advertisement are stamped `CURRENT`.
pub fn wire_health_to_proto(health: &WireHealthResponse) -> HealthResponse {
    HealthResponse {
        format_version: WireVersion::CURRENT.0,
        state: wire_service_state_to_proto(health.state) as i32,
        active_reads: health.active_reads,
        active_writes: health.active_writes,
        read_queue_depth: health.read_queue_depth,
        reserved_bytes: health.reserved_bytes,
        scheduler_id: health.scheduler_id,
        config_fingerprint: health.config_fingerprint,
        capabilities: Some(wire_capability_advertisement_to_proto(&health.capabilities)),
        storage_engine: health.storage_engine.clone(),
        schema_version: health.schema_version,
        build_version: health.build_version.clone(),
        storage_health: Some(wire_storage_health_to_proto(&health.storage_health)),
        memory_pressure: wire_memory_pressure_to_proto(health.memory_pressure) as i32,
        readiness: wire_readiness_to_proto(health.readiness) as i32,
        reasons: health
            .reasons
            .iter()
            .map(|&reason| wire_reason_to_proto(reason) as i32)
            .collect(),
        generation: health.generation,
        holds: health.holds.iter().map(wire_hold_to_proto).collect(),
    }
}

fn wire_hold_to_proto(hold: &WireReadinessHold) -> ReadinessHold {
    let observed = match hold.condition_observed {
        WireConditionObserved::Absent => ConditionObserved::Absent,
        WireConditionObserved::Unknown => ConditionObserved::Unknown,
    };
    ReadinessHold {
        reason: wire_reason_to_proto(hold.reason) as i32,
        condition_observed: observed as i32,
        remaining_ms: hold.remaining_ms,
    }
}

fn proto_hold_to_wire(hold: &ReadinessHold) -> Result<WireReadinessHold, WireError> {
    let observed =
        ConditionObserved::try_from(hold.condition_observed).map_err(|_| WireError::UnknownEnum)?;
    Ok(WireReadinessHold {
        reason: proto_reason_to_wire(hold.reason)?,
        condition_observed: match observed {
            ConditionObserved::Unspecified => return Err(WireError::UnknownEnum),
            ConditionObserved::Absent => WireConditionObserved::Absent,
            ConditionObserved::Unknown => WireConditionObserved::Unknown,
        },
        remaining_ms: hold.remaining_ms,
    })
}

fn wire_readiness_to_proto(readiness: WireReadiness) -> Readiness {
    match readiness {
        WireReadiness::Ready => Readiness::Ready,
        WireReadiness::Degraded => Readiness::Degraded,
        WireReadiness::NotReady => Readiness::NotReady,
    }
}

fn proto_readiness_to_wire(readiness: i32) -> Result<WireReadiness, WireError> {
    match Readiness::try_from(readiness).map_err(|_| WireError::UnknownEnum)? {
        Readiness::Unspecified => Err(WireError::UnknownEnum),
        Readiness::Ready => Ok(WireReadiness::Ready),
        Readiness::Degraded => Ok(WireReadiness::Degraded),
        Readiness::NotReady => Ok(WireReadiness::NotReady),
    }
}

fn wire_reason_to_proto(reason: WireReadinessReason) -> ReadinessReason {
    match reason {
        WireReadinessReason::LifecycleFailed => ReadinessReason::LifecycleFailed,
        WireReadinessReason::Stopped => ReadinessReason::Stopped,
        WireReadinessReason::Stopping => ReadinessReason::Stopping,
        WireReadinessReason::Draining => ReadinessReason::Draining,
        WireReadinessReason::StorageFailed => ReadinessReason::StorageFailed,
        WireReadinessReason::WriteUnavailable => ReadinessReason::WriteUnavailable,
        WireReadinessReason::WriteCheckFailing => ReadinessReason::WriteCheckFailing,
        WireReadinessReason::ReadCheckFailing => ReadinessReason::ReadCheckFailing,
        WireReadinessReason::StorageUnknown => ReadinessReason::StorageUnknown,
        WireReadinessReason::Maintenance => ReadinessReason::Maintenance,
        WireReadinessReason::WriterStopped => ReadinessReason::WriterStopped,
        WireReadinessReason::SchedulerStopped => ReadinessReason::SchedulerStopped,
        WireReadinessReason::Stalled => ReadinessReason::Stalled,
        WireReadinessReason::MemoryPressure => ReadinessReason::MemoryPressure,
        WireReadinessReason::SchedulerFailing => ReadinessReason::SchedulerFailing,
    }
}

fn proto_reason_to_wire(reason: i32) -> Result<WireReadinessReason, WireError> {
    match ReadinessReason::try_from(reason).map_err(|_| WireError::UnknownEnum)? {
        ReadinessReason::Unspecified => Err(WireError::UnknownEnum),
        ReadinessReason::LifecycleFailed => Ok(WireReadinessReason::LifecycleFailed),
        ReadinessReason::Stopped => Ok(WireReadinessReason::Stopped),
        ReadinessReason::Stopping => Ok(WireReadinessReason::Stopping),
        ReadinessReason::Draining => Ok(WireReadinessReason::Draining),
        ReadinessReason::StorageFailed => Ok(WireReadinessReason::StorageFailed),
        ReadinessReason::WriteUnavailable => Ok(WireReadinessReason::WriteUnavailable),
        ReadinessReason::WriteCheckFailing => Ok(WireReadinessReason::WriteCheckFailing),
        ReadinessReason::ReadCheckFailing => Ok(WireReadinessReason::ReadCheckFailing),
        ReadinessReason::StorageUnknown => Ok(WireReadinessReason::StorageUnknown),
        ReadinessReason::Maintenance => Ok(WireReadinessReason::Maintenance),
        ReadinessReason::WriterStopped => Ok(WireReadinessReason::WriterStopped),
        ReadinessReason::SchedulerStopped => Ok(WireReadinessReason::SchedulerStopped),
        ReadinessReason::Stalled => Ok(WireReadinessReason::Stalled),
        ReadinessReason::MemoryPressure => Ok(WireReadinessReason::MemoryPressure),
        ReadinessReason::SchedulerFailing => Ok(WireReadinessReason::SchedulerFailing),
    }
}

fn wire_storage_health_to_proto(health: &WireStorageHealth) -> StorageHealth {
    let state = |state| wire_storage_health_state_to_proto(state) as i32;
    StorageHealth {
        state: state(health.state),
        observed_state: health.observed_state.map(state),
        observed_age_ms: health.observed_age_ms,
        background_errors: health.background_errors,
    }
}

fn proto_storage_health_to_wire(health: &StorageHealth) -> Result<WireStorageHealth, WireError> {
    let health = WireStorageHealth {
        state: proto_storage_health_state_to_wire(health.state)?,
        observed_state: health
            .observed_state
            .map(proto_storage_health_state_to_wire)
            .transpose()?,
        observed_age_ms: health.observed_age_ms,
        background_errors: health.background_errors,
    };
    check_storage_health(&health)?;
    Ok(health)
}

fn wire_storage_health_state_to_proto(state: WireStorageHealthState) -> StorageHealthState {
    match state {
        WireStorageHealthState::Healthy => StorageHealthState::Healthy,
        WireStorageHealthState::Stalled => StorageHealthState::Stalled,
        WireStorageHealthState::Unknown => StorageHealthState::Unknown,
        WireStorageHealthState::WriteUnavailable => StorageHealthState::WriteUnavailable,
        WireStorageHealthState::Failed => StorageHealthState::Failed,
    }
}

fn proto_storage_health_state_to_wire(state: i32) -> Result<WireStorageHealthState, WireError> {
    match StorageHealthState::try_from(state).map_err(|_| WireError::UnknownEnum)? {
        StorageHealthState::Unspecified => Err(WireError::UnknownEnum),
        StorageHealthState::Healthy => Ok(WireStorageHealthState::Healthy),
        StorageHealthState::Stalled => Ok(WireStorageHealthState::Stalled),
        StorageHealthState::Unknown => Ok(WireStorageHealthState::Unknown),
        StorageHealthState::WriteUnavailable => Ok(WireStorageHealthState::WriteUnavailable),
        StorageHealthState::Failed => Ok(WireStorageHealthState::Failed),
    }
}

fn wire_memory_pressure_to_proto(pressure: WireMemoryPressure) -> MemoryPressure {
    match pressure {
        WireMemoryPressure::Clear => MemoryPressure::Clear,
        WireMemoryPressure::Pressured => MemoryPressure::Pressured,
        WireMemoryPressure::Unknown => MemoryPressure::Unknown,
    }
}

fn proto_memory_pressure_to_wire(pressure: i32) -> Result<WireMemoryPressure, WireError> {
    match MemoryPressure::try_from(pressure).map_err(|_| WireError::UnknownEnum)? {
        MemoryPressure::Unspecified => Err(WireError::UnknownEnum),
        MemoryPressure::Clear => Ok(WireMemoryPressure::Clear),
        MemoryPressure::Pressured => Ok(WireMemoryPressure::Pressured),
        MemoryPressure::Unknown => Ok(WireMemoryPressure::Unknown),
    }
}

/// A health response. Unlike JSON's absent member, protobuf `capabilities` is required
/// (`grax.proto:156`, U-47); it is decoded before `state`, as `decode_health_response` does.
pub fn proto_health_to_wire(health: &HealthResponse) -> Result<WireHealthResponse, WireError> {
    check_version(health.format_version)?;
    let capabilities = proto_to_capability_advertisement(
        health
            .capabilities
            .as_ref()
            .ok_or(WireError::InvalidEnvelope)?,
    )?;
    let health = WireHealthResponse {
        format_version: WireVersion::CURRENT,
        state: proto_service_state_to_wire(health.state)?,
        active_reads: health.active_reads,
        active_writes: health.active_writes,
        read_queue_depth: health.read_queue_depth,
        reserved_bytes: health.reserved_bytes,
        scheduler_id: health.scheduler_id,
        config_fingerprint: health.config_fingerprint,
        capabilities,
        storage_engine: health.storage_engine.clone(),
        schema_version: health.schema_version,
        build_version: health.build_version.clone(),
        storage_health: proto_storage_health_to_wire(
            health
                .storage_health
                .as_ref()
                .ok_or(WireError::InvalidEnvelope)?,
        )?,
        memory_pressure: proto_memory_pressure_to_wire(health.memory_pressure)?,
        readiness: proto_readiness_to_wire(health.readiness)?,
        reasons: health
            .reasons
            .iter()
            .map(|&reason| proto_reason_to_wire(reason))
            .collect::<Result<_, _>>()?,
        generation: health.generation,
        holds: health
            .holds
            .iter()
            .map(proto_hold_to_wire)
            .collect::<Result<_, _>>()?,
    };
    check_health_identity(&health)?;
    check_readiness(health.readiness, &health.reasons, &health.holds)?;
    Ok(health)
}

/// The protobuf advertisement, stamped `CURRENT`, entries and metadata in ascending order.
pub fn wire_capability_advertisement_to_proto(
    advertisement: &WireCapabilityAdvertisement,
) -> CapabilityAdvertisement {
    CapabilityAdvertisement {
        format_version: WireVersion::CURRENT.0,
        entries: advertisement
            .entries()
            .iter()
            .map(|entry| CapabilityEntry {
                id: Some(CapabilityId {
                    value: entry.id.as_str().to_owned(),
                }),
                metadata: Some(CapabilityMetadata {
                    reserved: entry
                        .metadata
                        .reserved()
                        .iter()
                        .map(|(key, value)| CapabilityMetadataEntry {
                            key: key.clone(),
                            value: value.clone(),
                        })
                        .collect(),
                }),
            })
            .collect(),
    }
}

/// An advertisement under the strict JSON rules (U-39): version first, the count bound before any
/// entry, and ids strictly ascending (unsorted or repeated ids are refused, never sorted).
pub fn proto_to_capability_advertisement(
    advertisement: &CapabilityAdvertisement,
) -> Result<WireCapabilityAdvertisement, WireError> {
    check_version(advertisement.format_version)?;
    if advertisement.entries.len() > MAX_CAPABILITY_ENTRIES {
        return Err(WireError::InvalidMetadata);
    }
    let entries = advertisement
        .entries
        .iter()
        .map(capability_entry)
        .collect::<Result<Vec<_>, _>>()?;
    if entries.windows(2).any(|pair| pair[0].id >= pair[1].id) {
        return Err(WireError::InvalidMetadata);
    }
    WireCapabilityAdvertisement::new(entries)
}

/// An owner cancellation: version, then a canonical handle (absent is `InvalidQueryHandle`), then
/// the control metadata (absent is empty, U-51).
pub fn proto_to_cancel_request(request: &CancelRequest) -> Result<WireCancelRequest, WireError> {
    check_version(request.format_version)?;
    let handle = proto_query_handle_to_wire(
        request
            .handle
            .as_ref()
            .ok_or(WireError::InvalidQueryHandle)?,
    )?;
    let control = match &request.control {
        Some(control) => WireControlMetadata::new(reserved_map(
            control
                .reserved
                .iter()
                .map(|entry| (&entry.key, &entry.value)),
        )?)?,
        None => WireControlMetadata::default(),
    };
    Ok(WireCancelRequest {
        format_version: WireVersion::CURRENT,
        handle,
        control,
    })
}

/// A cancel acknowledgement; only its version is checked.
pub fn proto_to_cancel_response(
    response: &CancelResponse,
) -> Result<WireCancelResponse, WireError> {
    check_version(response.format_version)?;
    Ok(WireCancelResponse {
        format_version: WireVersion::CURRENT,
    })
}

/// The protobuf cancel request with its held version (consumers send unsupported ones on purpose);
/// `control` is always emitted (U-51).
pub fn wire_cancel_request_to_proto(request: &WireCancelRequest) -> CancelRequest {
    CancelRequest {
        format_version: request.format_version.0,
        handle: Some(wire_query_handle_to_proto(&request.handle)),
        control: Some(ControlMetadata {
            reserved: request
                .control
                .reserved()
                .iter()
                .map(|(key, value)| ControlMetadataEntry {
                    key: key.clone(),
                    value: value.clone(),
                })
                .collect(),
        }),
    }
}

/// The protobuf cancel acknowledgement, stamped `CURRENT`.
pub fn wire_cancel_response_to_proto(_response: &WireCancelResponse) -> CancelResponse {
    CancelResponse {
        format_version: WireVersion::CURRENT.0,
    }
}

fn check_version(version: u32) -> Result<(), WireError> {
    if WireVersion(version) == WireVersion::CURRENT {
        Ok(())
    } else {
        Err(WireError::UnsupportedVersion)
    }
}

/// Wildcard-free, so a new wire state fails to compile here (W3 holistic N1).
fn wire_service_state_to_proto(state: WireServiceState) -> ServiceState {
    match state {
        WireServiceState::Running => ServiceState::Running,
        WireServiceState::Draining => ServiceState::Draining,
        WireServiceState::Stopping => ServiceState::Stopping,
        WireServiceState::Stopped => ServiceState::Stopped,
        WireServiceState::Failed => ServiceState::Failed,
    }
}

/// Wildcard-free, so a new protobuf state fails to compile here (W3 holistic N1); `Unspecified`
/// and unknown discriminants are rejected, never defaulted.
fn proto_service_state_to_wire(state: i32) -> Result<WireServiceState, WireError> {
    match ServiceState::try_from(state).map_err(|_| WireError::UnknownEnum)? {
        ServiceState::Unspecified => Err(WireError::UnknownEnum),
        ServiceState::Running => Ok(WireServiceState::Running),
        ServiceState::Draining => Ok(WireServiceState::Draining),
        ServiceState::Stopping => Ok(WireServiceState::Stopping),
        ServiceState::Stopped => Ok(WireServiceState::Stopped),
        ServiceState::Failed => Ok(WireServiceState::Failed),
    }
}

/// `id` and `metadata` are required sub-messages (U-45); the id grammar is checked before the
/// metadata, as in the JSON entry decode.
fn capability_entry(entry: &CapabilityEntry) -> Result<WireCapabilityEntry, WireError> {
    let id = WireCapabilityId::parse(&entry.id.as_ref().ok_or(WireError::InvalidEnvelope)?.value)?;
    let metadata = entry.metadata.as_ref().ok_or(WireError::InvalidEnvelope)?;
    Ok(WireCapabilityEntry {
        id,
        metadata: WireCapabilityMetadata::new(reserved_map(
            metadata
                .reserved
                .iter()
                .map(|entry| (&entry.key, &entry.value)),
        )?)?,
    })
}

/// Metadata entries in any order (U-50); a repeated key is `DuplicateKey`. The caller's
/// constructor applies the bounds.
fn reserved_map<'a>(
    pairs: impl Iterator<Item = (&'a String, &'a String)>,
) -> Result<BTreeMap<String, String>, WireError> {
    let mut map = BTreeMap::new();
    for (key, value) in pairs {
        if map.insert(key.clone(), value.clone()).is_some() {
            return Err(WireError::DuplicateKey);
        }
    }
    Ok(map)
}

// ---------------------------------------------------------------------------------------------
// Terminal, plan and body conversions
// ---------------------------------------------------------------------------------------------

/// The protobuf terminal envelope, stamped `CURRENT`.
pub fn wire_terminal_envelope_to_proto(envelope: &WireTerminalEnvelope) -> TerminalEnvelope {
    let body = match &envelope.body {
        WireTerminalBody::Clean { stats } => terminal_envelope::Body::Clean(TerminalStats {
            rows_returned: stats.rows_returned,
        }),
        WireTerminalBody::Error { code, message } => {
            terminal_envelope::Body::Error(TerminalError {
                code: wire_error_code_to_proto(*code) as i32,
                message: message.clone(),
            })
        }
        WireTerminalBody::Reason { reason, stats } => {
            terminal_envelope::Body::Reason(TerminalReasonBody {
                reason: wire_terminal_reason_to_proto(*reason) as i32,
                stats: Some(TerminalStats {
                    rows_returned: stats.rows_returned,
                }),
            })
        }
    };
    TerminalEnvelope {
        format_version: WireVersion::CURRENT.0,
        handle: envelope.handle.as_ref().map(wire_query_handle_to_proto),
        effective_deadline: envelope
            .effective_deadline
            .as_ref()
            .map(wire_effective_deadline_to_proto),
        body: Some(body),
    }
}

/// A terminal envelope: version first; an absent handle is `None` (the logical handle is
/// optional), a present one must be canonical; the body oneof and a reason's `stats` are required.
pub fn proto_to_terminal_envelope(
    envelope: &TerminalEnvelope,
) -> Result<WireTerminalEnvelope, WireError> {
    check_version(envelope.format_version)?;
    let handle = envelope
        .handle
        .as_ref()
        .map(proto_query_handle_to_wire)
        .transpose()?;
    let body = match envelope.body.as_ref().ok_or(WireError::InvalidEnvelope)? {
        terminal_envelope::Body::Clean(stats) => WireTerminalBody::Clean {
            stats: WireTerminalStats {
                rows_returned: stats.rows_returned,
            },
        },
        terminal_envelope::Body::Error(error) => WireTerminalBody::Error {
            code: proto_error_code_to_wire(
                ErrorCode::try_from(error.code).map_err(|_| WireError::UnknownEnum)?,
            )?,
            message: error.message.clone(),
        },
        terminal_envelope::Body::Reason(body) => WireTerminalBody::Reason {
            reason: proto_terminal_reason_to_wire(body.reason)?,
            stats: WireTerminalStats {
                rows_returned: body
                    .stats
                    .as_ref()
                    .ok_or(WireError::InvalidEnvelope)?
                    .rows_returned,
            },
        },
    };
    Ok(WireTerminalEnvelope {
        format_version: WireVersion::CURRENT,
        handle,
        effective_deadline: envelope
            .effective_deadline
            .as_ref()
            .map(proto_effective_deadline_to_wire),
        body,
    })
}

/// A plan document: each root is depth 0 and deeper than `MAX_NESTING_DEPTH` is `NestingTooDeep`,
/// checked before a child is visited so the recursion stays bounded; `time_coarse` must be
/// canonical.
pub fn plan_document_to_wire(plan: &PlanDocument) -> Result<WirePlanDocument, WireError> {
    Ok(WirePlanDocument {
        segments: plan
            .segments
            .iter()
            .map(|root| plan_node_to_wire(root, 0))
            .collect::<Result<_, _>>()?,
    })
}

/// The terminal `RowBatch` of a buffered body, stamped `CURRENT` with no handle. Unchecked: cells
/// and plans are converted as held (the `_checked` variant bounds them). `Rows` has no protobuf
/// terminal of its own, so it becomes `WriteResult` like `Write`, with `rows_returned` copied from
/// the held stats, never recounted (U-46).
pub fn wire_body_to_terminal_row_batch(body: &WireResponseBody) -> RowBatch {
    match body_row_batch::<Infallible>(
        body,
        |cell| Ok(wire_cell_to_value(cell)),
        |plan| Ok(wire_plan_to_proto(plan)),
    ) {
        Ok(batch) => batch,
        Err(never) => match never {},
    }
}

/// The body converter shared by the unchecked and checked variants, so their arms cannot drift.
fn body_row_batch<E>(
    body: &WireResponseBody,
    cell: impl Fn(&WireCell) -> Result<Value, E>,
    plan: impl Fn(&WirePlanDocument) -> Result<PlanDocument, E>,
) -> Result<RowBatch, E> {
    let body = match body {
        WireResponseBody::Rows {
            columns,
            rows,
            stats,
        }
        | WireResponseBody::Write {
            columns,
            rows,
            stats,
        } => row_batch::Body::WriteResult(WriteResult {
            columns: columns.clone(),
            rows: rows
                .iter()
                .map(|row| {
                    Ok(Row {
                        values: row.iter().map(&cell).collect::<Result<_, E>>()?,
                    })
                })
                .collect::<Result<_, E>>()?,
            rows_returned: stats.rows_returned,
        }),
        WireResponseBody::Ddl {
            job_id,
            index_id,
            generation,
            state,
        } => row_batch::Body::DdlResult(DdlResult {
            job_id: *job_id,
            index_id: *index_id,
            generation: *generation,
            state: wire_job_state_to_proto(*state) as i32,
        }),
        WireResponseBody::Plan { plan: held } => row_batch::Body::Plan(plan(held)?),
        WireResponseBody::Committed => row_batch::Body::Committed(Committed {}),
    };
    Ok(RowBatch {
        format_version: WireVersion::CURRENT.0,
        handle: None,
        body: Some(body),
    })
}

/// Wildcard-free, so a new wire reason fails to compile here.
fn wire_terminal_reason_to_proto(reason: WireTerminalReason) -> TerminalReason {
    match reason {
        WireTerminalReason::Deadline => TerminalReason::Deadline,
        WireTerminalReason::Cancelled => TerminalReason::Cancelled,
        WireTerminalReason::Disconnect => TerminalReason::Disconnect,
        WireTerminalReason::AdministrativeTermination => TerminalReason::AdministrativeTermination,
        WireTerminalReason::CommitCritical => TerminalReason::CommitCritical,
    }
}

/// Wildcard-free, so a new protobuf reason fails to compile here; `Unspecified` and unknown
/// discriminants are rejected, never defaulted.
fn proto_terminal_reason_to_wire(reason: i32) -> Result<WireTerminalReason, WireError> {
    match TerminalReason::try_from(reason).map_err(|_| WireError::UnknownEnum)? {
        TerminalReason::Unspecified => Err(WireError::UnknownEnum),
        TerminalReason::Deadline => Ok(WireTerminalReason::Deadline),
        TerminalReason::Cancelled => Ok(WireTerminalReason::Cancelled),
        TerminalReason::Disconnect => Ok(WireTerminalReason::Disconnect),
        TerminalReason::AdministrativeTermination => {
            Ok(WireTerminalReason::AdministrativeTermination)
        }
        TerminalReason::CommitCritical => Ok(WireTerminalReason::CommitCritical),
    }
}

/// Wildcard-free, so a new wire job state fails to compile here.
fn wire_job_state_to_proto(state: WireIndexJobState) -> IndexJobState {
    match state {
        WireIndexJobState::Building => IndexJobState::Building,
        WireIndexJobState::Online => IndexJobState::Online,
        WireIndexJobState::Failed => IndexJobState::Failed,
        WireIndexJobState::Cancelled => IndexJobState::Cancelled,
        WireIndexJobState::Dropping => IndexJobState::Dropping,
        WireIndexJobState::Removed => IndexJobState::Removed,
    }
}

/// Args, then children, then the profile: the JSON `decode_node` order.
fn plan_node_to_wire(node: &PlanNode, depth: usize) -> Result<WirePlanNode, WireError> {
    let args = node
        .args
        .iter()
        .map(|arg| WirePlanArg {
            name: arg.name.clone(),
            value: arg.value.clone(),
        })
        .collect();
    let children = node
        .children
        .iter()
        .map(|child| plan_node_to_wire(child, deeper(depth)?))
        .collect::<Result<_, _>>()?;
    let profile = match &node.profile {
        Some(profile) if !canonical_time_coarse(&profile.time_coarse) => {
            return Err(WireError::Codec(NON_CANONICAL_TIME_COARSE.to_owned()));
        }
        Some(profile) => Some(WirePlanProfile {
            rows: profile.rows,
            work: profile.work,
            time_coarse: profile.time_coarse.clone(),
        }),
        None => None,
    };
    Ok(WirePlanNode {
        id: node.id,
        name: node.name.clone(),
        args,
        children,
        profile,
    })
}

fn wire_plan_to_proto(plan: &WirePlanDocument) -> PlanDocument {
    PlanDocument {
        segments: plan.segments.iter().map(wire_plan_node_to_proto).collect(),
    }
}

fn wire_plan_node_to_proto(node: &WirePlanNode) -> PlanNode {
    PlanNode {
        id: node.id,
        name: node.name.clone(),
        args: node
            .args
            .iter()
            .map(|arg| PlanArg {
                name: arg.name.clone(),
                value: arg.value.clone(),
            })
            .collect(),
        children: node.children.iter().map(wire_plan_node_to_proto).collect(),
        profile: node.profile.as_ref().map(|profile| PlanProfile {
            rows: profile.rows,
            work: profile.work,
            time_coarse: profile.time_coarse.clone(),
        }),
    }
}

// ---------------------------------------------------------------------------------------------
// Checked and bounded helpers (response direction)
// ---------------------------------------------------------------------------------------------

/// The deepest cell `Value` that stock prost (recursion limit 100) decodes inside a `Rows` or
/// `WriteResult` batch: the carrier and `Row` spend two of the 100 nested entries above it.
const PROTOBUF_RESPONSE_VALUE_DEPTH: usize = 98;

/// The longest chain of nested messages starting at `value`, counting `value` itself.
fn value_message_depth(value: &Value) -> usize {
    let entries = match &value.kind {
        Some(value::Kind::ListValue(list)) => {
            return 2 + list
                .values
                .iter()
                .map(value_message_depth)
                .max()
                .unwrap_or(0);
        }
        Some(value::Kind::MapValue(MapValue { entries }))
        | Some(value::Kind::Node(Node {
            properties: entries,
            ..
        }))
        | Some(value::Kind::Edge(Edge {
            properties: entries,
            ..
        })) => entries,
        Some(value::Kind::NullValue(_) | value::Kind::Path(_)) => return 2,
        Some(
            value::Kind::BoolValue(_)
            | value::Kind::IntValue(_)
            | value::Kind::DoubleValue(_)
            | value::Kind::StringValue(_)
            | value::Kind::BytesValue(_),
        )
        | None => return 1,
    };
    2 + entries
        .iter()
        .map(|entry| 1 + entry.value.as_ref().map_or(0, value_message_depth))
        .max()
        .unwrap_or(0)
}

/// A response cell: `validate()` (depth 64, path arity; it also bounds the later recursion), then
/// the conversion, then the protobuf carrier depth (U-44: a cell within 64 that stock prost cannot
/// decode in a `Rows` or `WriteResult` batch is `NestingTooDeep`), then protobuf size over
/// `MAX_VALUE_BYTES` is `ResponseBufferOverflow` (spec :789). Raw bytes count unexpanded.
pub fn wire_cell_to_checked_value(cell: &WireCell) -> Result<Value, WireError> {
    cell.validate()?;
    let value = wire_cell_to_value(cell);
    if value_message_depth(&value) > PROTOBUF_RESPONSE_VALUE_DEPTH {
        return Err(WireError::NestingTooDeep);
    }
    if prost::Message::encoded_len(&value) > MAX_VALUE_BYTES {
        return Err(WireError::ResponseBufferOverflow);
    }
    Ok(value)
}

/// The encoded length of the commit-truthful fallback batch as sent: stamped, `Committed`, and
/// carrying the echoed query handle (every canonical handle is 22 characters), so a cap equal to
/// it still delivers the fallback (F4).
pub fn committed_row_batch_encoded_len() -> usize {
    row_batch_encoded_len(&RowBatch {
        format_version: WireVersion::CURRENT.0,
        handle: Some(wire_query_handle_to_proto(&WireQueryHandle::from_bytes(
            [0; 16],
        ))),
        body: Some(row_batch::Body::Committed(Committed {})),
    })
}

/// The exact encoded length of a `RowBatch`.
pub fn row_batch_encoded_len(batch: &RowBatch) -> usize {
    prost::Message::encoded_len(batch)
}

/// The exact encoded length of any protobuf message.
pub fn message_encoded_len<M: prost::Message>(message: &M) -> usize {
    message.encoded_len()
}

/// A plan for a response: `validate()` first, so an over-deep plan is `NestingTooDeep` and the
/// conversion's recursion is bounded.
pub fn wire_plan_document_to_proto_checked(
    plan: &WirePlanDocument,
) -> Result<PlanDocument, WireError> {
    plan.validate()?;
    Ok(wire_plan_to_proto(plan))
}

/// [`wire_body_to_terminal_row_batch`] with every cell checked by [`wire_cell_to_checked_value`]
/// and the plan by [`wire_plan_document_to_proto_checked`].
pub fn wire_body_to_terminal_row_batch_checked(
    body: &WireResponseBody,
) -> Result<RowBatch, WireError> {
    body_row_batch(
        body,
        wire_cell_to_checked_value,
        wire_plan_document_to_proto_checked,
    )
}

/// The `tonic::Status` details payload.
pub fn encode_error_detail(detail: &ErrorDetail) -> Vec<u8> {
    prost::Message::encode_to_vec(detail)
}
