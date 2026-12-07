//! Hand-authored prost mirror of `crates/grax-server/proto/grax.proto` (package `grax.v1`).
//!
//! `grax-server/build.rs` maps `.grax.v1` onto this module through `extern_path`, so the generated
//! tonic service uses these types directly. Names, tags and attributes follow what prost-build
//! would emit; `tests/proto_tags.rs` proves every tag against the `.proto`.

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

/// A path; `edges.len() + 1 == nodes.len()` is checked by the conversion (W4-4).
#[derive(Clone, PartialEq, prost::Message)]
pub struct Path {
    #[prost(bytes = "vec", tag = "1")]
    pub db: Vec<u8>,
    #[prost(uint64, repeated, tag = "2")]
    pub nodes: Vec<u64>,
    #[prost(uint64, repeated, tag = "3")]
    pub edges: Vec<u64>,
}
