//! The gRPC adapter + listener (Phase 5 Slices 19.1/19.2/19.3): the build-generated tonic service
//! module, the compiled `FileDescriptorSet`, the independent exhaustive `ErrorCode` → `tonic::Code`
//! mapping, the sanitized `tonic::Status` constructor (decisions D4/D8), the [`GrpcAdapter`] that
//! implements the generated `Grax` trait end-to-end (`Run` streaming + `Schema`/`Health`/`Cancel` unary,
//! decisions D6/D7/D9/D13), and — as of 19.3 — the outer correlation + request-size preflight Tower
//! wrapper ([`GrpcService`], decisions D9/D12), the shared-`Arc` [`GrpcAdapter::execution_service`]
//! identity accessor (D10), and the loopback-default listener ([`serve_grpc`]/[`bind_grpc_listener`]/
//! [`GrpcListenerError`], D11) that mirrors the HTTP `listener.rs`.
//!
//! **The listener never starts a service** (D10): both [`GrpcAdapter::new`] and [`serve_grpc`] take an
//! ALREADY-started `Arc<ExecutionService>`; neither calls [`ExecutionService::start`] (a source-scan
//! gate enforces this). The server runs on the CALLER's runtime — `serve_with_incoming_shutdown` drives
//! the single generated Tower service and spawns per-connection protocol tasks with `tokio::spawn`,
//! which a current-thread runtime supports; NO runtime or thread pool is ever constructed here
//! (CLAUDE.md D1).
//!
//! `grax-server` owns no second logical value model: every protobuf message/enum type and every
//! logical conversion lives in `grax_wire::proto`, which `build.rs` `extern_path`-maps onto the
//! `.grax.v1` package. The `Status` details payload is prost-encoded by `grax_wire::proto`, and every
//! variable-size response is measured through `grax_wire::proto` helpers. Fixed-shape
//! `CancelResponse` is structurally below the enforced response floor. This module therefore needs no
//! direct prost dependency — the runtime-free codec stays in the wire leaf (decision D2).
//!
//! **Graceful signal/join split (Phase 5 Slice 20.2-S3k).** [`serve_grpc`] and the crate-private
//! [`spawn_grpc_listener`] mirror the HTTP `listener.rs` S3j pattern: both EAGERLY subscribe to the
//! service-owned [`crate::listener_control::StopListeners`] stop control BEFORE
//! `GrpcAdapter::new(..).into_service()` consumes the `Arc<ExecutionService>`, then drive one shared
//! graceful `tonic::transport::Server::serve_with_incoming_shutdown` composition
//! ([`build_grpc_graceful`]): closing new gRPC network acceptance and draining already-accepted
//! connection/stream work is tonic's own graceful shutdown, never a hand-rolled accept loop or socket
//! close. [`GrpcListenerJoin`] owns only the spawned task's own terminal result — it is never awaited
//! by `signal_stop()`, a shutdown action, or the coordinator, and this module contains no lifecycle
//! state of its own: it observes only [`crate::listener_control::ListenerStopReceiver::wait_for_stop`],
//! never `Lifecycle`/`LifecycleState`/`ServiceState`, and never calls `ExecutionService::state()` from
//! the listener path.
//!
//! **Eager subscribe, ordered before spawn (locked ordering: bind → subscribe → adapter → produce
//! future → spawn).** [`build_grpc_graceful`] is deliberately a PLAIN (non-`async`) function that
//! RETURNS the already-composed graceful future rather than `.await`ing it internally — calling it
//! (not polling its returned future) is what runs the subscribe, so [`spawn_grpc_listener`] subscribes
//! synchronously before `tokio::spawn`, guaranteeing the receiver is registered before the function
//! returns (never deferred until the spawned task is first polled, which on a current-thread runtime
//! may be arbitrarily later than the caller's next `signal_stop()`).

use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body::Frame;
use tokio::net::TcpListener;
use tokio_stream::Stream;
use tonic::codegen::{http, BoxFuture, Service as TowerService};
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::{Code, Request, Response, Status};

use grax_core::{CancellationToken, Deadline, ErrorCode, Reservation};
use grax_wire::proto::{self, ProtoRequest};
use grax_wire::{
    convert_outcome, convert_value, EntityNameResolver, WireCancelResponse, WireEffectiveDeadline,
    WireError, WireErrorCode, WireExecutionMode, WireHealthResponse, WirePlanDocument,
    WireQueryHandle, WireResponseBody, WireSchemaResponse, WireTerminalEnvelope, WIRE_VERSION,
};

use crate::capabilities::MAX_HEALTH_RESPONSE_ENCODED_BYTES;
use crate::config::{canonical_timeout_millis, NormalizedQueryDeadline};
use crate::grpc_body::{self, Refused, Room, GRPC_HEADER_LEN};
use crate::http::{PARTIAL_PLAN_HEADER, PARTIAL_PLAN_OMITTED};
use crate::http_server;
use crate::lifecycle::ShutdownResult;
use crate::query_registry::{QueryHandle, QueryRegistration, QueryTerminalOutcome};
use crate::read_executor::ServerReadBatch;
use crate::request_body::TimedBody;
use crate::resolver::ResolvedStatementOutcome;
use crate::service::{ExecutionControl, ResolvedQueryOutcome};
use crate::stall_guard::{Abandoned, Ending, Guarded, Paced, Progress, StreamedRead};
use crate::write_limit::{Call, ConnectionHandle, WriteLimitedListener};
use crate::writer::Parameters;
use crate::{ExecutionService, QueryMode, ServerQueryError, ServerReadHandle};

/// The metadata key carrying the server-owned correlation id on every adapter-built [`Status`] and
/// in the response head. It is never read from a request: the [`GrpcService`] wrapper hands the id to
/// the handler in a private request extension.
pub const REQUEST_ID_METADATA_KEY: &str = "x-request-id";

/// The `x-request-id` header used by the [`GrpcService`] correlation wrapper (D12), the const-form of
/// [`REQUEST_ID_METADATA_KEY`].
const REQUEST_ID_HEADER: http::HeaderName = http::HeaderName::from_static(REQUEST_ID_METADATA_KEY);

/// The most calls one connection may have open: further ones wait in the client. What a released
/// response leaves behind is bounded by it, and it is what the HTTP listener's server allows too.
const MAX_CONCURRENT_STREAMS: u32 = 200;

/// The compiled `.grax.v1` `FileDescriptorSet` (decision D4), emitted by `build.rs` under `OUT_DIR`.
///
/// Exposed for the exact-surface descriptor proof (`grpc_surface_is_run_schema_health_only`); there
/// is deliberately no reflection RPC.
pub const FILE_DESCRIPTOR_SET: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/grax_descriptor.bin"));

/// The build-generated tonic server module for the `Grax` service.
///
/// Server generation only (no client, no transport-convenience helper). All `.grax.v1` message/enum
/// types are the hand-authored `grax_wire::proto` types via `extern_path`. The generated `Grax`
/// trait + `GraxServer<T>` compile without an implementation; 19.2 implements the trait.
pub mod pb {
    // Generated code: relax the crate's strict lints for this included module only. It contains no
    // `unsafe` (the crate-level `#![forbid(unsafe_code)]` still applies and holds).
    #![allow(
        clippy::all,
        clippy::pedantic,
        clippy::nursery,
        missing_docs,
        unreachable_pub,
        rustdoc::broken_intra_doc_links,
        rustdoc::invalid_html_tags
    )]

    include!(concat!(env!("OUT_DIR"), "/grax.v1.rs"));
}

pub use pb::grax_server::{Grax, GraxServer};

/// The independent, exhaustive `grax_core::ErrorCode` → [`tonic::Code`] mapping (decision D8).
///
/// Authored DIRECTLY from gRPC status-code semantics — NOT derived from `http_status_for` — and
/// wildcard-free, so a future `ErrorCode` variant must be classified here to compile. Semantically
/// distinct codes are kept on distinct gRPC codes so a parity test can never collapse two different
/// meanings: `Busy` → `ResourceExhausted` vs `DatabaseBusy` → `Unavailable`; `Cancelled` →
/// `Cancelled` vs `DeadlineExceeded` → `DeadlineExceeded`; corruption/codec → `DataLoss` vs transient
/// I/O → `Unavailable`; arithmetic overflow → `OutOfRange` (not generic `Internal`).
pub fn grpc_code_for(code: ErrorCode) -> Code {
    match code {
        // Invalid client input / bad request semantics.
        ErrorCode::SyntaxError => Code::InvalidArgument,
        ErrorCode::UndefinedVariable => Code::InvalidArgument,
        ErrorCode::InvalidQuery => Code::InvalidArgument,
        ErrorCode::UnknownParameter => Code::InvalidArgument,
        ErrorCode::InvalidArgument => Code::InvalidArgument,
        ErrorCode::TypeError => Code::InvalidArgument,
        ErrorCode::IndexEncodingError => Code::InvalidArgument,
        // Unimplemented / unsupported features.
        ErrorCode::UnsupportedStatement => Code::Unimplemented,
        ErrorCode::UnknownFunction => Code::Unimplemented,
        // Failed precondition — the request is well-formed but the server state forbids it.
        ErrorCode::UnsupportedVersion => Code::FailedPrecondition,
        ErrorCode::DdlRequiresAutoCommit => Code::FailedPrecondition,
        ErrorCode::SchedulerAlreadyRunning => Code::FailedPrecondition,
        ErrorCode::SchedulerStopped => Code::FailedPrecondition,
        ErrorCode::AlreadyServing => Code::FailedPrecondition,
        ErrorCode::InvalidConfiguration => Code::FailedPrecondition,
        ErrorCode::UnsupportedFile => Code::FailedPrecondition,
        ErrorCode::MigrationRequired => Code::FailedPrecondition,
        ErrorCode::NodeHasEdges => Code::FailedPrecondition,
        // Resource exhaustion (client-retryable contention + size/capacity limits).
        ErrorCode::ResourceLimit => Code::ResourceExhausted,
        ErrorCode::RequestTooLarge => Code::ResourceExhausted,
        ErrorCode::WriteTooLarge => Code::ResourceExhausted,
        ErrorCode::CapacityError => Code::ResourceExhausted,
        ErrorCode::Busy => Code::ResourceExhausted,
        ErrorCode::ResponseBufferOverflow => Code::ResourceExhausted,
        // Range.
        ErrorCode::ArithmeticOverflow => Code::OutOfRange,
        // Cancellation vs deadline stay distinct.
        ErrorCode::Cancelled => Code::Cancelled,
        ErrorCode::DeadlineExceeded => Code::DeadlineExceeded,
        // Transient unavailability (distinct from client-retryable `Busy`).
        ErrorCode::DatabaseBusy => Code::Unavailable,
        ErrorCode::IoError => Code::Unavailable,
        ErrorCode::StorageUnavailable => Code::Unavailable,
        // Refused for who asked or how the request was addressed.
        ErrorCode::NotPermitted => Code::PermissionDenied,
        // Not found.
        ErrorCode::NodeNotFound => Code::NotFound,
        ErrorCode::EdgeNotFound => Code::NotFound,
        ErrorCode::MissingEndpoint => Code::NotFound,
        ErrorCode::IndexNotFound => Code::NotFound,
        ErrorCode::IndexJobNotFound => Code::NotFound,
        // Already exists.
        ErrorCode::IndexAlreadyExists => Code::AlreadyExists,
        // Unrecoverable data loss / corruption.
        ErrorCode::CodecError => Code::DataLoss,
        ErrorCode::Corruption => Code::DataLoss,
        // Internal / systemic.
        ErrorCode::SchedulerPanicked => Code::Internal,
        ErrorCode::InternalError => Code::Internal,
        ErrorCode::OutcomeUnknown => Code::Unknown,
    }
}

/// The largest encoded `ErrorDetail`. It travels base64-encoded, a third larger, in the trailers,
/// and gRPC core and grpc-java take 8 KiB of metadata on default settings, counting 32 bytes for
/// each field.
const MAX_ERROR_DETAIL_BYTES: usize = 4 * 1024;

/// Build a sanitized [`Status`] for a typed Grax failure (decision D8).
///
/// - `code` comes only from [`grpc_code_for`];
/// - the message is exactly [`ErrorCode::public_message`] — no raw `Display`/`Debug`, statement,
///   parameter, path, storage message, or panic payload;
/// - the details carry a prost-encoded [`proto::ErrorDetail`] with the lossless [`WireErrorCode`],
///   the wire format version, the same sanitized message, and the partial PROFILE plan **when it is
///   representable and fits** — an over-deep document, or one that would take the detail past
///   [`MAX_ERROR_DETAIL_BYTES`], is omitted and [`PARTIAL_PLAN_HEADER`] says so, so the failure's
///   code and message still reach the client (ADR-064: the partial plan is optional detail, never a
///   result by itself);
/// - the metadata carries the server-owned `x-request-id`.
pub fn status_for(
    code: ErrorCode,
    request_id: &str,
    partial_plan: Option<&WirePlanDocument>,
) -> Status {
    let message = code.public_message().to_owned();
    let mut detail = proto::ErrorDetail {
        format_version: WIRE_VERSION.0,
        code: i32::from(proto::wire_error_code_to_proto(WireErrorCode::from(code))),
        message: message.clone(),
        partial_plan: None,
    };
    let mut details = proto::encode_error_detail(&detail);
    let mut metadata = MetadataMap::new();
    if let Some(plan) = partial_plan {
        let with_plan = proto::wire_plan_document_to_proto_checked(plan)
            .ok()
            .map(|plan| {
                detail.partial_plan = Some(plan);
                proto::encode_error_detail(&detail)
            })
            .filter(|encoded| encoded.len() <= MAX_ERROR_DETAIL_BYTES);
        match with_plan {
            Some(encoded) => details = encoded,
            None => {
                metadata.insert(
                    PARTIAL_PLAN_HEADER,
                    MetadataValue::from_static(PARTIAL_PLAN_OMITTED),
                );
            }
        }
    }
    let details = Bytes::from(details);

    match MetadataValue::try_from(request_id) {
        Ok(value) => {
            metadata.insert(REQUEST_ID_METADATA_KEY, value);
        }
        // The request id is a server-generated hex string (`ExecutionService::next_request_id`), which
        // is always valid ASCII metadata, so this arm is unreachable in practice. The `debug_assert!`
        // makes the "every adapter Status is correlated" contract structural rather than incidental;
        // production still degrades safely (a Status without the header) rather than panicking.
        Err(_) => debug_assert!(
            false,
            "server-generated request id must be valid ASCII metadata: {request_id:?}"
        ),
    }

    Status::with_details_and_metadata(grpc_code_for(code), message, details, metadata)
}

/// Build a sanitized [`Status`] from a [`ServerQueryError`] (Phase 5 Slice 19.2). The error is lowered
/// through [`ServerQueryError::into_statement_failure`], so a dispatch/statement failure's ADR-064
/// partial PROFILE plan (if any) reaches the client via the `ErrorDetail` details payload; every other
/// cause is a code-only [`Status`].
///
/// `code` is the failure's answer, which for an admitted statement is the recorded terminal's and
/// not always the error's own.
fn status_for_query_error(error: ServerQueryError, code: ErrorCode, request_id: &str) -> Status {
    let plan = error
        .into_statement_failure()
        .partial_plan
        .map(WirePlanDocument::from);
    status_for(code, request_id, plan.as_ref())
}

/// The code of a failed dispatch. An admitted statement is answered from its recorded terminal, as
/// over HTTP: a deadline that passed in the writer's queue refuses the commit as `Cancelled`.
fn dispatch_error_code(registration: &QueryRegistration, error: &ServerQueryError) -> ErrorCode {
    match registration.terminal_outcome() {
        Some(winner) if registration.was_admitted() => {
            crate::http::admitted_error_code(crate::http::failed_winner(winner, error.code()))
        }
        _ => error.code(),
    }
}

/// The tunable byte limits + listener policy of the [`GrpcAdapter`]/[`serve_grpc`] (Phase 5 Slices
/// 19.2/19.3, decisions D9/D11). Mirrors the HTTP adapter's dedicated caps and the HTTP `HttpConfig`
/// listener knobs: `max_request_bytes` matches the HTTP default and `max_response_message_bytes` bounds
/// every emitted protobuf message (a Run stream record or a unary response), while `bind_addr` +
/// `allow_insecure_remote` mirror the loopback-default, explicit-to-loosen HTTP listener (D11). Stays
/// `Copy` (a `SocketAddr` + a `bool` + two `usize`s), so `..GrpcConfig::default()` update syntax and the
/// existing 19.2 tests that only set `max_response_message_bytes` are unchanged.
#[derive(Clone, Copy, Debug)]
pub struct GrpcConfig {
    /// The address [`serve_grpc`] binds. The shipped default is `127.0.0.1:0` (loopback, OS-assigned
    /// port). A non-loopback address (including the `0.0.0.0`/`::` unspecified wildcards, which are
    /// deliberately NOT loopback) is bound only when [`Self::allow_insecure_remote`] is `true`.
    pub bind_addr: SocketAddr,
    /// Explicit operator acknowledgement that a non-loopback bind is intended — required because there
    /// is no authentication/TLS yet, so a non-loopback listener is unauthenticated (D11, mirrors
    /// `HttpConfig::allow_insecure_remote`).
    pub allow_insecure_remote: bool,
    /// The whole-request byte cap (default 4 MiB, matching HTTP). Enforced by the [`GrpcService`]
    /// preflight; the generated server's own max-decoding-message-size is defense in depth.
    pub max_request_bytes: usize,
    /// The per-response-message byte cap (default 10 MiB). The effective Run-stream cap is the smaller
    /// of this and `ExecutionService::max_batch_bytes()`.
    pub max_response_message_bytes: usize,
}

impl GrpcConfig {
    /// The shipped whole-request body cap (4 MiB), matching the HTTP adapter's default.
    pub const DEFAULT_MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;
    /// The shipped per-response-message cap (10 MiB).
    pub const DEFAULT_MAX_RESPONSE_MESSAGE_BYTES: usize = 10 * 1024 * 1024;
}

impl Default for GrpcConfig {
    fn default() -> Self {
        GrpcConfig {
            bind_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            allow_insecure_remote: false,
            max_request_bytes: Self::DEFAULT_MAX_REQUEST_BYTES,
            max_response_message_bytes: Self::DEFAULT_MAX_RESPONSE_MESSAGE_BYTES,
        }
    }
}

/// The thin gRPC adapter over the shared, wire-agnostic [`ExecutionService`] (Phase 5 Slice 19.2). It
/// owns ONLY protocol conversion + bounded response state + its byte caps (decision D13): no executor,
/// read/writer lane, scheduler, memory governor, snapshot, transaction, or tokio runtime. It holds a
/// cheap `Arc` clone of the ONE started service (the pointer-identical shared-identity gate is 19.3,
/// [`GrpcAdapter::execution_service`]) and implements the generated `Grax` trait's four methods
/// end-to-end. `Clone` because `serve_with_incoming` clones the generated `GraxServer` per connection.
#[derive(Clone)]
pub struct GrpcAdapter {
    service: Arc<ExecutionService>,
    config: GrpcConfig,
}

impl GrpcAdapter {
    /// Wrap an already-started [`ExecutionService`] `Arc` (this adapter never calls
    /// `ExecutionService::start`) with the given caps.
    ///
    /// # Panics
    /// If `config.max_response_message_bytes` is below the minimal versioned `Committed` `RowBatch`
    /// floor — the ADR-037 commit-truthful fallback (`build_terminal`) relies on that batch always
    /// encoding, so a sub-floor cap is a construction-time programming error (mirrors the HTTP
    /// `router()` `MIN_RESPONSE_BYTES` precondition). The 19.3 listener additionally rejects an
    /// undersized operator cap gracefully ahead of this backstop.
    pub fn new(service: Arc<ExecutionService>, config: GrpcConfig) -> Self {
        let floor = proto::committed_row_batch_encoded_len();
        assert!(
            config.max_response_message_bytes >= floor,
            "max_response_message_bytes ({}) must be >= the minimal Committed RowBatch floor ({floor}) \
             so the commit-truthful fallback can always encode",
            config.max_response_message_bytes,
        );
        GrpcAdapter { service, config }
    }

    /// The shared, already-started [`ExecutionService`] this adapter wraps (Phase 5 Slice 19.3, decision
    /// D10). Read-only, so the shared-identity gate can prove `Arc::ptr_eq` between this Arc, the HTTP
    /// adapter's Arc, and the one `ExecutionService::start` returned — and that all three observe the one
    /// `MemoryGovernor` via `MemoryGovernor::is_same`.
    pub fn execution_service(&self) -> &Arc<ExecutionService> {
        &self.service
    }

    /// Run or join shutdown for the shared execution service wrapped by this adapter.
    // Staged in-process entry; S3t supplies the live host/runtime bridge.
    #[allow(dead_code)]
    pub(crate) fn shutdown(&self) -> ShutdownResult {
        self.execution_service().shutdown()
    }

    /// Consume this adapter into its final Tower service (Phase 5 Slice 19.3): the generated
    /// `GraxServer<GrpcAdapter>` (with tonic's own max-decoding/encoding-message-size set as
    /// defense-in-depth backstops around the [`GrpcConfig`] caps) wrapped by the [`GrpcService`]
    /// correlation + request-size-preflight layer (D9/D12). This is the exact service both the in-process
    /// harness and [`serve_grpc`] drive; the stored service `Arc` is never replaced (D10).
    pub fn into_service(self) -> GrpcService {
        let service = Arc::clone(&self.service);
        let max_request_bytes = self.config.max_request_bytes;
        let max_response_message_bytes = self.config.max_response_message_bytes;
        // tonic's own max-decoding-message-size is defense in depth beneath the `GrpcService` preflight;
        // its max-encoding-message-size backstops the adapter's own per-message `encoded_len` checks.
        let inner = GraxServer::new(self)
            .max_decoding_message_size(max_request_bytes)
            .max_encoding_message_size(max_response_message_bytes);
        GrpcService {
            inner,
            service,
            max_request_bytes,
        }
    }

    /// The id [`GrpcService`] made for this call. It is never read from the metadata: tonic merges a
    /// client's trailing metadata into it. An adapter driven without that wrapper makes its own.
    fn resolve_request_id<T>(&self, request: &Request<T>) -> String {
        request
            .extensions()
            .get::<ServerRequestId>()
            .map_or_else(|| self.service.next_request_id(), |id| id.0.clone())
    }
}

/// The request id of a call, as [`GrpcService`] hands it to the handlers.
#[derive(Clone)]
struct ServerRequestId(String);

/// Map a protobuf `RunRequest.mode` raw `i32` onto the grax-server-native [`QueryMode`] (Phase 5 Slice
/// 19.2). Reuses the strict [`proto::proto_execution_mode`] (the `Unspecified`/unknown discriminant is
/// a typed [`WireError::UnknownEnum`]), then applies the same 3-arm map the HTTP adapter uses — so a
/// mode is never silently defaulted.
fn query_mode_for(mode: i32) -> Result<QueryMode, WireError> {
    Ok(match proto::proto_execution_mode(mode)? {
        WireExecutionMode::Auto => QueryMode::Auto,
        WireExecutionMode::Read => QueryMode::Read,
        WireExecutionMode::Write => QueryMode::Write,
    })
}

/// The first Run record: the ordered column names.
fn header_row_batch(columns: &[String]) -> proto::RowBatch {
    proto::RowBatch {
        format_version: WIRE_VERSION.0,
        handle: None,
        body: Some(proto::row_batch::Body::Header(proto::RunHeader {
            columns: columns.to_vec(),
        })),
    }
}

/// The final Run record on clean completion (Stage S3a, sub-slice S3a-a, Story 6b: the live V2
/// terminal envelope — always `Clean`; live mid-stream error/reason arbitration is S3a-c's).
fn complete_row_batch(
    rows_returned: u64,
    query_handle: &WireQueryHandle,
    effective_deadline: Option<WireEffectiveDeadline>,
) -> proto::RowBatch {
    proto::RowBatch {
        format_version: WIRE_VERSION.0,
        handle: None,
        body: Some(proto::row_batch::Body::Terminal(proto::TerminalEnvelope {
            format_version: WIRE_VERSION.0,
            handle: Some(proto::wire_query_handle_to_proto(query_handle)),
            effective_deadline: effective_deadline
                .as_ref()
                .map(proto::wire_effective_deadline_to_proto),
            body: Some(proto::terminal_envelope::Body::Clean(
                proto::TerminalStats { rows_returned },
            )),
        })),
    }
}

/// Embed the existing logical terminal envelope in gRPC's already-declared `RowBatch::Terminal`
/// carrier. Read terminals carry their own handle, so the outer `RowBatch.handle` stays empty.
fn terminal_row_batch(envelope: &WireTerminalEnvelope) -> proto::RowBatch {
    proto::RowBatch {
        format_version: WIRE_VERSION.0,
        handle: None,
        body: Some(proto::row_batch::Body::Terminal(
            proto::wire_terminal_envelope_to_proto(envelope),
        )),
    }
}

/// The payload-free ADR-037 commit-truthfulness acknowledgement batch.
fn committed_row_batch() -> proto::RowBatch {
    proto::wire_body_to_terminal_row_batch(&WireResponseBody::Committed)
}

/// Enforce the per-message byte cap on a fully-built `RowBatch` before it is yielded.
/// EVERY emitted message — the read `Header` and `Terminal` included, not
/// just `Rows`/terminal — is measured; an over-cap message is a correlated `ResponseBufferOverflow`
/// Status instead of an oversized frame on the wire.
fn cap_or_overflow(
    batch: proto::RowBatch,
    max_message_bytes: usize,
    request_id: &str,
) -> Result<proto::RowBatch, Status> {
    if proto::row_batch_encoded_len(&batch) <= max_message_bytes {
        Ok(batch)
    } else {
        Err(status_for(
            ErrorCode::ResponseBufferOverflow,
            request_id,
            None,
        ))
    }
}

/// Convert one engine result row into a protobuf `Row` — each cell resolved through the batch's
/// snapshot-faithful entity-name resolver into a canonical [`grax_wire::WireCell`] and then, via the
/// RESPONSE-side per-cell-validated [`proto::wire_cell_to_checked_value`], the native `proto::Value`
/// (ADR-047/039, A13/D9). Every emitted cell is validated like the HTTP path — nesting/path/structure
/// plus the protobuf `MAX_VALUE_BYTES` ceiling — and also against the protobuf carrier depth budget
/// (H1), so a single over-limit read cell is a typed [`WireError`] (mapped to a
/// `ResponseBufferOverflow`/`InvalidArgument` Status by the caller), never a
/// clean/partial stream, EVEN when the whole-message cap is larger than `MAX_VALUE_BYTES`. A missing
/// entity name is likewise a typed [`WireError`].
fn convert_row(
    cells: &[grax_core::ResultCell],
    resolver: &dyn EntityNameResolver,
    column_capacity: usize,
) -> Result<proto::Row, WireError> {
    let mut values = Vec::with_capacity(column_capacity);
    for cell in cells {
        let wire = convert_value(cell, resolver)?;
        values.push(proto::wire_cell_to_checked_value(&wire)?);
    }
    Ok(proto::Row { values })
}

/// The bytes a length-delimited field with a one-byte key and `len` bytes of content adds to its
/// message. Counting a `Rows` message this way, one row at a time, reads each value once.
fn field_len(len: usize) -> usize {
    let prefix_bits = usize::BITS - (len | 1).leading_zeros();
    1 + prefix_bits.div_ceil(7) as usize + len
}

/// The encoded length of a handle-less `RowBatch` of rows whose fields add up to `entries`:
/// `format_version` (two bytes while it is below 128) and the list.
fn rows_batch_len(entries: usize) -> usize {
    2 + field_len(entries)
}

/// Build ONE bounded `Rows` message from `batch.rows()[*cursor..]` (Phase 5 Slice 19.2, decision D6):
/// accumulate converted rows until the encoded `RowBatch` would exceed `max_message_bytes`, advancing
/// `*cursor` past the rows taken. Returns the message + its row count. A single row that cannot fit its
/// own message is a typed [`WireError::ResponseBufferOverflow`]; a conversion failure surfaces its own
/// [`WireError`]. Never emits an over-cap message, and always makes progress (at least one row unless a
/// single row overflows).
fn build_bounded_rows(
    batch: &ServerReadBatch,
    cursor: &mut usize,
    column_capacity: usize,
    max_message_bytes: usize,
) -> Result<(proto::RowBatch, u64), WireError> {
    let rows = batch.rows();
    let resolver: &dyn EntityNameResolver = batch.names();
    let mut message = proto::Rows { rows: Vec::new() };
    let mut count = 0u64;
    // What the rows taken so far add to the message, each measured once.
    let mut entries = 0;
    while *cursor < rows.len() {
        let row = convert_row(&rows[*cursor], resolver, column_capacity)?;
        let with_row = entries + field_len(proto::message_encoded_len(&row));
        if rows_batch_len(with_row) <= max_message_bytes {
            entries = with_row;
            message.rows.push(row);
            *cursor += 1;
            count += 1;
        } else if message.rows.is_empty() {
            // A single row cannot fit its own bounded message (ADR-039/D6): a hard overflow.
            return Err(WireError::ResponseBufferOverflow);
        } else {
            // This row starts the NEXT message. `*cursor` still points at it.
            break;
        }
    }
    let batch = proto::RowBatch {
        format_version: WIRE_VERSION.0,
        handle: None,
        body: Some(proto::row_batch::Body::Rows(message)),
    };
    debug_assert_eq!(
        proto::row_batch_encoded_len(&batch),
        rows_batch_len(entries)
    );
    Ok((batch, count))
}

/// Parse the optional `grpc-timeout` metadata into a monotonic [`Deadline`] (Phase 5 Slice 19.2,
/// decision D7). Absent → `Ok(None)`. Malformed (bad grammar, non-ASCII, overflow) →
/// `Err(ErrorCode::InvalidArgument)`, mapped by the caller to a Status BEFORE execution.
fn parse_deadline(metadata: &MetadataMap) -> Result<Option<Deadline>, ErrorCode> {
    parse_timeout_duration(metadata).map(|duration| duration.map(Deadline::after))
}

fn parse_timeout_duration(metadata: &MetadataMap) -> Result<Option<Duration>, ErrorCode> {
    let Some(value) = metadata.get("grpc-timeout") else {
        return Ok(None);
    };
    let text = value.to_str().map_err(|_| ErrorCode::InvalidArgument)?;
    grpc_timeout_duration(text)
        .map(Some)
        .map_err(|()| ErrorCode::InvalidArgument)
}

fn normalize_run_deadline(
    service: &ExecutionService,
    metadata_timeout: Option<Duration>,
    requested_deadline: Option<&proto::RequestedDeadline>,
) -> Result<NormalizedQueryDeadline, ErrorCode> {
    let metadata_ms = metadata_timeout.map(canonical_timeout_millis).transpose()?;
    let request_ms = requested_deadline.map(|deadline| deadline.timeout_ms);
    let requested_ms = match (metadata_ms, request_ms) {
        (Some(metadata), Some(request)) => Some(metadata.min(request)),
        (Some(metadata), None) => Some(metadata),
        (None, request) => request,
    };
    service.normalize_query_deadline(requested_ms)
}

/// Parse the standard gRPC `grpc-timeout` grammar into a monotonic [`Deadline`]. A thin wrapper over the
/// pure [`grpc_timeout_duration`] (`Deadline::after` itself saturates a too-large duration to "never
/// expires").
#[cfg(test)]
fn parse_grpc_timeout(text: &str) -> Result<Deadline, ()> {
    Ok(Deadline::after(grpc_timeout_duration(text)?))
}

/// The standard gRPC HTTP/2 timeout grammar → a [`Duration`], as a PURE (wall-clock-free) function so it
/// is exactly testable: a POSITIVE integer of 1..=8 ASCII digits followed by one unit in `{H,M,S,m,u,n}`.
/// A magnitude of `0` is rejected (the spec requires a positive value), and >8 digits is rejected. The
/// `Duration` is built PER UNIT — `from_secs`/`from_millis`/`from_micros`/`from_nanos` — with CHECKED
/// seconds multiplication for `H` (*3600) and `M` (*60), so a value whose NANOSECONDS would overflow
/// `u64` but whose SECONDS fit `Duration` (e.g. `99999999H`) is accepted, not wrongly rejected.
fn grpc_timeout_duration(text: &str) -> Result<Duration, ()> {
    if text.len() < 2 {
        return Err(());
    }
    let (digits, unit) = text.split_at(text.len() - 1);
    if digits.is_empty() || digits.len() > 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(());
    }
    let magnitude: u64 = digits.parse().map_err(|_| ())?;
    if magnitude == 0 {
        // The gRPC grammar requires a POSITIVE timeout value.
        return Err(());
    }
    Ok(match unit {
        "H" => Duration::from_secs(magnitude.checked_mul(60 * 60).ok_or(())?),
        "M" => Duration::from_secs(magnitude.checked_mul(60).ok_or(())?),
        "S" => Duration::from_secs(magnitude),
        "m" => Duration::from_millis(magnitude),
        "u" => Duration::from_micros(magnitude),
        "n" => Duration::from_nanos(magnitude),
        _ => return Err(()),
    })
}

/// Attach the server-owned correlation id to a response's initial metadata (Phase 5 Slice 19.2,
/// decision D12). The id is fixed-width hex, always valid ASCII metadata; a defensive failure omits the
/// header rather than panicking.
fn attach_request_id(metadata: &mut MetadataMap, request_id: &str) {
    if let Ok(value) = MetadataValue::try_from(request_id) {
        metadata.insert(REQUEST_ID_METADATA_KEY, value);
    }
}

/// Emit EXACTLY ONE sanitized `grax_server::access` event (Phase 5 Slice 19.2, decision D12): the RPC
/// name, the gRPC status, the STABLE Grax `code` when present (`grax_code`, absent → `None`), the
/// execution lane, the latency, and the correlation id — and NO statement or parameter values
/// (ADR-038). The query/writer-outcome logs join by the same `request_id`.
fn emit_access_event(
    request_id: &str,
    rpc: &str,
    lane: &str,
    code: Code,
    grax_code: Option<ErrorCode>,
    start: Instant,
) {
    let latency_us = start.elapsed().as_micros() as u64;
    tracing::info!(
        target: "grax_server::access",
        request_id = request_id,
        transport = "grpc",
        rpc,
        status = code as i32,
        // The stable Grax ErrorCode, present on error and `None` on success (mirrors the HTTP access
        // line's `code = ?code`). No statement/params ever appear here (ADR-038).
        code = ?grax_code,
        lane,
        latency_us,
    );
}

/// The status of a call given up without one: `Unknown` where the server unwinds, and otherwise
/// `Cancelled`, the client having abandoned it.
fn unfinished_code() -> Code {
    if std::thread::panicking() {
        Code::Unknown
    } else {
        Code::Cancelled
    }
}

/// An RAII access-log guard for a streaming `Run` (Phase 5 Slice 19.2, decision D12). It defers the one
/// `grax_server::access` event to STREAM DROP, so returning the initial `Response` never prematurely
/// logs success: a clean completion logs `Ok`/no code, a mid-stream error logs that gRPC code AND the
/// stable Grax `code`, and a client that abandons the stream before a terminal logs `Cancelled`.
struct AccessLog {
    request_id: String,
    rpc: &'static str,
    lane: &'static str,
    start: Instant,
    status: Code,
    /// The stable Grax `ErrorCode` recorded when a mid-stream error terminated the stream (`None` on
    /// clean completion or a client-abandon, which carry no Grax error).
    grax_code: Option<ErrorCode>,
    reached_terminal: bool,
    /// Holds the line back until the response has been sent or given up.
    progress: Arc<Progress>,
}

impl Drop for AccessLog {
    fn drop(&mut self) {
        let code = if self.reached_terminal || self.status != Code::Ok {
            self.status
        } else {
            // The fallback for a stream with no terminal and no error recorded. A replacement
            // status, taken below, still goes first.
            unfinished_code()
        };
        let request_id = std::mem::take(&mut self.request_id);
        let (rpc, lane, grax_code, start) = (self.rpc, self.lane, self.grax_code, self.start);
        self.progress.log(Box::new(move |sent| {
            let (code, grax_code) = sent.unwrap_or((code, grax_code));
            emit_access_event(&request_id, rpc, lane, code, grax_code, start);
        }));
    }
}

/// The server-streaming `Run` response body (Phase 5 Slice 19.2) — the `Grax::RunStream` associated
/// type. A live read streams `Header` → bounded `Rows`* → `Terminal`; a completed non-read outcome is
/// one pre-built terminal batch. It holds at most one engine batch plus one bounded protobuf message
/// and introduces NO extra channel: it rides HTTP/2 flow control + the existing bounded engine channel
/// (decision D6/D13). Dropping this (client disconnect / cancelled stream) drops the retained
/// [`ServerReadHandle`], whose own `Drop` claims Disconnect before cancelling the producer and
/// releasing its snapshot/permit/reservations, and fires the deferred access event (decision D12).
pub struct RunStream {
    state: RunState,
    access: AccessLog,
}

/// The output of the deferred dispatch future: the resolved outcome (or a dispatch error) plus the
/// actual execution lane (read/write) for the access log.
type DispatchOutput = (Result<ResolvedQueryOutcome, ServerQueryError>, &'static str);

/// The owned, `Send + 'static` dispatch future driven ON THE FIRST POLL of a [`RunStream`] (Phase 5
/// Slice 19.3, finding-1 fix). It owns an `Arc<ExecutionService>` clone (never a borrow of the adapter),
/// so ALL execution — including a write's uninterruptible commit/fsync — runs during BODY streaming,
/// OUTSIDE tonic's transport `GrpcTimeout` race on the response future. This honors D7: no adapter or
/// transport timer wraps the write terminal; the writer lane is the sole pre-commit deadline enforcer,
/// so a committed write is never falsely reported as `DeadlineExceeded`.
type DispatchFuture = Pin<Box<dyn Future<Output = DispatchOutput> + Send>>;

enum RunState {
    /// Not yet dispatched: drive the owned dispatch future on the first poll, then transition to
    /// `Read` (a live read), `Buffered` (a terminal non-read batch), or `Done` (a dispatch-error Status).
    Pending(Box<PendingState>),
    /// A queue of already-built terminal messages (a non-read outcome), emitted in order then ended.
    Buffered(VecDeque<proto::RowBatch>),
    /// A live read. Boxed so the enum stays small (the read state owns the handle, columns, and the
    /// retained batch).
    Read(Guarded<ReadState>),
    /// Exhausted.
    Done,
}

/// The deferred-dispatch state (Phase 5 Slice 19.3): the owned dispatch future + everything needed to
/// build the follow-on `Read`/`Buffered`/error state once it resolves.
struct PendingState {
    dispatch: PendingDispatch,
    request_id: String,
    deadline: Option<Deadline>,
    /// The effective per-message cap for a read = `min(GrpcConfig.max_response_message_bytes, service.max_batch_bytes())`.
    max_message_bytes_read: usize,
    /// The per-response-message cap for a terminal non-read batch.
    max_response_message_bytes: usize,
    query_handle: WireQueryHandle,
}

struct PendingDispatch {
    future: DispatchFuture,
    disconnect: PendingDisconnect,
    /// How long a read's message may wait for the transport before the read is released.
    stall_limit: Duration,
    progress: Arc<Progress>,
    service: Arc<ExecutionService>,
}

struct PendingDisconnect {
    registration: QueryRegistration,
    armed: bool,
    cancellation: CancellationToken,
}

impl PendingDisconnect {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingDisconnect {
    fn drop(&mut self) {
        if self.armed {
            self.registration
                .claim_cause_and_cancel(QueryTerminalOutcome::disconnect(), &self.cancellation);
        }
    }
}

/// The terminal read state machine: `Header` (once) → bounded `Rows`* → `Terminal` (once). The
/// `ReadPhase::Complete` variant name below predates the D2 wire-grammar rename (Stage S3a,
/// sub-slice S3a-a, Story 6a: `Complete(RunComplete)` → `Terminal(TerminalEnvelope)`) and is kept as
/// an internal state name, unchanged, to avoid an unrelated identifier-rename ripple.
struct ReadState {
    /// The live read handle; `None` once exhausted/errored (dropping it cancels the producer).
    handle: Option<ServerReadHandle>,
    /// The CURRENT engine batch, retained (with its `OutputChannel` governor reservation) until ALL its
    /// rows have been converted and yielded — released only on the poll after its last row, or on drop
    /// (ADR-058). At most one is held at a time.
    current: Option<ServerReadBatch>,
    /// The next unread row index within `current`.
    cursor: usize,
    columns: Vec<String>,
    column_count: usize,
    request_id: String,
    /// The request-deadline timer (decision D7), an armed `tokio::time::Sleep`. It is POLLED in the
    /// Rows phase so an expiry DURING streaming WAKES the stream even while the batch poll is `Pending`
    /// (a stalled batch cannot exceed its deadline indefinitely) → emit `DeadlineExceeded` and drop the
    /// handle (cancels the producer + releases reservations). Reads only — this is never an fsync timer.
    /// `None` when no deadline was supplied (or a saturated one). The pre-columns / permit-wait cases
    /// are handled upstream by the read executor.
    timer: Option<Pin<Box<tokio::time::Sleep>>>,
    /// The effective per-message cap = `min(GrpcConfig.max_response_message_bytes, service.max_batch_bytes())`.
    max_message_bytes: usize,
    phase: ReadPhase,
    rows_returned: u64,
    /// The policy value fixed at admission, retained after the handle drops before the clean
    /// terminal is emitted on the next poll.
    effective_deadline: Option<WireEffectiveDeadline>,
    /// The stable Grax `ErrorCode` of the mid-stream failure this poll just emitted (D12): `RunStream`
    /// reads it to record `code` on the access event. Set alongside every error Status this state
    /// machine builds; `None` while streaming cleanly.
    last_error_code: Option<ErrorCode>,
    query_handle: WireQueryHandle,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadPhase {
    Header,
    Rows,
    Complete,
    Done,
}

impl RunStream {
    /// A deferred-dispatch stream (Phase 5 Slice 19.3): `run` builds this WITHOUT executing, so the
    /// dispatch (and any write commit) runs on the first BODY poll, outside tonic's `GrpcTimeout` race.
    /// The access `lane` is `"none"` until dispatch resolves and the real lane is known.
    fn pending(
        dispatch: PendingDispatch,
        request_id: String,
        deadline: Option<Deadline>,
        max_message_bytes_read: usize,
        max_response_message_bytes: usize,
        query_handle: WireQueryHandle,
        start: Instant,
    ) -> Self {
        let access_request_id = request_id.clone();
        let progress = Arc::clone(&dispatch.progress);
        RunStream {
            state: RunState::Pending(Box::new(PendingState {
                dispatch,
                request_id,
                deadline,
                max_message_bytes_read,
                max_response_message_bytes,
                query_handle,
            })),
            access: AccessLog {
                request_id: access_request_id,
                rpc: "Run",
                lane: "none",
                start,
                status: Code::Ok,
                grax_code: None,
                reached_terminal: false,
                progress,
            },
        }
    }
}

/// Build the single terminal `RowBatch` for a completed non-read outcome (Phase 5 Slice 19.3, extracted
/// so the deferred [`RunStream`] dispatch can construct it during body streaming). Validates every
/// tabular cell per-cell (A13/D9, via the checked terminal conversion) and bounds the whole message by
/// the response-message cap. A COMMITTED outcome whose detailed rows over-nest/overflow (or whose
/// conversion fails) falls back to `Committed` (ADR-037), never a false error implying rollback; an
/// uncommitted EXPLAIN/read-PROFILE conversion/size failure returns the stable Grax [`ErrorCode`].
fn build_write_terminal(
    resolved: ResolvedStatementOutcome,
    lane: &str,
    max_response_message_bytes: usize,
    query_handle: &WireQueryHandle,
) -> Result<proto::RowBatch, ErrorCode> {
    let committed_fallback = crate::http::committed_fallback_for(&resolved.outcome, Some(lane));
    let conversion = match resolved.names {
        Ok(names) => convert_outcome(resolved.outcome, &names),
        Err(error) => Err(WireError::Codec(error.to_string())),
    };
    match conversion {
        Ok(wire) => match proto::wire_body_to_terminal_row_batch_checked(&wire.body) {
            Ok(mut batch) => {
                attach_query_handle(&mut batch, query_handle);
                if proto::row_batch_encoded_len(&batch) <= max_response_message_bytes {
                    Ok(batch)
                } else if committed_fallback {
                    let mut committed = committed_row_batch();
                    attach_query_handle(&mut committed, query_handle);
                    Ok(committed)
                } else {
                    Err(ErrorCode::ResponseBufferOverflow)
                }
            }
            // A per-cell over-nest/overflow in the detailed tabular result.
            Err(cell_error) => {
                if committed_fallback {
                    let mut committed = committed_row_batch();
                    attach_query_handle(&mut committed, query_handle);
                    Ok(committed)
                } else {
                    Err(cell_error.code())
                }
            }
        },
        Err(error) => {
            if committed_fallback {
                let mut committed = committed_row_batch();
                attach_query_handle(&mut committed, query_handle);
                Ok(committed)
            } else {
                Err(error.code())
            }
        }
    }
}

/// Take room for a write's terminal batch, to be held while it is sent. A committed statement whose
/// detailed result there is no room for is answered `committed`, which takes none.
fn hold_write_terminal(
    service: &ExecutionService,
    batch: proto::RowBatch,
    committed_fallback: bool,
    query_handle: &WireQueryHandle,
) -> Result<(proto::RowBatch, Option<Reservation>), ErrorCode> {
    let mut committed = committed_row_batch();
    attach_query_handle(&mut committed, query_handle);
    if batch == committed {
        return Ok((batch, None));
    }
    // The bytes before a message are a flag and its length.
    match service.hold_answer(proto::row_batch_encoded_len(&batch) + 5) {
        Ok(charge) => Ok((batch, Some(charge))),
        Err(_) if committed_fallback => Ok((committed, None)),
        Err(_) => Err(ErrorCode::ResourceLimit),
    }
}

fn attach_query_handle(batch: &mut proto::RowBatch, query_handle: &WireQueryHandle) {
    let handle = proto::wire_query_handle_to_proto(query_handle);
    if let Some(proto::row_batch::Body::Terminal(terminal)) = batch.body.as_mut() {
        terminal.handle = Some(handle);
    } else {
        batch.handle = Some(handle);
    }
}

impl Stream for RunStream {
    type Item = Result<proto::RowBatch, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            // The stable Grax code of a mid-stream error, captured from the read state machine (D12).
            let mut error_grax_code: Option<ErrorCode> = None;
            let item = match &mut this.state {
                RunState::Done => Poll::Ready(None),
                RunState::Pending(_) => {
                    // Take the pending state OUT (releasing the borrow of `this.state`) so we can freely
                    // reassign it after the dispatch resolves.
                    let RunState::Pending(mut pending) =
                        std::mem::replace(&mut this.state, RunState::Done)
                    else {
                        unreachable!("just matched Pending")
                    };
                    let dispatch_poll = pending.dispatch.future.as_mut().poll(cx);
                    pending.dispatch.disconnect.disarm();
                    match dispatch_poll {
                        Poll::Pending => {
                            // Still executing: restore the pending state and yield.
                            this.state = RunState::Pending(pending);
                            return Poll::Pending;
                        }
                        Poll::Ready((result, lane)) => {
                            // Dispatch resolved: record the ACTUAL lane, then transition + re-loop.
                            this.access.lane = lane;
                            match result {
                                Err(error) => {
                                    let grax_code = dispatch_error_code(
                                        &pending.dispatch.disconnect.registration,
                                        &error,
                                    );
                                    let status = status_for_query_error(
                                        error,
                                        grax_code,
                                        &pending.request_id,
                                    );
                                    this.access.status = status.code();
                                    this.access.grax_code = Some(grax_code);
                                    this.access.reached_terminal = true;
                                    // `this.state` is already `Done`.
                                    return Poll::Ready(Some(Err(status)));
                                }
                                Ok(ResolvedQueryOutcome::Read(handle)) => {
                                    let columns = handle.columns().to_vec();
                                    let state = ReadState::new(
                                        handle,
                                        columns,
                                        std::mem::take(&mut pending.request_id),
                                        pending.deadline,
                                        pending.max_message_bytes_read,
                                        pending.query_handle,
                                    );
                                    this.state = RunState::Read(Guarded::new(
                                        state,
                                        pending.dispatch.stall_limit,
                                        Arc::clone(&pending.dispatch.progress),
                                    ));
                                    continue;
                                }
                                Ok(ResolvedQueryOutcome::Write(resolved)) => {
                                    let committed_fallback = crate::http::committed_fallback_for(
                                        &resolved.outcome,
                                        Some(lane),
                                    );
                                    let terminal = build_write_terminal(
                                        resolved,
                                        lane,
                                        pending.max_response_message_bytes,
                                        &pending.query_handle,
                                    )
                                    .and_then(|batch| {
                                        hold_write_terminal(
                                            &pending.dispatch.service,
                                            batch,
                                            committed_fallback,
                                            &pending.query_handle,
                                        )
                                    });
                                    match terminal {
                                        Ok((batch, charge)) => {
                                            this.access.progress.keep_answer(charge);
                                            let mut queue = VecDeque::with_capacity(1);
                                            queue.push_back(batch);
                                            this.state = RunState::Buffered(queue);
                                            continue;
                                        }
                                        Err(grax_code) => {
                                            let status =
                                                status_for(grax_code, &pending.request_id, None);
                                            this.access.status = status.code();
                                            this.access.grax_code = Some(grax_code);
                                            this.access.reached_terminal = true;
                                            return Poll::Ready(Some(Err(status)));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                RunState::Buffered(queue) => match queue.pop_front() {
                    Some(batch) => Poll::Ready(Some(Ok(batch))),
                    None => {
                        this.state = RunState::Done;
                        Poll::Ready(None)
                    }
                },
                RunState::Read(read) => match read.poll_item(cx) {
                    Poll::Ready(Some((item, code))) => {
                        error_grax_code = code;
                        Poll::Ready(Some(item))
                    }
                    Poll::Ready(None) => Poll::Ready(None),
                    Poll::Pending => Poll::Pending,
                },
            };
            // Record the disposition for the deferred access event (decision D12): on a terminal error,
            // both the gRPC status AND the stable Grax code.
            match &item {
                Poll::Ready(Some(Err(status))) => {
                    this.access.status = status.code();
                    this.access.grax_code = error_grax_code;
                    this.access.reached_terminal = true;
                    // Earlier messages may still be waiting for the client.
                    this.access.progress.failed(Ending {
                        status: status.clone(),
                        code: error_grax_code,
                    });
                }
                Poll::Ready(Some(Ok(batch)))
                    if matches!(batch.body, Some(proto::row_batch::Body::Terminal(_))) =>
                {
                    if let Some(grax_code) = error_grax_code {
                        this.access.status = grpc_code_for(grax_code);
                        this.access.grax_code = Some(grax_code);
                        this.access.progress.failed(Ending {
                            status: status_for(grax_code, &this.access.request_id, None),
                            code: Some(grax_code),
                        });
                    }
                    this.access.reached_terminal = true;
                }
                Poll::Ready(None) => this.access.reached_terminal = true,
                _ => {}
            }
            return item;
        }
    }
}

impl ReadState {
    /// Build a read state from a live handle (Phase 5 Slice 19.3): the mid-stream deadline timer is
    /// armed from the deadline's monotonic instant (a saturated deadline arms no timer), constructed
    /// within the caller's runtime and polled in the Rows phase.
    fn new(
        handle: ServerReadHandle,
        columns: Vec<String>,
        request_id: String,
        deadline: Option<Deadline>,
        max_message_bytes: usize,
        query_handle: WireQueryHandle,
    ) -> Self {
        let column_count = columns.len();
        let timer = deadline
            .and_then(|d| d.instant())
            .map(|at| Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(at))));
        let effective_deadline = crate::http::wire_effective_deadline(handle.effective_deadline());
        ReadState {
            handle: Some(handle),
            current: None,
            cursor: 0,
            columns,
            column_count,
            request_id,
            timer,
            max_message_bytes,
            phase: ReadPhase::Header,
            rows_returned: 0,
            effective_deadline,
            last_error_code: None,
            query_handle,
        }
    }
}

impl ReadState {
    /// Complete an already-begun read with its authority-recorded terminal. The same projector HTTP
    /// uses supplies the error code and metadata; only this adapter's existing protobuf carrier and
    /// per-message cap are transport-specific.
    fn finish_with_terminal(
        &mut self,
        winner: QueryTerminalOutcome,
    ) -> Poll<Option<Result<proto::RowBatch, Status>>> {
        let Some(handle) = self.handle.as_ref() else {
            self.phase = ReadPhase::Done;
            return Poll::Ready(None);
        };
        let (code, envelope) = crate::http::admitted_terminal_envelope(
            self.query_handle.clone(),
            winner,
            handle.effective_deadline(),
            self.rows_returned,
        );
        let terminal = terminal_row_batch(&envelope);
        self.handle = None;
        self.current = None;
        self.timer = None;
        self.phase = ReadPhase::Done;
        if proto::row_batch_encoded_len(&terminal) <= self.max_message_bytes {
            self.last_error_code = Some(code);
            Poll::Ready(Some(Ok(terminal)))
        } else {
            self.last_error_code = Some(ErrorCode::ResponseBufferOverflow);
            Poll::Ready(Some(Err(status_for(
                ErrorCode::ResponseBufferOverflow,
                &self.request_id,
                None,
            ))))
        }
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<proto::RowBatch, Status>>> {
        loop {
            match self.phase {
                ReadPhase::Header => {
                    self.phase = ReadPhase::Rows;
                    // The Header is capped like every other message: a long column alias
                    // over the effective cap is a ResponseBufferOverflow Status, never an oversized frame.
                    return match cap_or_overflow(
                        header_row_batch(&self.columns),
                        self.max_message_bytes,
                        &self.request_id,
                    ) {
                        Ok(batch) => Poll::Ready(Some(Ok(batch))),
                        Err(status) => {
                            self.last_error_code = Some(ErrorCode::ResponseBufferOverflow);
                            if let Some(handle) = self.handle.as_mut() {
                                handle.abort_with_error(ErrorCode::ResponseBufferOverflow);
                            }
                            self.handle = None;
                            self.current = None;
                            self.phase = ReadPhase::Done;
                            Poll::Ready(Some(Err(status)))
                        }
                    };
                }
                ReadPhase::Rows => {
                    // Deadline race DURING streaming (D7): poll the armed timer so expiry wakes the
                    // stream even while the batch poll below is `Pending`. A fired timer is not itself
                    // terminal truth: it may lose to a producer completion, so only a recorded Deadline
                    // winner emits the existing terminal envelope.
                    if let Some(timer) = self.timer.as_mut() {
                        if timer.as_mut().poll(cx).is_ready() {
                            if let Some(handle) = self.handle.as_mut() {
                                handle.expire_deadline();
                            }
                            self.timer = None;
                            let deadline_won = self.handle.as_ref().is_some_and(|handle| {
                                handle.terminal_outcome()
                                    == Some(QueryTerminalOutcome::Reason(
                                        grax_wire::WireTerminalReason::Deadline,
                                    ))
                            });
                            if deadline_won {
                                return self.finish_with_terminal(QueryTerminalOutcome::Reason(
                                    grax_wire::WireTerminalReason::Deadline,
                                ));
                            }
                        }
                    }
                    // Emit one bounded message from the retained current batch if it has rows left. The
                    // batch (and its reservation) stays alive across the split messages — released only
                    // once exhausted, below.
                    if self
                        .current
                        .as_ref()
                        .is_some_and(|batch| self.cursor < batch.rows().len())
                    {
                        let batch = self.current.as_ref().expect("current present");
                        match build_bounded_rows(
                            batch,
                            &mut self.cursor,
                            self.column_count,
                            self.max_message_bytes,
                        ) {
                            Ok((message, count)) => {
                                self.rows_returned += count;
                                return Poll::Ready(Some(Ok(message)));
                            }
                            // Response conversion/size failure remains the established gRPC Status
                            // path. The producer may have already claimed Clean after handing this
                            // raw batch to the adapter, so manufacturing a competing Error terminal
                            // here would contradict the authority rather than project its winner.
                            Err(error) => {
                                self.last_error_code = Some(error.code());
                                let status = status_for(error.code(), &self.request_id, None);
                                if let Some(handle) = self.handle.as_mut() {
                                    handle.abort_with_error(error.code());
                                }
                                self.handle = None;
                                self.current = None;
                                self.phase = ReadPhase::Done;
                                return Poll::Ready(Some(Err(status)));
                            }
                        }
                    }
                    // The current batch is exhausted: release it (and its reservation) NOW — the poll
                    // AFTER its last row was yielded (ADR-058) — then pull the next batch.
                    if self.current.is_some() {
                        self.current = None;
                        self.cursor = 0;
                    }
                    // `poll` is OWNED (the `ServerReadBatch` inside is owned), so no borrow of
                    // `self.handle` survives into the arms that mutate `self`.
                    let poll = match self.handle.as_mut() {
                        Some(handle) => handle.poll_next_resolved_batch(cx),
                        None => {
                            self.phase = ReadPhase::Done;
                            return Poll::Ready(None);
                        }
                    };
                    match poll {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Ok(Some(batch))) => {
                            self.current = Some(batch);
                            self.cursor = 0;
                        }
                        Poll::Ready(Ok(None)) => {
                            if let Some(winner) = self
                                .handle
                                .as_ref()
                                .and_then(crate::http::overriding_winner)
                            {
                                return self.finish_with_terminal(winner);
                            }
                            self.handle = None;
                            self.phase = ReadPhase::Complete;
                        }
                        // An engine error after Header is a complete, definitive terminal rather than a
                        // gRPC Status or clean EOF. Ensure the rare winner-free executor routes cannot
                        // be reclassified as Disconnect when the handle drops.
                        Poll::Ready(Err(error)) => {
                            let winner = if let Some(handle) = self.handle.as_mut() {
                                crate::http::ensure_error_winner(handle, error.code());
                                handle.terminal_outcome()
                            } else {
                                None
                            };
                            return match winner {
                                Some(winner) => self.finish_with_terminal(winner),
                                None => {
                                    self.last_error_code = Some(error.code());
                                    self.handle = None;
                                    self.phase = ReadPhase::Done;
                                    Poll::Ready(Some(Err(status_for(
                                        error.code(),
                                        &self.request_id,
                                        None,
                                    ))))
                                }
                            };
                        }
                    }
                }
                ReadPhase::Complete => {
                    self.phase = ReadPhase::Done;
                    // The Terminal is capped like every other message.
                    return match cap_or_overflow(
                        complete_row_batch(
                            self.rows_returned,
                            &self.query_handle,
                            self.effective_deadline,
                        ),
                        self.max_message_bytes,
                        &self.request_id,
                    ) {
                        Ok(batch) => Poll::Ready(Some(Ok(batch))),
                        Err(status) => {
                            self.last_error_code = Some(ErrorCode::ResponseBufferOverflow);
                            Poll::Ready(Some(Err(status)))
                        }
                    };
                }
                ReadPhase::Done => return Poll::Ready(None),
            }
        }
    }
}

impl StreamedRead for ReadState {
    /// A message and the stable Grax code it reports, if it reports a failure.
    type Item = (Result<proto::RowBatch, Status>, Option<ErrorCode>);

    fn poll_item(&mut self, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let item = self.poll(cx);
        item.map(|item| item.map(|item| (item, self.last_error_code)))
    }

    fn handle(&self) -> Option<&ServerReadHandle> {
        self.handle.as_ref()
    }

    fn abandon(mut self, outcome: QueryTerminalOutcome) -> Abandoned<Self::Item> {
        let mut ending = VecDeque::new();
        if self.phase == ReadPhase::Header {
            let header = cap_or_overflow(
                header_row_batch(&self.columns),
                self.max_message_bytes,
                &self.request_id,
            );
            if let Ok(header) = header {
                ending.push_back((Ok(header), None));
            }
        }
        if let Some(handle) = self.handle.as_mut() {
            handle.end_unread(outcome);
        }
        // Another end may have been recorded since `outcome` was chosen.
        let winner = self.handle.as_ref().and_then(|h| h.terminal_outcome());
        let outcome = winner
            .filter(|winner| *winner != QueryTerminalOutcome::Clean)
            .unwrap_or(outcome);
        self.current = None;
        if let Poll::Ready(Some(item)) = self.finish_with_terminal(outcome) {
            ending.push_back((item, self.last_error_code));
        }
        let code = crate::http::admitted_error_code(outcome);
        let status = status_for(code, &self.request_id, None);
        let code = Some(code);
        Abandoned {
            ending,
            recorded: Some((outcome, Ending { status, code })),
        }
    }
}

// The `Grax::RunStream` associated type must be `Send + 'static` — assert it structurally.
const _: fn() = || {
    fn assert_send_static<T: Send + 'static>() {}
    assert_send_static::<RunStream>();
};

impl GrpcAdapter {
    /// Finalize a unary response (`Schema`/`Health`/`Cancel`): build the error `Status` from the inner's
    /// stable Grax [`ErrorCode`], emit the single access event carrying both the gRPC status AND that
    /// Grax `code` (decision D12), and on success attach the `x-request-id` metadata.
    fn finish_unary<T>(
        &self,
        result: Result<Response<T>, ErrorCode>,
        request_id: &str,
        rpc: &'static str,
        lane: &'static str,
        start: Instant,
    ) -> Result<Response<T>, Status> {
        match result {
            Ok(mut response) => {
                emit_access_event(request_id, rpc, lane, Code::Ok, None, start);
                attach_request_id(response.metadata_mut(), request_id);
                Ok(response)
            }
            Err(grax_code) => {
                let status = status_for(grax_code, request_id, None);
                emit_access_event(request_id, rpc, lane, status.code(), Some(grax_code), start);
                Err(status)
            }
        }
    }
}

#[tonic::async_trait]
impl Grax for GrpcAdapter {
    type RunStream = RunStream;

    /// Execute one statement. Parses `grpc-timeout`, then validates format
    /// version → mandatory canonical query handle → requested deadline → mode/parameters → shared
    /// deadline policy BEFORE any execution, converts
    /// `proto::Value → grax_core::Value`, then DEFERS the controlled engine dispatch to the
    /// returned [`RunStream`]'s first poll. `run` itself NEVER suspends past validation,
    /// so the response future resolves in one poll and tonic's transport `GrpcTimeout` never races the
    /// dispatch — the write's uninterruptible commit/fsync runs during BODY streaming, so a committed
    /// write can never be falsely reported as `DeadlineExceeded` (the writer lane is the sole
    /// pre-commit deadline enforcer). A read streams Header → bounded Rows* → Terminal; a completed
    /// non-read yields one terminal batch (with the ADR-037 `Committed` fallback for a committed
    /// mutation whose detail can't convert/fit). DDL flows only through this same writer-lane dispatch.
    /// The single access event is deferred to the stream's drop; a pre-dispatch failure
    /// (validation or an already-expired deadline) emits it inline here.
    async fn run(
        &self,
        request: Request<proto::RunRequest>,
    ) -> Result<Response<Self::RunStream>, Status> {
        let request_id = self.resolve_request_id(&request);
        let start = Instant::now();

        // Parse the optional grpc-timeout duration before consuming the request (needs metadata).
        let timeout = parse_timeout_duration(request.metadata());
        // Put there by the listener, which hands the response's body over piece by piece.
        let progress = request
            .extensions()
            .get::<Arc<Progress>>()
            .cloned()
            .unwrap_or_default();
        let room = Room::take(request.extensions());
        let mut req = request.into_inner();

        // Validation order: grpc-timeout grammar → format version → mandatory canonical handle →
        // explicit-zero deadline check → mode/parameters → shared normalization, all before
        // execution/admission.
        let prepared = timeout.and_then(|timeout| {
            if req.format_version != WIRE_VERSION.0 {
                return Err(ErrorCode::UnsupportedVersion);
            }
            let query_handle = req
                .query_handle
                .as_ref()
                .ok_or(ErrorCode::InvalidArgument)
                .and_then(|handle| {
                    proto::proto_query_handle_to_wire(handle).map_err(|error| error.code())
                })?;
            if req
                .requested_deadline
                .as_ref()
                .is_some_and(|deadline| deadline.timeout_ms == 0)
            {
                return Err(ErrorCode::InvalidArgument);
            }
            let mode = query_mode_for(req.mode).map_err(|e| e.code())?;
            let params = proto::run_request_values(std::mem::take(&mut req.parameters))
                .map_err(|e| e.code())?;
            let normalized_deadline =
                normalize_run_deadline(&self.service, timeout, req.requested_deadline.as_ref())?;
            Ok((mode, params, normalized_deadline, query_handle))
        });
        let (mode, params, normalized_deadline, query_handle) = match prepared {
            Ok(prepared) => prepared,
            Err(code) => {
                let status = status_for(code, &request_id, None);
                emit_access_event(&request_id, "Run", "none", status.code(), Some(code), start);
                return Err(status);
            }
        };
        let params = match room {
            Some(room) => Parameters::decoded(params, room, req.statement.capacity()),
            None => Parameters::from(params),
        };

        // BLOCKING (D7): an ALREADY-EXPIRED deadline is rejected BEFORE any dispatch — NO admission, NO
        // snapshot, NO Header, NO write submission. (`tokio::time::timeout`/`sleep_until` would poll an
        // immediately-ready first event before the timer, so an explicit pre-check is required.)
        if normalized_deadline.deadline.is_expired() {
            let status = status_for(ErrorCode::DeadlineExceeded, &request_id, None);
            emit_access_event(
                &request_id,
                "Run",
                "none",
                status.code(),
                Some(ErrorCode::DeadlineExceeded),
                start,
            );
            return Err(status);
        }

        let cancellation = CancellationToken::new();
        let query_registration = match self.service.register_query(
            QueryHandle::from_wire(query_handle.clone()),
            cancellation.clone(),
        ) {
            Ok(registration) => registration,
            Err(code) => {
                let status = status_for(code, &request_id, None);
                emit_access_event(&request_id, "Run", "none", status.code(), Some(code), start);
                return Err(status);
            }
        };
        let pending_disconnect = PendingDisconnect {
            registration: query_registration.clone(),
            armed: true,
            cancellation: cancellation.clone(),
        };
        let control =
            ExecutionControl::registered(cancellation, normalized_deadline, query_registration)
                .sent_by_transport();

        // Finding-1 fix (D7): build a DEFERRED-dispatch stream. The owned future calls the ONE
        // controlled engine seam (threading a fresh cancellation token + the deadline) on the FIRST
        // BODY poll — so execution + any uninterruptible commit runs OUTSIDE tonic's `GrpcTimeout` race
        // on this response future. `run` does not `.await` past here, so the response resolves in one
        // poll and `GrpcTimeout` never fires against the dispatch.
        let max_message_bytes_read = self
            .config
            .max_response_message_bytes
            .min(self.service.max_batch_bytes());
        let max_response_message_bytes = self.config.max_response_message_bytes;
        let service = Arc::clone(&self.service);
        let statement = req.statement;
        let dispatch_request_id = request_id.clone();
        let dispatch: DispatchFuture = Box::pin(async move {
            // A fresh per-request token (armed cancel-on-drop by the engine machinery): dropping the
            // stream drops this future, cancelling a pre-commit write (a past-commit write finishes
            // uninterruptibly and the writer lane records its definitive outcome).
            let mut lane: Option<&'static str> = None;
            let result = service
                .execute_query_controlled(
                    mode,
                    statement,
                    params,
                    Some(&dispatch_request_id),
                    &mut lane,
                    control,
                )
                .await;
            (result, lane.unwrap_or("read"))
        });
        let stream = RunStream::pending(
            PendingDispatch {
                future: dispatch,
                disconnect: pending_disconnect,
                stall_limit: self.service.slow_client_timeout(),
                progress,
                service: Arc::clone(&self.service),
            },
            request_id.clone(),
            Some(normalized_deadline.deadline),
            max_message_bytes_read,
            max_response_message_bytes,
            query_handle,
            start,
        );
        let mut response = Response::new(stream);
        attach_request_id(response.metadata_mut(), &request_id);
        Ok(response)
    }

    /// Return the governed native schema lists (decision D6). Maps the native `SchemaView` through the
    /// grax-wire proto conversion; the governed admin snapshot's reservation is held until the response
    /// is built (ADR-058). An already-expired deadline is rejected (D7).
    async fn schema(
        &self,
        request: Request<proto::AdminRequest>,
    ) -> Result<Response<proto::SchemaResponse>, Status> {
        let request_id = self.resolve_request_id(&request);
        let start = Instant::now();
        let deadline = parse_deadline(request.metadata());
        let req = request.into_inner();
        let result = self.schema_inner(&req, deadline).await;
        self.finish_unary(result, &request_id, "Schema", "read", start)
    }

    /// Return the shared live service state + counters (decision D6/D13) — a locked-snapshot read off
    /// the same `ExecutionService` accessors the HTTP `/health` route reads, and the same shared
    /// [`crate::admin::health_service_state_to_wire`] projection HTTP `/health` calls (Phase 5 Slice
    /// 20.2 S3l/S3u/S3v) — never a second, transport-local lifecycle-to-wire mapping. Never mutates
    /// state. An already-expired deadline is rejected (D7).
    async fn health(
        &self,
        request: Request<proto::AdminRequest>,
    ) -> Result<Response<proto::HealthResponse>, Status> {
        #[cfg(test)]
        assert!(
            !crate::listener::PANIC_IN_GRPC_CONNECTION.load(std::sync::atomic::Ordering::SeqCst),
            "{}",
            crate::listener::MARKER
        );
        let request_id = self.resolve_request_id(&request);
        let start = Instant::now();
        let deadline = parse_deadline(request.metadata());
        let req = request.into_inner();
        let result = self.health_inner(&req, deadline);
        self.finish_unary(result, &request_id, "Health", "none", start)
    }

    /// Cancel one owner-controlled query through the same service-owned registry as HTTP. The
    /// operation is effect-idempotent while active and exposes no target-existence detail.
    async fn cancel(
        &self,
        request: Request<proto::CancelRequest>,
    ) -> Result<Response<proto::CancelResponse>, Status> {
        let request_id = self.resolve_request_id(&request);
        let start = Instant::now();
        let deadline = parse_deadline(request.metadata());
        let _room = Room::take(request.extensions());
        let req = request.into_inner();
        let result = self.cancel_inner(&req, deadline);
        self.finish_unary(result, &request_id, "Cancel", "none", start)
    }
}

impl GrpcAdapter {
    fn cancel_inner(
        &self,
        req: &proto::CancelRequest,
        deadline: Result<Option<Deadline>, ErrorCode>,
    ) -> Result<Response<proto::CancelResponse>, ErrorCode> {
        let deadline = deadline?;
        let request = proto::proto_to_cancel_request(req).map_err(|error| error.code())?;
        if deadline.is_some_and(|deadline| deadline.is_expired()) {
            return Err(ErrorCode::DeadlineExceeded);
        }
        self.service
            .cancel_query(&QueryHandle::from_wire(request.handle))?;
        let response = WireCancelResponse {
            format_version: WIRE_VERSION,
        };
        Ok(Response::new(proto::wire_cancel_response_to_proto(
            &response,
        )))
    }

    async fn schema_inner(
        &self,
        req: &proto::AdminRequest,
        deadline: Result<Option<Deadline>, ErrorCode>,
    ) -> Result<Response<proto::SchemaResponse>, ErrorCode> {
        // Returns the stable Grax `ErrorCode` on failure; `finish_unary` builds the Status + access
        // event (so the access line carries the `code`).
        let deadline = deadline?;
        if req.format_version != WIRE_VERSION.0 {
            return Err(ErrorCode::UnsupportedVersion);
        }
        // BLOCKING (D7): an ALREADY-EXPIRED deadline is rejected BEFORE starting the admin task —
        // `tokio::time::timeout` polls the inner future first, so an immediately-ready governed admin
        // read could otherwise win the race even when the deadline has already passed (and
        // `remaining()` returns `Some(ZERO)`). This explicit pre-check starts NO snapshot/admin task.
        if deadline.is_some_and(|d| d.is_expired()) {
            return Err(ErrorCode::DeadlineExceeded);
        }
        // Race the governed admin read against the deadline (D7): on timeout return DeadlineExceeded
        // while the owned admin task retains its resources until it actually completes (the
        // spawn_blocking admin read is truthfully uncancellable — no force-cancel here).
        let admin = match deadline.and_then(|d| d.remaining()) {
            Some(remaining) => match tokio::time::timeout(remaining, self.service.schema()).await {
                Ok(result) => result.map_err(|e| e.code())?,
                Err(_elapsed) => return Err(ErrorCode::DeadlineExceeded),
            },
            None => self.service.schema().await.map_err(|e| e.code())?,
        };
        let view = admin.value();
        let wire = WireSchemaResponse {
            format_version: WIRE_VERSION,
            labels: view.labels.clone(),
            relationship_types: view.relationship_types.clone(),
            property_keys: view.property_keys.clone(),
        };
        let response = proto::wire_schema_to_proto(&wire);
        // Cap the unary response against the response-message cap.
        if proto::message_encoded_len(&response) > self.config.max_response_message_bytes {
            return Err(ErrorCode::ResponseBufferOverflow);
        }
        Ok(Response::new(response))
    }

    fn health_inner(
        &self,
        req: &proto::AdminRequest,
        deadline: Result<Option<Deadline>, ErrorCode>,
    ) -> Result<Response<proto::HealthResponse>, ErrorCode> {
        let deadline = deadline?;
        if req.format_version != WIRE_VERSION.0 {
            return Err(ErrorCode::UnsupportedVersion);
        }
        if deadline.is_some_and(|d| d.is_expired()) {
            return Err(ErrorCode::DeadlineExceeded);
        }
        let svc = &self.service;
        let capabilities = svc.capability_snapshot_state().advertisement()?.clone();
        let identity = grax::build_identity();
        // One reading: the service state and everything read with it cannot disagree.
        let snapshot = svc.readiness();
        let (storage_health, memory_pressure) = crate::admin::health_storage_to_wire(&snapshot);
        let (lifecycle, readiness, reasons) = crate::admin::health_readiness_to_wire(&snapshot);
        let wire = WireHealthResponse {
            format_version: WIRE_VERSION,
            state: lifecycle,
            active_reads: svc.active_reads() as u64,
            active_writes: svc.active_writes() as u64,
            read_queue_depth: svc.read_queue_depth() as u64,
            reserved_bytes: svc.reserved_bytes() as u64,
            scheduler_id: svc.scheduler_id(),
            config_fingerprint: svc.config_fingerprint(),
            capabilities,
            storage_engine: identity.storage_engine.persisted_name().to_owned(),
            schema_version: identity.schema_version,
            build_version: identity.build_version.to_owned(),
            storage_health,
            memory_pressure,
            readiness,
            reasons,
            generation: snapshot.generation,
            holds: crate::admin::health_holds_to_wire(&snapshot),
        };
        let response = proto::wire_health_to_proto(&wire);
        if proto::message_encoded_len(&response) > MAX_HEALTH_RESPONSE_ENCODED_BYTES {
            return Err(ErrorCode::ResponseBufferOverflow);
        }
        // Cap the unary response against the response-message cap.
        if proto::message_encoded_len(&response) > self.config.max_response_message_bytes {
            return Err(ErrorCode::ResponseBufferOverflow);
        }
        Ok(Response::new(response))
    }
}

// ==================================================================================================
// Phase 5 Slice 19.3 — the outer correlation + request-size-preflight Tower wrapper (D9/D12).
// ==================================================================================================

/// An [`http_body::Body`] that REPLAYS the already-received leading `Bytes` chunk(s) BY REFERENCE, then
/// delegates to the remainder of the ORIGINAL request body (Phase 5 Slice 19.3, D9). The [`GrpcService`]
/// preflight peeks ONLY enough leading bytes to read the 5-byte gRPC envelope — it never fully collects
/// the body NOR deep-copies request payload: each retained chunk is the original refcounted `Bytes` (a
/// cheap clone/move, not a payload copy), replayed as its own frame. Uses only `http-body` + `bytes`
/// (both existing deps). `Unpin` (a `VecDeque<Bytes>` + a `Pin<Box<B>>`), so `poll_frame` can `get_mut`.
struct PrefixedBody<B> {
    /// The already-peeked leading chunks, replayed in order — each the ORIGINAL `Bytes` (no copy).
    prefix: VecDeque<Bytes>,
    /// The remainder of the original request body (its leading chunks already peeked into `prefix`).
    inner: Pin<Box<B>>,
}

impl<B> http_body::Body for PrefixedBody<B>
where
    B: http_body::Body<Data = Bytes>,
{
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, B::Error>>> {
        let this = self.get_mut();
        // Replay each retained leading chunk (the original refcounted `Bytes`, moved out — no copy),
        // then delegate to the streamed remainder.
        if let Some(chunk) = this.prefix.pop_front() {
            return Poll::Ready(Some(Ok(Frame::data(chunk))));
        }
        this.inner.as_mut().poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.prefix.is_empty() && self.inner.is_end_stream()
    }
}

/// The outcome of peeking a request body's leading gRPC message envelope (Phase 5 Slice 19.3, D9). The
/// retained leading chunks are the ORIGINAL refcounted `Bytes` — REPLAYED to the inner service, never a
/// payload deep-copy and never discarded.
enum EnvelopePeek {
    /// A full 5-byte envelope was read; carries the retained leading chunk(s) plus the declared
    /// uncompressed message length.
    Envelope {
        prefix: VecDeque<Bytes>,
        declared_len: u64,
    },
    /// The body ended before a full 5-byte envelope (truncated framing); carries what was read so the
    /// inner service + its codec see the same incomplete framing.
    Truncated { prefix: VecDeque<Bytes> },
    /// The transport failed while reading the leading bytes, BEFORE a full envelope was available.
    ReadError,
}

/// Peek ONLY the leading bytes needed to read the 5-byte gRPC message envelope (Phase 5 Slice 19.3,
/// D9): poll possibly-fragmented frames until the retained chunks hold 5 bytes, then STOP — the loop
/// exits the instant `buffered >= GRPC_HEADER_LEN`, so a FURTHER frame (which might be `Pending` or an
/// error) is NEVER polled. Request payload is NEVER deep-copied into the peek buffer: each received
/// chunk is retained as the ORIGINAL refcounted `Bytes` (for [`PrefixedBody`] to replay by reference),
/// and the envelope's 4-byte length prefix is read via a stack copy of AT MOST 5 bytes. So the over-cap
/// body is never materialized and error precedence is correct (an over-cap envelope is decided before
/// any later error frame is observed).
async fn peek_envelope<B>(body: &mut Pin<Box<B>>) -> EnvelopePeek
where
    B: http_body::Body<Data = Bytes>,
{
    let mut chunks: VecDeque<Bytes> = VecDeque::new();
    let mut buffered = 0usize;
    while buffered < GRPC_HEADER_LEN {
        match std::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await {
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    if !data.is_empty() {
                        buffered += data.len();
                        // Retain the ORIGINAL chunk by reference (no payload copy).
                        chunks.push_back(data);
                    }
                }
                // A non-data (trailers) frame carries no payload; keep polling for the envelope.
            }
            Some(Err(_)) => return EnvelopePeek::ReadError,
            None => return EnvelopePeek::Truncated { prefix: chunks },
        }
    }
    // Read the 5-byte envelope with a stack copy of AT MOST GRPC_HEADER_LEN bytes across the retained
    // chunks — never copying any payload beyond the envelope into a heap buffer.
    let mut header = [0u8; GRPC_HEADER_LEN];
    let mut filled = 0usize;
    'copy: for chunk in &chunks {
        for &byte in chunk.iter() {
            header[filled] = byte;
            filled += 1;
            if filled == GRPC_HEADER_LEN {
                break 'copy;
            }
        }
    }
    let declared_len =
        u32::from_be_bytes(header[1..GRPC_HEADER_LEN].try_into().expect("4 bytes")) as u64;
    EnvelopePeek::Envelope {
        prefix: chunks,
        declared_len,
    }
}

/// Map a gRPC method path (`/grax.v1.Grax/{Method}`) onto a stable RPC name for the access log; an
/// unrecognized path is `"unknown"` (a codec-level failure on a bad route still logs one sanitized
/// event).
fn rpc_name_from_path(path: &str) -> &'static str {
    match path {
        "/grax.v1.Grax/Run" => "Run",
        "/grax.v1.Grax/Schema" => "Schema",
        "/grax.v1.Grax/Health" => "Health",
        "/grax.v1.Grax/Cancel" => "Cancel",
        _ => "unknown",
    }
}

/// The request message of a method, by the name [`rpc_name_from_path`] gives it.
fn proto_request(rpc: &str) -> Option<ProtoRequest> {
    match rpc {
        "Run" => Some(ProtoRequest::Run),
        "Cancel" => Some(ProtoRequest::Cancel),
        "Schema" | "Health" => Some(ProtoRequest::Admin),
        _ => None,
    }
}

/// prost's description of its recursion-limit decode failure. prost 0.14.6 keeps the error kind
/// crate-private, so this text (with static message and field names only, never client bytes) is the
/// one public signal; the tripwire `prost_recursion_failure_carries_the_request_depth_marker` pins it.
const PROST_RECURSION_LIMIT_TEXT: &str = "recursion limit reached";

/// Whether the inner server's response is the codec's recursion-limit failure on a Run request (H2,
/// HC3): a request past the decoder's recursion budget that never reached the handler, in practice an
/// over-deep parameter (nested unknown groups also qualify). All four must hold: the RPC is Run (the
/// only request whose schema recurses), no handler attached `x-request-id`, the trailers-only head is
/// `Internal`, and its message carries [`PROST_RECURSION_LIMIT_TEXT`]. Anything else, including any
/// other decode failure, is left to [`correlate_response`] unchanged.
fn is_request_depth_rejection(rpc: &str, response: &http::Response<tonic::body::Body>) -> bool {
    rpc == "Run"
        && !response.headers().contains_key(&REQUEST_ID_HEADER)
        && Status::from_header_map(response.headers()).is_some_and(|status| {
            status.code() == Code::Internal && status.message().contains(PROST_RECURSION_LIMIT_TEXT)
        })
}

/// Correlate the inner server's response (Phase 5 Slice 19.3, D12). If the response head already carries
/// this call's `x-request-id`, the request REACHED a handler — the adapter owns correlation and emitted the single
/// access event, so this is a no-op. Otherwise a codec-level/malformed request never reached a handler:
/// inject the server-owned id into the response head AND emit exactly one sanitized `grax_server::access`
/// event (the gRPC status read from the trailers-only error head; no statement/parameter values, ADR-038).
/// A Run request-depth failure never gets here: [`GrpcService`] remaps it first.
fn correlate_response(
    mut response: http::Response<tonic::body::Body>,
    request_id: &str,
    rpc: &'static str,
    start: Instant,
) -> http::Response<tonic::body::Body> {
    // Only this call's id counts: an error of the request body brings metadata of its own.
    let handled = response
        .headers()
        .get(&REQUEST_ID_HEADER)
        .is_some_and(|value| value.as_bytes() == request_id.as_bytes());
    if handled {
        return response;
    }
    if let Ok(value) = http::HeaderValue::from_str(request_id) {
        response.headers_mut().insert(REQUEST_ID_HEADER, value);
    }
    let code = Status::from_header_map(response.headers())
        .map(|status| status.code())
        .unwrap_or(Code::Unknown);
    emit_access_event(request_id, rpc, "none", code, None, start);
    response
}

/// The answer to a call whose request did not arrive in time, with its access line.
fn body_timed_out(
    request_id: &str,
    rpc: &'static str,
    start: Instant,
) -> http::Response<tonic::body::Body> {
    let status = status_for(ErrorCode::DeadlineExceeded, request_id, None);
    let code = Some(ErrorCode::DeadlineExceeded);
    emit_access_event(request_id, rpc, "none", status.code(), code, start);
    status.into_http()
}

/// The access line of a call that is dropped before anything else has taken it on: the client gave
/// it up while its first message was still arriving or while its handler waited, or it unwound.
struct Unanswered {
    request_id: String,
    rpc: &'static str,
    start: Instant,
    armed: bool,
}

impl Unanswered {
    /// The call has its answer, which writes the line.
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for Unanswered {
    fn drop(&mut self) {
        if self.armed {
            let code = unfinished_code();
            emit_access_event(&self.request_id, self.rpc, "none", code, None, self.start);
        }
    }
}

/// The answer to a call the request checks refuse: trailers only, with the access event of any call.
/// Neither the body nor the service is reached.
pub(crate) fn not_permitted_response(
    request_id: &str,
    path: &str,
    start: Instant,
) -> http::Response<tonic::body::Body> {
    let status = status_for(ErrorCode::NotPermitted, request_id, None);
    emit_access_event(
        request_id,
        rpc_name_from_path(path),
        "none",
        status.code(),
        Some(ErrorCode::NotPermitted),
        start,
    );
    status.into_http()
}

/// The outer correlation + request-size-preflight Tower service wrapping the generated
/// `GraxServer<GrpcAdapter>` (Phase 5 Slice 19.3, decisions D9/D12). It is the single service both the
/// in-process harness and [`serve_grpc`] drive. Per request it: (1) mints ONE server-owned
/// `x-request-id` BEFORE any protobuf decode and hands it to the handler, so that the handler and the
/// query/writer logs share it and no client value is used; (2) runs a TRUE streaming 5-byte
/// unary-envelope preflight — it peeks ONLY the leading bytes needed for the envelope (never fully
/// collecting the body) and, the instant a declared message length over `max_request_bytes` is read,
/// returns a rich `RequestTooLarge` Status WITHOUT polling any further frame, so an over-cap body is
/// never materialized and a later `Pending`/error frame is never observed; the peeked bytes are
/// REPLAYED to the codec ahead of the streamed remainder (whose actual size is bounded by tonic's own
/// max-decoding-message-size, defense in depth); (3) answers a Run request past the stock prost decode
/// recursion budget with a typed, correlated `InvalidArgument`, logged once
/// ([`is_request_depth_rejection`], H2); (4) attaches the id to the initial response metadata even on
/// other codec-level failures and logs exactly one sanitized access event for a request that never
/// reached a handler ([`correlate_response`]). It owns no executor/lane/scheduler/governor/runtime
/// (D13) — only this thin protocol framing.
///
/// The listener puts the request header checks in front of this service. A call they refuse does not
/// reach it, and gets its request id and access event there.
#[derive(Clone)]
pub struct GrpcService {
    inner: GraxServer<GrpcAdapter>,
    service: Arc<ExecutionService>,
    max_request_bytes: usize,
}

impl<B> TowerService<http::Request<B>> for GrpcService
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        // The inner generated server is always ready (its own `poll_ready` is `Ready(Ok)`), and this
        // wrapper adds no readiness gate, so a clone-and-call in `call` never races a not-ready service.
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let mut inner = self.inner.clone();
        let service = Arc::clone(&self.service);
        let max_request_bytes = self.max_request_bytes;
        // (1) One server-owned correlation id, minted BEFORE any decode (D12), and the guard of its
        // access line, so that a future dropped before its first poll writes it too.
        let unanswered = Unanswered {
            request_id: service.next_request_id(),
            rpc: rpc_name_from_path(req.uri().path()),
            start: Instant::now(),
            armed: true,
        };
        Box::pin(async move {
            let request_id = unanswered.request_id.clone();
            let (rpc, start) = (unanswered.rpc, unanswered.start);
            let (mut parts, body) = req.into_parts();
            // The size of a head is bounded by HTTP/2 itself. A refused one is not a call.
            if http_server::head_is_too_large(0, &parts.headers) {
                let code = Code::ResourceExhausted;
                emit_access_event(&request_id, rpc, "none", code, None, start);
                unanswered.disarm();
                let mut refused = Status::resource_exhausted("too many header fields");
                if let Ok(id) = MetadataValue::try_from(request_id.as_str()) {
                    refused.metadata_mut().insert(REQUEST_ID_METADATA_KEY, id);
                }
                return Ok(refused.into_http());
            }
            let call = match parts.extensions.get::<ConnectionHandle>() {
                Some(connection) => {
                    connection.multiplexed();
                    let Some(call) = connection.call() else {
                        // The connection is being closed, so nothing is run.
                        let code = Code::Unavailable;
                        emit_access_event(&request_id, rpc, "none", code, None, start);
                        unanswered.disarm();
                        let mut closing = Status::unavailable("the connection is being closed");
                        if let Ok(id) = MetadataValue::try_from(request_id.as_str()) {
                            closing.metadata_mut().insert(REQUEST_ID_METADATA_KEY, id);
                        }
                        return Ok(closing.into_http());
                    };
                    Some(Arc::new(call))
                }
                None => None,
            };
            let connection = parts.extensions.get::<ConnectionHandle>();
            let limit = connection.and_then(ConnectionHandle::body_limit);
            let progress = Progress::grpc(call.as_deref().map(Call::turn));
            let body_progress = Arc::clone(&progress);

            // Whatever returns from this block has written the call's line or passed it on with the
            // response. Nothing here waits between that and the end of the block.
            let answered = async move {
                // The handler, and with it the query and writer-outcome logs, takes the server's id.
                parts.extensions.insert(ServerRequestId(request_id.clone()));

                // (2) TRUE streaming 5-byte envelope preflight (D9): peek ONLY the leading bytes; reject an
                // over-cap declared length IMMEDIATELY, before polling any further frame or materializing the
                // body. `peek_envelope` leaves the peeked bytes to be replayed via `PrefixedBody`.
                let body = TimedBody::new(Box::pin(body), limit);
                let expired = body.expired();
                let mut body = Box::pin(body);
                let reconstructed = match peek_envelope(&mut body).await {
                    EnvelopePeek::Envelope {
                        prefix,
                        declared_len,
                    } => {
                        if declared_len > max_request_bytes as u64 {
                            // Decided from the 5-byte envelope alone — no further frame is ever polled, so a
                            // later `Pending`/error frame cannot flip this to an `IoError` (precedence).
                            let status = status_for(ErrorCode::RequestTooLarge, &request_id, None);
                            emit_access_event(
                                &request_id,
                                rpc,
                                "none",
                                status.code(),
                                Some(ErrorCode::RequestTooLarge),
                                start,
                            );
                            return Ok(status.into_http());
                        }
                        // What tonic refuses from the headers alone goes to it unread.
                        let encoding = parts.headers.get("grpc-encoding");
                        let unread = prefix.iter().find_map(|chunk| chunk.first()) != Some(&0)
                            || encoding.is_some_and(|name| name != "identity");
                        let body = PrefixedBody {
                            prefix,
                            inner: body,
                        };
                        match proto_request(rpc).filter(|_| !unread) {
                            // Nor does anything read the body of a call to no method.
                            None => tonic::body::Body::new(body),
                            Some(request) => {
                                let free = if rpc == "Cancel" {
                                    crate::http::CANCEL_FREE_BYTES
                                } else {
                                    0
                                };
                                let governor = service.governor();
                                // Fits, having passed the limit above.
                                let length = declared_len as usize;
                                let body = Box::pin(body);
                                match grpc_body::receive(body, length, request, governor, free)
                                    .await
                                {
                                    Ok((body, room)) => {
                                        if let Some(room) = room {
                                            parts.extensions.insert(room);
                                        }
                                        body
                                    }
                                    Err(Refused::NoRoom) => {
                                        let code = ErrorCode::ResourceLimit;
                                        let status = status_for(code, &request_id, None);
                                        let answered = status.code();
                                        emit_access_event(
                                            &request_id,
                                            rpc,
                                            "none",
                                            answered,
                                            Some(code),
                                            start,
                                        );
                                        return Ok(status.into_http());
                                    }
                                    Err(Refused::Cut(text)) => {
                                        let cut = Status::internal(text).into_http();
                                        return Ok(correlate_response(
                                            cut,
                                            &request_id,
                                            rpc,
                                            start,
                                        ));
                                    }
                                }
                            }
                        }
                    }
                    // Truncated framing: hand the short prefix to the codec, which rejects it as incomplete.
                    EnvelopePeek::Truncated { prefix } => tonic::body::Body::new(PrefixedBody {
                        prefix,
                        inner: body,
                    }),
                    // A transport failure before a full envelope was available (no declared length yet).
                    EnvelopePeek::ReadError
                        if !expired.load(std::sync::atomic::Ordering::SeqCst) =>
                    {
                        let status = status_for(ErrorCode::IoError, &request_id, None);
                        emit_access_event(
                            &request_id,
                            rpc,
                            "none",
                            status.code(),
                            Some(ErrorCode::IoError),
                            start,
                        );
                        return Ok(status.into_http());
                    }
                    EnvelopePeek::ReadError => {
                        return Ok(body_timed_out(&request_id, rpc, start));
                    }
                };

                // Reconstruct the request by replaying the peeked prefix ahead of the streamed remainder, and
                // delegate to the generated server. Its own max-decoding-message-size is the actual-size
                // defense in depth beneath this preflight.
                parts.extensions.insert(Arc::clone(&body_progress));
                let inner_req = http::Request::from_parts(parts, reconstructed);
                let response = match inner.call(inner_req).await {
                    Ok(response) => response,
                    Err(never) => match never {},
                };

                // The generated server answers a body error with a status of its own.
                if expired.load(std::sync::atomic::Ordering::SeqCst) {
                    return Ok(body_timed_out(&request_id, rpc, start));
                }

                // (3) A Run parameter past the request decode budget (H2): typed, correlated, logged once.
                if is_request_depth_rejection(rpc, &response) {
                    let status = status_for(ErrorCode::InvalidArgument, &request_id, None);
                    emit_access_event(
                        &request_id,
                        rpc,
                        "none",
                        status.code(),
                        Some(ErrorCode::InvalidArgument),
                        start,
                    );
                    return Ok(status.into_http());
                }

                // (4) Correlate the response; a handler-reached request already logged its own event.
                let response = correlate_response(response, &request_id, rpc, start);
                Ok::<_, Infallible>(response)
            }
            .await;
            unanswered.disarm();
            // Every answer of the block, an early one too, takes the call with it.
            answered.map(|mut response| {
                if let Some(call) = &call {
                    response.extensions_mut().insert(Arc::clone(call));
                }
                response.map(|body| tonic::body::Body::new(Paced::new(body, progress, call)))
            })
        })
    }
}

// ==================================================================================================
// Phase 5 Slice 19.3 — the loopback-default gRPC listener (D11), mirroring the HTTP `listener.rs`.
// ==================================================================================================

/// The gRPC listener's typed error (Phase 5 Slice 19.3, decision D11), exhaustively
/// [`GrpcListenerError::code`]-mapped like every other typed error in this crate — no wildcard arm.
/// Mirrors the HTTP [`crate::ListenerError`], plus a distinct `Transport` variant for a
/// `tonic::transport` serve failure.
#[derive(Debug)]
pub enum GrpcListenerError {
    /// The configuration was rejected BEFORE any socket syscall (validate-before-bind): a non-loopback
    /// bind address without [`GrpcConfig::allow_insecure_remote`], or a byte cap below the floor the
    /// commit-truthful fallback / minimal request needs. Reuses [`grax_core::ErrorCode::InvalidConfiguration`].
    InvalidConfiguration,
    /// The `TcpListener::bind`/`local_addr` syscall failed.
    Io(std::io::Error),
    /// The `tonic::transport` server accept/serve loop failed after a successful bind.
    Transport(tonic::transport::Error),
}

impl GrpcListenerError {
    /// The stable, transport-neutral classification of this error — exhaustive, no wildcard.
    pub fn code(&self) -> ErrorCode {
        match self {
            GrpcListenerError::InvalidConfiguration => ErrorCode::InvalidConfiguration,
            // Both a bind syscall failure and a transport serve failure are I/O-level (→ `Unavailable`
            // under the gRPC mapping); they stay distinct variants for precise `Display`/`source`.
            GrpcListenerError::Io(_) | GrpcListenerError::Transport(_) => ErrorCode::IoError,
        }
    }
}

impl std::fmt::Display for GrpcListenerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GrpcListenerError::InvalidConfiguration => f.write_str(
                "invalid gRPC listener configuration: a non-loopback bind address requires \
                 allow_insecure_remote=true, and the byte caps must be at least their floors \
                 (max_response_message_bytes >= the minimal Committed RowBatch, max_request_bytes >= \
                 the gRPC message envelope)",
            ),
            GrpcListenerError::Io(e) => write!(f, "gRPC listener I/O error: {e}"),
            GrpcListenerError::Transport(e) => write!(f, "gRPC transport error: {e}"),
        }
    }
}

impl std::error::Error for GrpcListenerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            GrpcListenerError::InvalidConfiguration => None,
            GrpcListenerError::Io(e) => Some(e),
            GrpcListenerError::Transport(e) => Some(e),
        }
    }
}

/// A move-only handle to one spawned real gRPC serve task (Phase 5 Slice 20.2-S3k), returned by
/// [`spawn_grpc_listener`]. Mirrors the HTTP [`crate::listener::HttpListenerJoin`] exactly: the nested
/// result is intentional and never flattened — the outer [`tokio::task::JoinHandle`] result preserves
/// Tokio cancellation/panic information as a [`tokio::task::JoinError`], and the inner `Result`
/// preserves the transport's own [`GrpcListenerError`]. Neither layer is logged-and-discarded,
/// converted into lifecycle state, or otherwise erased here — S3t owns and awaits this wrapper outside
/// the shutdown coordinator's synchronous call stack. This type is not stored in
/// [`crate::listener_control::StopListeners`], `ExecutionService`, the shutdown coordinator, an
/// adapter, or service state; signaling stop and observing this join stay structurally separate (S3i's
/// `StopListeners` publishes the request, this wrapper only observes the spawned gRPC task's own
/// terminal result). Move-only: no `Clone`/`Copy`. Its real, live caller (Phase 5 Slice 20.2-S3t) is
/// `crate::runtime_bridge::shutdown_and_join`.
pub(crate) struct GrpcListenerJoin {
    handle: tokio::task::JoinHandle<Result<(), GrpcListenerError>>,
    addr: SocketAddr,
}

impl GrpcListenerJoin {
    /// Await the spawned gRPC serve task's completion. Does only `self.handle.await` — no stop signaling,
    /// coordinator call, lifecycle mutation, retry, abort, detach, or runtime creation.
    pub(crate) async fn join(
        self,
    ) -> Result<Result<(), GrpcListenerError>, tokio::task::JoinError> {
        self.handle.await
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        tokio::task::JoinHandle<Result<(), GrpcListenerError>>,
        SocketAddr,
    ) {
        (self.handle, self.addr)
    }
}

/// Pure, validate-before-bind resolution of `cfg`'s bind address (Phase 5 Slice 19.3, D11). No socket
/// syscall — decided entirely from `cfg`:
///
/// 1. an undersized `max_response_message_bytes` (below the minimal `Committed` floor, so the
///    commit-truthful fallback could not encode) or `max_request_bytes` (below the gRPC envelope) is
///    rejected here, so the production `serve_grpc` path never reaches `GrpcAdapter::new`'s hard assert;
/// 2. a loopback address is always accepted;
/// 3. a non-loopback address (including the `0.0.0.0`/`::` unspecified wildcards, which are NOT
///    loopback) is accepted only with [`GrpcConfig::allow_insecure_remote`].
fn resolve_grpc_bind_addr(cfg: &GrpcConfig) -> Result<SocketAddr, GrpcListenerError> {
    if cfg.max_response_message_bytes < proto::committed_row_batch_encoded_len()
        || cfg.max_request_bytes < GRPC_HEADER_LEN
    {
        return Err(GrpcListenerError::InvalidConfiguration);
    }
    if cfg.bind_addr.ip().is_loopback() || cfg.allow_insecure_remote {
        return Ok(cfg.bind_addr);
    }
    Err(GrpcListenerError::InvalidConfiguration)
}

/// Validate `cfg` and bind a real [`tokio::net::TcpListener`], returning it plus the OS-assigned
/// [`SocketAddr`] (Phase 5 Slice 19.3, D11). Validation ([`resolve_grpc_bind_addr`]) runs BEFORE the
/// `bind` syscall: an un-acknowledged non-loopback address (or an undersized cap) returns
/// [`GrpcListenerError::InvalidConfiguration`] with no socket ever opened; a bind I/O failure surfaces
/// as [`GrpcListenerError::Io`]. Emits EXACTLY ONE prominent `tracing::warn!` — only after a successful
/// bind, and only when the bound address is non-loopback (an acknowledged, unauthenticated listener).
/// Mirrors the HTTP `bind_listener`. Never calls `ExecutionService::start`.
pub async fn bind_grpc_listener(
    cfg: &GrpcConfig,
) -> Result<(TcpListener, SocketAddr), GrpcListenerError> {
    let addr = resolve_grpc_bind_addr(cfg)?;
    let listener = TcpListener::bind(addr)
        .await
        .map_err(GrpcListenerError::Io)?;
    let real_addr = listener.local_addr().map_err(GrpcListenerError::Io)?;
    if !cfg.bind_addr.ip().is_loopback() {
        tracing::warn!(
            bind_addr = %real_addr,
            "grax-server is serving UNAUTHENTICATED gRPC on the non-loopback address {real_addr}; \
             allow_insecure_remote is enabled and there is no authentication or TLS yet, so anyone \
             able to reach this address can execute queries against the database"
        );
    }
    Ok((listener, real_addr))
}

/// The one graceful `tonic::transport::Server` composition shared by [`serve_grpc`] and
/// [`spawn_grpc_listener`] (Phase 5 Slice 20.2-S3k, mirroring the HTTP `build_http_graceful`). This is
/// deliberately a PLAIN (non-`async`) function that RETURNS the composed future rather than awaiting
/// it: the subscribe to `service`'s S3i [`crate::listener_control::StopListeners`] stop control, and
/// `GrpcAdapter::new(service, cfg).into_service()` (which consumes the `Arc<ExecutionService>`), both
/// run synchronously in this function's body — i.e. the instant a caller *calls* this function, not
/// whenever the returned future first happens to be polled. This is what lets [`spawn_grpc_listener`]
/// guarantee "subscribed before spawned": an `async fn` body (the naive shape) would defer the
/// subscribe until first poll, which on a current-thread runtime may not happen until after
/// `spawn_grpc_listener` has already returned — too late for an immediate `signal_stop()` call to find
/// a receiver. Subscribing before the `Arc` moves into the adapter is required too (a receiver created
/// after would miss an in-flight stop request).
///
/// `tonic::transport::Server::serve_with_incoming_shutdown` then owns the accept-close-then-drain
/// sequence: new network acceptance stops, already-accepted connections/streams are notified to shut
/// down gracefully, and only then does the returned future resolve — reproduced from nowhere else in
/// this module. This function contains no lifecycle state — it never imports, reads, or mutates
/// `Lifecycle`/`LifecycleState`/`ServiceState`; network acceptance closure supports lifecycle shutdown
/// without being lifecycle authority itself.
fn build_grpc_graceful(
    listener: TcpListener,
    service: Arc<ExecutionService>,
    cfg: GrpcConfig,
) -> impl Future<Output = Result<(), GrpcListenerError>> + Send + 'static {
    let mut receiver = service.listener_control().subscribe(); // EAGER: runs when this fn is called, before the adapter is built, before the caller can spawn/return
                                                               // What the listener requires of a call is checked here, not in `into_service`.
    let checks = Arc::clone(&service);
    let svc = GrpcAdapter::new(service, cfg).into_service();
    let svc = crate::request_checks::grpc_service(&checks, svc);
    let accepted = WriteLimitedListener {
        listener,
        limit: checks.slow_client_timeout(),
        listeners: checks.listener_control().clone(),
        stopping_limit: checks.stopping_limit(),
        connections: checks.connections(),
    }
    .incoming();

    async move {
        tonic::transport::Server::builder()
            .max_concurrent_streams(MAX_CONCURRENT_STREAMS)
            .serve_with_incoming_shutdown(
                svc,
                accepted,
                async move { receiver.wait_for_stop().await }, // async move OWNS receiver (Send+'static)
            )
            .await
            .map_err(GrpcListenerError::Transport)
    }
}

/// Bind (via [`bind_grpc_listener`]) and serve the single generated `Grax` service over `service`,
/// GRACEFULLY (Phase 5 Slice 20.2-S3k, decisions D10/D11). Runs on the CALLER's runtime —
/// `serve_with_incoming_shutdown` drives the one [`GrpcService`]-wrapped `GraxServer<GrpcAdapter>` and
/// spawns per-connection protocol tasks with `tokio::spawn`, supported by a current-thread runtime with
/// the `rt` feature; it constructs NO runtime or thread pool, and `rt-multi-thread` stays forbidden.
/// Takes an ALREADY-started `Arc<ExecutionService>` and NEVER calls `ExecutionService::start` (a
/// source-scan gate enforces this).
///
/// Returns on a configuration/bind/transport error, OR after the service's
/// [`crate::listener_control::StopListeners`] stop request has closed new gRPC network acceptance and
/// all already-accepted connection/stream work has gracefully finished. A service that is never
/// signaled keeps this backward-compatible with the prior behavior — it serves until I/O failure or
/// task cancellation/process teardown. A configuration or bind failure is
/// [`GrpcListenerError::InvalidConfiguration`]/[`GrpcListenerError::Io`]; a transport serve failure is
/// [`GrpcListenerError::Transport`].
///
/// This directly `.await`s the shared graceful-run composition ([`build_grpc_graceful`]) on the
/// CALLER's runtime; it does not spawn a task and does not coerce a `tokio::task::JoinError` into
/// `GrpcListenerError` (a task panic must never be mislabeled as gRPC transport I/O). A caller that
/// needs split start/join completion ownership uses [`crate::Listener`] instead.
///
/// **Deadline / commit-truthfulness (finding-1, verified against vendored `tonic-0.14.6`).** On this
/// transport path tonic wraps our service with its `GrpcTimeout` middleware
/// (`transport/server/mod.rs:1238`, via `MakeSvc`), which parses the CLIENT `grpc-timeout` header and
/// races our service's RESPONSE future against a `tokio::time::sleep`, DROPPING it on expiry
/// (`transport/service/grpc_timeout.rs:41-62`). That would violate D7 ("do not race the write terminal
/// with a timer") if a committing write were awaited inside the response future. It is NOT:
/// [`GrpcAdapter::run`] DEFERS all execution to the [`RunStream`] body and never suspends, so the
/// response future resolves in one poll and `GrpcTimeout` never races the dispatch — the write's
/// uninterruptible commit runs during body streaming, with the writer lane as the sole pre-commit
/// deadline enforcer.
pub async fn serve_grpc(
    service: Arc<ExecutionService>,
    cfg: GrpcConfig,
) -> Result<(), GrpcListenerError> {
    let (listener, _addr) = bind_grpc_listener(&cfg).await?;
    build_grpc_graceful(listener, service, cfg).await
}

/// Bind (via [`bind_grpc_listener`], synchronously with respect to this async caller — this does not
/// return until the bind has succeeded) and spawn the same graceful serve composition [`serve_grpc`]
/// uses, returning immediately with a separate [`GrpcListenerJoin`] (Phase 5 Slice 20.2-S3k). Uses
/// `tokio::spawn` on the CALLER's currently entered runtime — it creates no runtime, executor, thread,
/// or blocking pool of its own.
///
/// The caller already owns the same `Arc<ExecutionService>` passed in here, and therefore reaches the
/// distinct stop-signal capability through `service.listener_control()`; this function deliberately
/// does not return a cloned `StopListeners`, a tuple containing one, or a new independent control — so
/// exactly one service-owned signal authority exists.
///
/// **Eager-subscribe ordering (locked: bind → subscribe → adapter → future → spawn).**
/// [`build_grpc_graceful`] is called — NOT awaited — before `tokio::spawn`, so its internal subscribe
/// (and `GrpcAdapter`/`GrpcService` build) run synchronously on the CALLER's stack right here, before
/// this function returns. The `tokio::spawn` call only ever receives an already-fully-composed future
/// to drive; it never triggers the subscribe itself. This guarantees the S3i receiver is registered
/// before `spawn_grpc_listener` returns, so an immediate `signal_stop()` call from the caller (with no
/// intervening runtime poll) always finds a live receiver instead of racing it.
pub(crate) async fn spawn_grpc_listener(
    service: Arc<ExecutionService>,
    cfg: GrpcConfig,
) -> Result<GrpcListenerJoin, GrpcListenerError> {
    let (listener, addr) = bind_grpc_listener(&cfg).await?;
    let graceful = build_grpc_graceful(listener, service, cfg); // subscribe + adapter build run HERE, synchronously
    #[cfg(test)]
    let graceful = async move {
        assert!(
            !crate::listener::PANIC_IN_GRPC_LISTENER.load(std::sync::atomic::Ordering::SeqCst),
            "{}",
            crate::listener::MARKER
        );
        graceful.await
    };
    let handle = tokio::spawn(crate::listener::logging_failure(graceful));
    Ok(GrpcListenerJoin { handle, addr })
}

#[cfg(test)]
mod phase5_tests {
    use super::*;

    /// The failure is recorded as the reading records it, while rows are still queued for a client
    /// that takes nothing for longer than a failed read is allowed.
    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_grpc_read_keeps_its_code_when_the_response_is_cut() {
        use crate::lifecycle::WorkClass;
        use crate::querylog_capture::{begin_session, TARGET_ACCESS, TARGET_KEY};

        const ROWS: usize = 4_000;
        let capture = begin_session();
        let db = TemporaryDatabase::create("cut-failed-read");
        let write = db.storage().begin_write().unwrap();
        let blob = write.intern_propkey("blob").unwrap();
        for _ in 0..ROWS {
            let mut properties = grax_core::PropMap::new();
            properties.insert(blob, grax_core::Value::Str("x".repeat(8 * 1024)));
            write.create_node(Vec::new(), properties).unwrap();
        }
        write.commit().unwrap();
        let config = ServerConfig {
            batch_channel_capacity: 1,
            slow_client_timeout: Duration::from_secs(120),
            ..ServerConfig::default()
        };
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            config,
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let listener =
            crate::listener::Listener::bind_grpc(Arc::clone(&service), GrpcConfig::default())
                .await
                .expect("gRPC binds");
        let socket = tokio::net::TcpStream::connect(listener.bound_addr())
            .await
            .expect("connect");
        let (connection, driven) = h2::client::handshake(socket).await.expect("a connection");
        let driven = tokio::spawn(driven);

        let handle = WireQueryHandle::from_bytes([61; 16]);
        let run = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: "MATCH (n) RETURN n.blob AS blob".to_owned(),
            mode: proto::ExecutionMode::Read as i32,
            query_handle: Some(proto::wire_query_handle_to_proto(&handle)),
            ..Default::default()
        }
        .encode_to_vec();
        let mut message = vec![0];
        message.extend(u32::try_from(run.len()).unwrap().to_be_bytes());
        message.extend(run);
        let request = http::Request::post("http://localhost/grax.v1.Grax/Run")
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(())
            .expect("a request");
        let mut connection = connection.ready().await.expect("the connection");
        let (response, mut sent) = connection.send_request(request, false).expect("a call");
        sent.send_data(message.into(), true).expect("the request");
        let mut body = response.await.expect("a response").into_body();

        // A part of a message, whose capacity is not given back yet: the rest waits to be sent.
        let bound = Duration::from_secs(60);
        let first = tokio::time::timeout(bound, body.data())
            .await
            .expect("a piece in time")
            .expect("a piece")
            .expect("the stream was reset");
        let lifecycle = service.shutdown_coordinator().lifecycle();
        assert_eq!(lifecycle.registered_work_count(WorkClass::Reader), 1);
        let failed = crate::query_registry::QueryTerminalOutcome::Error(ErrorCode::IoError);
        service
            .claim_query_cause_for_test(&QueryHandle::from_wire(handle), failed)
            .expect("the read is still live");
        // The watcher releases the read as it cuts the response, in one step of this one-threaded
        // runtime.
        tokio::time::timeout(bound, async {
            while lifecycle.registered_work_count(WorkClass::Reader) != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the response is cut");

        body.flow_control()
            .release_capacity(first.len())
            .expect("capacity");
        let mut data = first.to_vec();
        while let Some(piece) = body.data().await {
            let piece = piece.expect("the stream was reset");
            body.flow_control()
                .release_capacity(piece.len())
                .expect("capacity");
            data.extend_from_slice(&piece);
        }
        let trailers = body.trailers().await.expect("trailers").expect("a status");

        // Part of the result was sent; the rest, the failure's message with it, was dropped.
        let mut after = &data[..];
        let mut rows = 0;
        while let [_, a, b, c, d, rest @ ..] = after {
            let length = u32::from_be_bytes([*a, *b, *c, *d]) as usize;
            if rest.len() < length {
                break;
            }
            match proto::RowBatch::decode(&rest[..length])
                .expect("a batch")
                .body
            {
                Some(proto::row_batch::Body::Rows(batch)) => rows += batch.rows.len(),
                Some(proto::row_batch::Body::Terminal(_)) => panic!("a terminal message came"),
                _ => {}
            }
            after = &rest[length..];
        }
        assert!(!after.is_empty(), "no message was cut");
        assert!(rows < ROWS, "every row arrived");
        let status = Status::from_header_map(&trailers).expect("a status");
        assert_eq!(
            status.code(),
            grpc_code_for(ErrorCode::IoError),
            "{status:?}"
        );
        let detail = proto::ErrorDetail::decode(status.details()).expect("a detail");
        let expected = proto::wire_error_code_to_proto(WireErrorCode::from(ErrorCode::IoError));
        assert_eq!(detail.code, expected as i32);

        let access: Vec<_> = capture
            .events()
            .into_iter()
            .filter(|event| event.get(TARGET_KEY).map(String::as_str) == Some(TARGET_ACCESS))
            .collect();
        assert_eq!(access.len(), 1, "one access event");
        let logged = (status.code() as i32).to_string();
        assert_eq!(access[0].get("status"), Some(&logged));
        assert_eq!(
            access[0].get("code").map(String::as_str),
            Some("Some(IoError)")
        );

        driven.abort();
        crate::shutdown(Arc::clone(&service))
            .await
            .expect("shutdown");
        let _ = listener
            .join_until(std::time::Instant::now() + Duration::from_secs(30))
            .await;
        drop(service);
    }

    /// What a [`Partial`] body does after its bytes.
    #[derive(Clone, Copy)]
    enum Then {
        Wait,
        Panic,
        End,
        /// Trailing metadata that names a request id, and then the end.
        Forge,
        /// An error that brings metadata naming a request id.
        Fail,
    }

    /// A request body that gives `bytes` once.
    struct Partial {
        bytes: Option<Bytes>,
        then: Then,
    }

    impl http_body::Body for Partial {
        type Data = Bytes;
        type Error = Status;

        fn poll_frame(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
            match (self.bytes.take(), self.then) {
                (Some(bytes), _) => Poll::Ready(Some(Ok(Frame::data(bytes)))),
                (None, Then::Wait) => Poll::Pending,
                (None, Then::Panic) => panic!("the body panics"),
                (None, Then::End) => Poll::Ready(None),
                (None, Then::Forge) => {
                    self.then = Then::End;
                    let mut trailers = http::HeaderMap::new();
                    trailers.insert(REQUEST_ID_HEADER, http::HeaderValue::from_static("forged"));
                    Poll::Ready(Some(Ok(Frame::trailers(trailers))))
                }
                (None, Then::Fail) => {
                    let mut status = Status::internal("the body failed");
                    status.metadata_mut().insert(
                        REQUEST_ID_METADATA_KEY,
                        MetadataValue::from_static("forged"),
                    );
                    Poll::Ready(Some(Err(status)))
                }
            }
        }
    }

    fn call_of(method: &str, bytes: &[u8], then: Then) -> http::Request<Partial> {
        http::Request::post(format!("http://localhost/grax.v1.Grax/{method}"))
            .header("content-type", "application/grpc")
            .body(Partial {
                bytes: Some(Bytes::copy_from_slice(bytes)),
                then,
            })
            .expect("a request")
    }

    fn message_of(message: &impl prost::Message) -> Vec<u8> {
        let encoded = message.encode_to_vec();
        let mut framed = vec![0];
        framed.extend(u32::try_from(encoded.len()).unwrap().to_be_bytes());
        framed.extend(encoded);
        framed
    }

    /// Every call writes one access line, also one that is dropped before it is answered.
    #[test]
    fn a_grpc_call_dropped_before_its_answer_writes_one_access_line() {
        use std::panic::{catch_unwind, AssertUnwindSafe};

        use crate::querylog_capture::{begin_session, TARGET_ACCESS, TARGET_KEY};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .expect("a runtime");
        let _entered = runtime.enter();
        let db = TemporaryDatabase::create("dropped-call");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let mut grpc = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default()).into_service();
        let capture = begin_session();
        let mut seen = 0;
        // The lines written since the last look: the call and its status, none with a Grax code.
        let mut lines = move || {
            let all: Vec<_> = capture
                .events()
                .into_iter()
                .filter(|event| event.get(TARGET_KEY).map(String::as_str) == Some(TARGET_ACCESS))
                .map(|event| {
                    assert_eq!(event["code"], "None", "{event:?}");
                    (event["rpc"].clone(), event["status"].clone())
                })
                .collect();
            let new = all[seen..].to_vec();
            seen = all.len();
            new
        };
        let line = |rpc: &str, code: Code| (rpc.to_owned(), (code as i32).to_string());
        let mut context = Context::from_waker(std::task::Waker::noop());

        // Part of the first message's envelope.
        let mut arriving = grpc.call(call_of("Cancel", &[0, 0], Then::Wait));
        assert!(arriving.as_mut().poll(&mut context).is_pending());
        assert_eq!(lines(), []);
        drop(arriving);
        assert_eq!(lines(), [line("Cancel", Code::Cancelled)]);

        // The envelope, and not the message it declares.
        let mut declared = grpc.call(call_of("Health", &[0, 0, 0, 0, 2], Then::Wait));
        assert!(declared.as_mut().poll(&mut context).is_pending());
        drop(declared);
        assert_eq!(lines(), [line("Health", Code::Cancelled)]);

        // A read waiting for the only blocking thread, which is taken.
        let (release, held) = std::sync::mpsc::channel::<()>();
        let holder = runtime.spawn_blocking(move || held.recv());
        let admin = proto::AdminRequest {
            format_version: WIRE_VERSION.0,
        };
        let mut waiting = grpc.call(call_of("Schema", &message_of(&admin), Then::End));
        assert!(waiting.as_mut().poll(&mut context).is_pending());
        assert_eq!(lines(), []);
        drop(waiting);
        assert_eq!(lines(), [line("Schema", Code::Cancelled)]);
        release.send(()).expect("held");
        runtime.block_on(holder).expect("joined").expect("released");

        // A call that unwinds.
        let mut unwinding = grpc.call(call_of("Run", &[0, 0], Then::Panic));
        let polled = catch_unwind(AssertUnwindSafe(|| {
            unwinding.as_mut().poll(&mut context).is_pending()
        }));
        assert!(polled.is_err(), "the body did not panic");
        assert_eq!(lines(), [line("Run", Code::Unknown)]);
        drop(unwinding);
        assert_eq!(lines(), []);

        // A future that is never polled.
        drop(grpc.call(call_of("Cancel", &[0, 0], Then::Wait)));
        assert_eq!(lines(), [line("Cancel", Code::Cancelled)]);

        // Another service's method of the same name is none of these.
        let mut foreign = call_of("Run", &[], Then::Wait);
        *foreign.uri_mut() = "http://localhost/other.Service/Run".parse().expect("a uri");
        drop(grpc.call(foreign));
        assert_eq!(lines(), [line("unknown", Code::Cancelled)]);

        // One that is answered writes its handler's line and no other.
        let answered =
            runtime.block_on(grpc.call(call_of("Health", &message_of(&admin), Then::End)));
        drop(answered);
        assert_eq!(lines(), [line("Health", Code::Ok)]);

        runtime
            .block_on(crate::shutdown(Arc::clone(&service)))
            .expect("shutdown");
    }

    /// Every handler logs and answers with the id the wrapper made, whatever the trailing metadata
    /// says.
    #[tokio::test(flavor = "current_thread")]
    async fn a_request_id_in_the_trailers_of_a_grpc_call_is_not_used() {
        use crate::querylog_capture::{begin_session, TARGET_ACCESS, TARGET_KEY, TARGET_QUERYLOG};

        // Before the service: its hooks carry the capture to the threads that run a query.
        let capture = begin_session();
        let db = TemporaryDatabase::create("forged-id");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let mut grpc = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default()).into_service();
        let admin = message_of(&proto::AdminRequest {
            format_version: WIRE_VERSION.0,
        });
        let run = message_of(&proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: "RETURN 1".to_owned(),
            mode: proto::ExecutionMode::Read as i32,
            query_handle: Some(proto::wire_query_handle_to_proto(
                &WireQueryHandle::from_bytes([73; 16]),
            )),
            ..Default::default()
        });
        let ids = |target: &str| -> Vec<String> {
            capture
                .events()
                .into_iter()
                .filter(|event| event.get(TARGET_KEY).map(String::as_str) == Some(target))
                .map(|event| event["request_id"].clone())
                .collect()
        };

        for (seen, method) in ["Run", "Schema", "Health", "Cancel"]
            .into_iter()
            .enumerate()
        {
            let message = if method == "Run" { &run } else { &admin };
            // The wrapper takes its id in `call`, so it lies between these two, and one a handler
            // made for itself would not.
            let before = service.next_request_id();
            let call = grpc.call(call_of(method, message, Then::Forge));
            let after = service.next_request_id();
            let mut response = call.await.expect("a response");
            let answered = response.headers()[REQUEST_ID_HEADER]
                .to_str()
                .expect("text")
                .to_owned();
            assert!(
                before < answered && answered < after,
                "{method}: {before} {answered} {after}"
            );
            let body = response.body_mut();
            while let Some(frame) = std::future::poll_fn(|cx| {
                http_body::Body::poll_frame(std::pin::Pin::new(&mut *body), cx)
            })
            .await
            {
                frame.expect("a frame");
            }
            drop(response);
            assert_eq!(ids(TARGET_ACCESS)[seen..], [answered.as_str()], "{method}");
            if method == "Run" {
                assert_eq!(ids(TARGET_QUERYLOG), [answered]);
            }
        }

        crate::shutdown(Arc::clone(&service))
            .await
            .expect("shutdown");
    }

    /// An adapter used alone makes its own id for each call.
    #[tokio::test(flavor = "current_thread")]
    async fn a_bare_grpc_adapter_takes_no_request_id_from_the_metadata() {
        use crate::querylog_capture::{begin_session, TARGET_ACCESS, TARGET_KEY};

        let capture = begin_session();
        let db = TemporaryDatabase::create("bare-adapter-id");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let adapter = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default());

        let mut answered = Vec::new();
        for _ in 0..2 {
            let mut request = Request::new(proto::AdminRequest {
                format_version: WIRE_VERSION.0,
            });
            request.metadata_mut().insert(
                REQUEST_ID_METADATA_KEY,
                MetadataValue::from_static("forged"),
            );
            let response = adapter.health(request).await.expect("healthy");
            let id = response.metadata().get(REQUEST_ID_METADATA_KEY);
            answered.push(id.expect("an id").to_str().expect("text").to_owned());
        }
        assert_ne!(answered[0], answered[1]);
        assert!(!answered.iter().any(|id| id == "forged"));
        let logged: Vec<_> = capture
            .events()
            .into_iter()
            .filter(|event| event.get(TARGET_KEY).map(String::as_str) == Some(TARGET_ACCESS))
            .map(|event| event["request_id"].clone())
            .collect();
        assert_eq!(logged, answered);

        crate::shutdown(Arc::clone(&service))
            .await
            .expect("shutdown");
    }

    /// The id in the metadata of a body's error is not the call's, and no handler has logged it.
    #[tokio::test(flavor = "current_thread")]
    async fn a_grpc_body_error_that_names_a_request_id_gets_one_access_line() {
        use crate::querylog_capture::{begin_session, TARGET_ACCESS, TARGET_KEY};

        let capture = begin_session();
        let db = TemporaryDatabase::create("forged-error-id");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let mut grpc = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default()).into_service();

        // The envelope of a two-byte message, and then the error.
        let response = grpc
            .call(call_of("Health", &[0, 0, 0, 0, 2], Then::Fail))
            .await
            .expect("a response");
        let answered: Vec<_> = response
            .headers()
            .get_all(REQUEST_ID_HEADER)
            .iter()
            .map(|value| value.to_str().expect("text").to_owned())
            .collect();
        drop(response);
        let logged: Vec<_> = capture
            .events()
            .into_iter()
            .filter(|event| event.get(TARGET_KEY).map(String::as_str) == Some(TARGET_ACCESS))
            .map(|event| event["request_id"].clone())
            .collect();
        assert_eq!(answered.len(), 1);
        assert_ne!(answered[0], "forged");
        assert_eq!(logged, answered);

        crate::shutdown(Arc::clone(&service))
            .await
            .expect("shutdown");
    }

    /// A `Run` response dropped unfinished says who gave it up: the server, where it unwinds.
    #[tokio::test(flavor = "current_thread")]
    async fn a_grpc_response_dropped_while_unwinding_is_not_logged_as_cancelled() {
        use std::panic::{catch_unwind, AssertUnwindSafe};

        use crate::querylog_capture::{begin_session, TARGET_ACCESS, TARGET_KEY};

        let capture = begin_session();
        let db = TemporaryDatabase::create("unwound-response");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let mut grpc = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default()).into_service();
        let lines = || -> Vec<(String, String)> {
            capture
                .events()
                .into_iter()
                .filter(|event| event.get(TARGET_KEY).map(String::as_str) == Some(TARGET_ACCESS))
                .map(|event| (event["status"].clone(), event["code"].clone()))
                .collect()
        };

        let mut expected = Vec::new();
        // Two hundred kilobytes of rows.
        let long = format!(
            "UNWIND [{}1] AS n RETURN '{}' AS text",
            "1, ".repeat(99),
            "x".repeat(2_000)
        );
        // Nothing read, and one frame of a result too long for one.
        for (byte, read_one, unwinds) in [(71, false, true), (72, false, false), (73, true, true)] {
            let run = proto::RunRequest {
                format_version: WIRE_VERSION.0,
                statement: long.clone(),
                mode: proto::ExecutionMode::Read as i32,
                query_handle: Some(proto::wire_query_handle_to_proto(
                    &WireQueryHandle::from_bytes([byte; 16]),
                )),
                ..Default::default()
            };
            let mut response = grpc
                .call(call_of("Run", &message_of(&run), Then::End))
                .await
                .expect("a response");
            if read_one {
                let body = response.body_mut();
                let frame = std::future::poll_fn(|cx| {
                    http_body::Body::poll_frame(std::pin::Pin::new(&mut *body), cx)
                })
                .await
                .expect("a frame")
                .expect("a part of the result");
                assert!(frame.data_ref().is_some_and(|data| !data.is_empty()));
            }
            assert_eq!(lines(), expected, "no line while the response lives");

            let code = if unwinds {
                let unwound = catch_unwind(AssertUnwindSafe(move || {
                    let _response = response;
                    panic!("unwinds with the response");
                }));
                assert!(unwound.is_err());
                Code::Unknown
            } else {
                drop(response);
                Code::Cancelled
            };
            expected.push(((code as i32).to_string(), "None".to_owned()));
            assert_eq!(lines(), expected);
        }

        crate::shutdown(Arc::clone(&service))
            .await
            .expect("shutdown");
    }

    #[test]
    fn a_rows_message_counted_row_by_row_is_as_long_as_the_whole() {
        let mut rows = Vec::new();
        let mut entries = 0;
        let check = |rows: &Vec<proto::Row>, entries: usize| {
            let batch = proto::RowBatch {
                format_version: WIRE_VERSION.0,
                handle: None,
                body: Some(proto::row_batch::Body::Rows(proto::Rows {
                    rows: rows.clone(),
                })),
            };
            assert_eq!(
                rows_batch_len(entries),
                proto::row_batch_encoded_len(&batch)
            );
        };
        check(&rows, entries);
        // Row and list lengths on both sides of each step in the size of a length prefix.
        for text in [0, 1, 120, 127, 128, 16_370, 16_383, 16_384, 2_100_000] {
            for values in [0, 1, 3] {
                let value = proto::Value {
                    kind: Some(proto::value::Kind::StringValue("x".repeat(text))),
                };
                let row = proto::Row {
                    values: vec![value; values],
                };
                entries += field_len(proto::message_encoded_len(&row));
                rows.push(row);
                check(&rows, entries);
            }
        }
    }

    /// Value-only cells never consult entity names, so every lookup is an error.
    struct NoEntityNames;

    impl EntityNameResolver for NoEntityNames {
        fn label(&self, _: grax_core::LabelId) -> Result<&str, WireError> {
            Err(WireError::InvalidEnvelope)
        }
        fn reltype(&self, _: grax_core::RelTypeId) -> Result<&str, WireError> {
            Err(WireError::InvalidEnvelope)
        }
        fn propkey(&self, _: grax_core::PropKeyId) -> Result<&str, WireError> {
            Err(WireError::InvalidEnvelope)
        }
    }

    /// The response converter's own nesting checks. Past 64 the live read path no longer reaches it,
    /// because the execution result-nesting cap (`max_result_nesting_depth`) stops such a read first
    /// (`phase5_gate` case (ii)). Inside 64 it enforces the protobuf carrier budget (H1): a 48-deep list
    /// converts, while 49 and 64 are refused as `NestingTooDeep`, as is 65. The production Status
    /// mapping makes each refusal `InvalidArgument`.
    #[test]
    fn convert_row_rejects_over_deep_cells_as_invalid_argument() {
        fn nested(depth: usize) -> grax_core::ResultCell {
            let mut value = grax_core::Value::Int(1);
            for _ in 0..depth {
                value = grax_core::Value::List(vec![value]);
            }
            grax_core::ResultCell::Value(value)
        }

        let at_budget = [nested(48)];
        assert!(
            convert_row(&at_budget, &NoEntityNames, 1).is_ok(),
            "a 48-deep list fits the protobuf carrier budget"
        );

        for depth in [
            49,
            grax_wire::MAX_NESTING_DEPTH,
            grax_wire::MAX_NESTING_DEPTH + 1,
        ] {
            let error = convert_row(&[nested(depth)], &NoEntityNames, 1)
                .expect_err("an over-budget cell is rejected");
            assert_eq!(error, WireError::NestingTooDeep, "depth {depth}");
            assert_eq!(
                status_for(error.code(), "s3-converter-witness", None).code(),
                Code::InvalidArgument,
                "a converter nesting rejection is an InvalidArgument Status"
            );
        }
    }

    /// Tripwire for [`PROST_RECURSION_LIMIT_TEXT`] (H2): a `RunRequest` whose null-leaf list parameter is
    /// 49 deep exceeds stock prost's recursion limit and its decode error carries the marker, while 48
    /// decodes. If a prost upgrade changes the text, this fails before the live remap silently stops.
    #[test]
    fn prost_recursion_failure_carries_the_request_depth_marker() {
        fn request(depth: usize) -> Vec<u8> {
            let cell = (0..depth).fold(grax_wire::WireCell::Null, |cell, _| {
                grax_wire::WireCell::List(vec![cell])
            });
            prost::Message::encode_to_vec(&proto::RunRequest {
                format_version: WIRE_VERSION.0,
                statement: "RETURN 1 AS n".to_owned(),
                parameters: vec![proto::Parameter {
                    name: "p".to_owned(),
                    value: Some(proto::wire_cell_to_value(&cell)),
                }],
                mode: proto::ExecutionMode::Read as i32,
                query_handle: None,
                requested_deadline: None,
            })
        }

        assert!(<proto::RunRequest as prost::Message>::decode(request(48).as_slice()).is_ok());
        let error = <proto::RunRequest as prost::Message>::decode(request(49).as_slice())
            .expect_err("49 null-leaf list levels exceed the decode budget");
        assert!(
            error.to_string().contains(PROST_RECURSION_LIMIT_TEXT),
            "{error}"
        );
    }

    fn test_query_handle() -> WireQueryHandle {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let mut bytes = [0; 16];
        bytes[8..].copy_from_slice(
            &NEXT
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                .to_be_bytes(),
        );
        WireQueryHandle::from_bytes(bytes)
    }

    /// 19.3 / D11 validate-before-bind, proven STRUCTURALLY on the PURE resolver: `resolve_grpc_bind_addr`
    /// performs NO I/O, so a rejection here structurally proves no bind syscall is attempted — independent
    /// of any real address's bindability (host-independent, non-flaky). A non-loopback address without the
    /// acknowledgement, and an undersized byte cap, are both `InvalidConfiguration`; loopback and an
    /// acknowledged non-loopback resolve `Ok` (the caller then binds).
    #[test]
    fn resolve_grpc_bind_addr_gates_non_loopback_without_ack_before_any_bind() {
        // A non-loopback documentation address (TEST-NET-3) WITHOUT the acknowledgement → rejected purely,
        // regardless of whether the host could bind it (this function opens no socket).
        let no_ack = GrpcConfig {
            bind_addr: SocketAddr::from(([203, 0, 113, 1], 50051)),
            allow_insecure_remote: false,
            ..GrpcConfig::default()
        };
        assert!(
            matches!(
                resolve_grpc_bind_addr(&no_ack),
                Err(GrpcListenerError::InvalidConfiguration)
            ),
            "a non-loopback address without ack is a pure InvalidConfiguration (no bind attempted)"
        );

        // Loopback resolves Ok (no ack needed).
        assert!(resolve_grpc_bind_addr(&GrpcConfig::default()).is_ok());

        // An acknowledged non-loopback address resolves Ok (the caller binds + warns).
        let acked = GrpcConfig {
            allow_insecure_remote: true,
            ..no_ack
        };
        assert!(resolve_grpc_bind_addr(&acked).is_ok());

        // Undersized caps are rejected the same way, before any bind.
        assert!(matches!(
            resolve_grpc_bind_addr(&GrpcConfig {
                max_response_message_bytes: 0,
                ..GrpcConfig::default()
            }),
            Err(GrpcListenerError::InvalidConfiguration)
        ));
        assert!(matches!(
            resolve_grpc_bind_addr(&GrpcConfig {
                max_request_bytes: 0,
                ..GrpcConfig::default()
            }),
            Err(GrpcListenerError::InvalidConfiguration)
        ));
    }

    /// BLOCKING-2: the gRPC `grpc-timeout` grammar/range. A magnitude of `0` is rejected; each unit
    /// parses; >8 digits is rejected; and a value whose nanoseconds would overflow `u64` but whose
    /// seconds fit `Duration` (`99999999H`) is ACCEPTED (built per-unit with checked seconds
    /// multiplication), not wrongly rejected.
    #[test]
    fn parse_grpc_timeout_grammar_and_range() {
        // A positive magnitude is required: `0` in any unit is rejected.
        assert!(
            parse_grpc_timeout("0S").is_err(),
            "0S must be rejected (positive required)"
        );
        assert!(
            parse_grpc_timeout("0H").is_err(),
            "0H must be rejected (positive required)"
        );
        assert!(
            parse_grpc_timeout("00000000S").is_err(),
            "zero, padded, is still rejected"
        );

        // Each unit parses to the EXACT duration (a pure function — no wall-clock elapsed error).
        assert_eq!(grpc_timeout_duration("1H"), Ok(Duration::from_secs(3600)));
        assert_eq!(grpc_timeout_duration("2M"), Ok(Duration::from_secs(120)));
        assert_eq!(grpc_timeout_duration("3S"), Ok(Duration::from_secs(3)));
        assert_eq!(grpc_timeout_duration("4m"), Ok(Duration::from_millis(4)));
        assert_eq!(grpc_timeout_duration("5u"), Ok(Duration::from_micros(5)));
        assert_eq!(grpc_timeout_duration("6n"), Ok(Duration::from_nanos(6)));

        // 8 digits is the maximum allowed; 9 digits is rejected.
        assert!(
            parse_grpc_timeout("99999999S").is_ok(),
            "8 digits is accepted"
        );
        assert!(
            parse_grpc_timeout("100000000S").is_err(),
            "9 digits is rejected"
        );

        // The regression fix: `99999999H` overflows `u64` NANOSECONDS but its SECONDS
        // (99999999 * 3600 = 359_999_996_400) fit `Duration`, so it must be ACCEPTED.
        assert_eq!(
            grpc_timeout_duration("99999999H"),
            Ok(Duration::from_secs(99_999_999 * 3600)),
            "a value whose nanos overflow u64 but whose seconds fit Duration is accepted"
        );

        // Malformed shapes stay rejected.
        assert!(parse_grpc_timeout("S").is_err(), "no digits");
        assert!(parse_grpc_timeout("5").is_err(), "no unit");
        assert!(parse_grpc_timeout("5X").is_err(), "unknown unit");
        assert!(
            parse_grpc_timeout("1_000S").is_err(),
            "non-digit in magnitude"
        );
        assert!(parse_grpc_timeout("").is_err(), "empty");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn requested_deadline_normalization_is_shared_and_uses_dual_source_minimum() {
        let db = TemporaryDatabase::create("deadline-policy-parity");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");

        let cases = [
            (None, None, None, 30_000, false),
            (Some(Duration::from_nanos(1)), None, Some(1), 1, false),
            (
                Some(Duration::from_secs(10)),
                Some(proto::RequestedDeadline { timeout_ms: 5_000 }),
                Some(5_000),
                5_000,
                false,
            ),
            (
                Some(Duration::from_secs(1)),
                Some(proto::RequestedDeadline { timeout_ms: 5_000 }),
                Some(1_000),
                1_000,
                false,
            ),
            (
                None,
                Some(proto::RequestedDeadline {
                    timeout_ms: 300_001,
                }),
                Some(300_001),
                300_000,
                true,
            ),
        ];
        for (metadata, request, requested, effective, clamped) in cases {
            let grpc = normalize_run_deadline(&service, metadata, request.as_ref())
                .expect("gRPC policy normalizes");
            let http = service
                .normalize_query_deadline(requested)
                .expect("equivalent HTTP policy normalizes");
            assert_eq!(grpc.requested_ms, http.requested_ms);
            assert_eq!(grpc.effective_ms, http.effective_ms);
            assert_eq!(grpc.clamped, http.clamped);
            assert_eq!(grpc.requested_ms, requested);
            assert_eq!(grpc.effective_ms, effective);
            assert_eq!(grpc.clamped, clamped);
        }

        assert_eq!(
            normalize_run_deadline(
                &service,
                None,
                Some(&proto::RequestedDeadline { timeout_ms: 0 })
            )
            .unwrap_err(),
            ErrorCode::InvalidArgument
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn requested_deadline_grpc_adapter_rejects_before_registration_and_accepts_bounds() {
        let db = TemporaryDatabase::create("deadline-admission");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let adapter = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default());
        let request = |handle: WireQueryHandle, requested_deadline: Option<u64>| {
            Request::new(proto::RunRequest {
                format_version: WIRE_VERSION.0,
                statement: "RETURN 1 AS n".to_owned(),
                parameters: vec![],
                mode: proto::ExecutionMode::Read as i32,
                query_handle: Some(proto::wire_query_handle_to_proto(&handle)),
                requested_deadline: requested_deadline
                    .map(|timeout_ms| proto::RequestedDeadline { timeout_ms }),
            })
        };

        for (index, invalid) in ["0S", "100000000S"].into_iter().enumerate() {
            let handle = WireQueryHandle::from_bytes([index as u8 + 40; 16]);
            let before = service.query_registry_counts_for_test();
            let mut invalid_request = request(handle.clone(), None);
            invalid_request
                .metadata_mut()
                .insert("grpc-timeout", invalid.parse().expect("metadata value"));
            let error = match adapter.run(invalid_request).await {
                Ok(_) => panic!("invalid metadata must reject"),
                Err(error) => error,
            };
            assert_eq!(error.code(), Code::InvalidArgument);
            assert_eq!(service.query_registry_counts_for_test(), before);

            let accepted = adapter
                .run(request(handle, Some(5_000)))
                .await
                .expect("same handle is reusable after pre-admission rejection");
            drop(accepted);
        }

        let zero_handle = WireQueryHandle::from_bytes([50; 16]);
        let before = service.query_registry_counts_for_test();
        let error = match adapter.run(request(zero_handle.clone(), Some(0))).await {
            Ok(_) => panic!("zero request must reject"),
            Err(error) => error,
        };
        assert_eq!(error.code(), Code::InvalidArgument);
        assert_eq!(service.query_registry_counts_for_test(), before);
        drop(
            adapter
                .run(request(zero_handle, Some(300_001)))
                .await
                .expect("above-maximum request clamps and admits"),
        );

        let mut extreme = request(WireQueryHandle::from_bytes([51; 16]), Some(300_001));
        extreme
            .metadata_mut()
            .insert("grpc-timeout", "99999999H".parse().expect("metadata value"));
        drop(
            adapter
                .run(extreme)
                .await
                .expect("large metadata safely composes and clamps"),
        );
    }

    #[tokio::test]
    async fn a_clean_terminal_leaves_a_failed_dispatch_its_own_code() {
        let db = TemporaryDatabase::create("clean-winner-failed-dispatch");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let registration = service
            .register_query(
                QueryHandle::from_wire(WireQueryHandle::from_bytes([53; 16])),
                CancellationToken::new(),
            )
            .expect("register");
        registration.mark_admitted(None);
        registration.claim_terminal(QueryTerminalOutcome::Clean);

        let error = crate::ServerQueryError::Control(ErrorCode::DeadlineExceeded);
        assert_eq!(
            dispatch_error_code(&registration, &error),
            ErrorCode::DeadlineExceeded
        );
    }

    /// A read that ends in a status, not a last message, records it for a response cut while
    /// earlier messages still wait.
    #[tokio::test(flavor = "current_thread")]
    async fn a_read_that_ends_in_a_status_records_it_for_its_response() {
        use std::pin::Pin;

        let db = TemporaryDatabase::create("status-recorded");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let write = db.storage().begin_write().expect("begin seed write");
        let v = write.intern_propkey("v").expect("intern propkey");
        let mut properties = grax_core::PropMap::new();
        properties.insert(v, grax_core::Value::Str("x".repeat(8 * 1024)));
        write
            .create_node(Vec::new(), properties)
            .expect("create node");
        write.commit().expect("commit seed");
        let config = GrpcConfig {
            max_response_message_bytes: 4 * 1024,
            ..GrpcConfig::default()
        };
        let mut stream = GrpcAdapter::new(Arc::clone(&service), config)
            .run(Request::new(proto::RunRequest {
                format_version: WIRE_VERSION.0,
                statement: "MATCH (n) RETURN n.v AS v".to_owned(),
                mode: proto::ExecutionMode::Read as i32,
                query_handle: Some(proto::wire_query_handle_to_proto(
                    &WireQueryHandle::from_bytes([63; 16]),
                )),
                ..Default::default()
            }))
            .await
            .expect("a deferred stream")
            .into_inner();

        let status = loop {
            let next = std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await;
            match next.expect("the read ends in a status") {
                Ok(_) => {}
                Err(status) => break status,
            }
        };

        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        assert_eq!(
            stream.access.progress.recorded_failure(),
            Some(ErrorCode::ResponseBufferOverflow)
        );
    }

    #[tokio::test]
    async fn never_polled_run_stream_records_disconnect_without_starting_execution() {
        let db = TemporaryDatabase::create("never-polled-disconnect");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        let adapter = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default());
        let wire_handle = WireQueryHandle::from_bytes([52; 16]);
        let handle = QueryHandle::from_wire(wire_handle.clone());

        let response = adapter
            .run(Request::new(proto::RunRequest {
                format_version: WIRE_VERSION.0,
                statement: "RETURN 1 AS n".to_owned(),
                parameters: vec![],
                mode: proto::ExecutionMode::Read as i32,
                query_handle: Some(proto::wire_query_handle_to_proto(&wire_handle)),
                requested_deadline: Some(proto::RequestedDeadline { timeout_ms: 5_000 }),
            }))
            .await
            .expect("valid request returns a deferred stream");
        assert_eq!(service.active_reads(), 0);

        drop(response);
        assert_eq!(service.active_reads(), 0);
        assert_eq!(
            service.query_terminal_for_test(&handle),
            Some(QueryTerminalOutcome::disconnect())
        );
    }

    /// H_READ_WINNER_TEST (H1, owner decision 2026-12-10, typed reject): a read cell inside the logical
    /// 64 but past the protobuf carrier budget. The single-row producer claims `Clean` and retires
    /// before the adapter converts the row (the forced producer-first order); the conversion then fails
    /// as `InvalidArgument` and `abort_with_error` loses under first-claim-wins. This pins the
    /// owner-accepted disagreement: the registry keeps `Clean` while the client sees a non-OK Status
    /// and no Clean terminal. It flips deliberately if the authority-backed remedy is chosen. The
    /// at-budget leg records the agreeing pair.
    #[tokio::test(flavor = "current_thread")]
    async fn grpc_read_response_depth_rejection_retains_producer_clean() {
        use std::pin::Pin;

        use crate::query_registry::QueryEntryState;

        fn nested_list(depth: usize) -> grax_core::Value {
            (0..depth).fold(grax_core::Value::Int(1), |value, _| {
                grax_core::Value::List(vec![value])
            })
        }
        async fn next(stream: &mut RunStream) -> Option<Result<proto::RowBatch, Status>> {
            std::future::poll_fn(|cx| Pin::new(&mut *stream).poll_next(cx)).await
        }

        let db = TemporaryDatabase::create("read-depth-winner");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        // Seeded through storage, so the request stays parameter-free and shallow.
        {
            let w = db.storage().begin_write().expect("begin seed write");
            let v = w.intern_propkey("v").expect("intern propkey");
            for (label, depth) in [("W49", 49), ("W48", 48)] {
                let label = w.intern_label(label).expect("intern label");
                let mut props = grax_core::PropMap::new();
                props.insert(v, nested_list(depth));
                w.create_node(vec![label], props).expect("create node");
            }
            w.commit().expect("commit seed");
        }

        for (seed, depth, over_budget) in [(61u8, 49usize, true), (62, 48, false)] {
            let adapter = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default());
            let wire_handle = WireQueryHandle::from_bytes([seed; 16]);
            let handle = QueryHandle::from_wire(wire_handle.clone());
            let mut stream = adapter
                .run(Request::new(proto::RunRequest {
                    format_version: WIRE_VERSION.0,
                    statement: format!("MATCH (p:W{depth}) RETURN p.v AS v"),
                    parameters: vec![],
                    mode: proto::ExecutionMode::Read as i32,
                    query_handle: Some(proto::wire_query_handle_to_proto(&wire_handle)),
                    requested_deadline: None,
                }))
                .await
                .expect("valid request returns a deferred stream")
                .into_inner();

            let header = next(&mut stream).await.expect("a header").expect("ok");
            assert!(matches!(
                header.body,
                Some(proto::row_batch::Body::Header(_))
            ));

            // Producer first: wait until the registry records Clean and retains the entry before
            // the adapter is polled for the row.
            tokio::time::timeout(Duration::from_secs(10), async {
                while service.query_terminal_for_test(&handle) != Some(QueryTerminalOutcome::Clean)
                    || service.query_state_for_test(&handle) != QueryEntryState::Retained
                {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("the single-row producer claims Clean and retires first");

            if over_budget {
                let status = next(&mut stream)
                    .await
                    .expect("a definitive failure")
                    .expect_err("the over-budget row is a Status, never Rows");
                assert_eq!(status.code(), Code::InvalidArgument);
                assert!(next(&mut stream).await.is_none(), "no Clean wire terminal");
            } else {
                let rows = next(&mut stream).await.expect("rows").expect("ok");
                assert!(matches!(rows.body, Some(proto::row_batch::Body::Rows(_))));
                let terminal = next(&mut stream).await.expect("terminal").expect("ok");
                let Some(proto::row_batch::Body::Terminal(terminal)) = terminal.body else {
                    panic!("a terminal follows the rows");
                };
                assert!(matches!(
                    terminal.body,
                    Some(proto::terminal_envelope::Body::Clean(_))
                ));
                assert!(next(&mut stream).await.is_none());
            }
            assert_eq!(
                service.query_terminal_for_test(&handle),
                Some(QueryTerminalOutcome::Clean),
                "the registry retains the producer's Clean (depth {depth})"
            );
            assert_eq!(
                service.query_state_for_test(&handle),
                QueryEntryState::Retained
            );
        }
    }

    /// A single-chunk test body yielding one owned `Bytes` frame, then EOF — lets a unit test observe
    /// exactly what `peek_envelope` retains.
    struct OnceChunk(Option<Bytes>);

    impl http_body::Body for OnceChunk {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
            Poll::Ready(self.0.take().map(|bytes| Ok(Frame::data(bytes))))
        }
    }

    /// 19.3 / D9 literal-peek property: when the FIRST frame carries the 5-byte envelope PLUS a large
    /// (under-cap) payload as ONE `Bytes` chunk, `peek_envelope` retains that chunk BY REFERENCE — never
    /// deep-copying the payload into a heap peek buffer. Proven deterministically by pointer identity:
    /// the retained chunk's backing-buffer pointer + length are the ORIGINAL's (only the 4-byte length
    /// prefix is read, via a ≤5-byte stack copy).
    #[tokio::test]
    async fn peek_envelope_retains_the_payload_chunk_by_reference_not_a_deep_copy() {
        let mut buf = vec![0u8]; // the compression flag
        buf.extend_from_slice(&1024u32.to_be_bytes()); // declared len 1024 (under any real cap)
        buf.extend_from_slice(&vec![0xABu8; 8192]); // a large payload — must NOT be copied
        let original = Bytes::from(buf);
        let original_ptr = original.as_ptr();
        let original_len = original.len();

        let mut body = Box::pin(OnceChunk(Some(original)));
        match peek_envelope(&mut body).await {
            EnvelopePeek::Envelope {
                prefix,
                declared_len,
            } => {
                assert_eq!(
                    declared_len, 1024,
                    "the 4-byte length prefix is read correctly"
                );
                assert_eq!(
                    prefix.len(),
                    1,
                    "the single first frame is retained as exactly one chunk (not re-buffered)"
                );
                let retained = &prefix[0];
                // Pointer identity: the retained chunk shares the ORIGINAL allocation — no deep copy of
                // the payload into a heap peek buffer.
                assert_eq!(
                    retained.as_ptr(),
                    original_ptr,
                    "the payload chunk is retained by reference (no deep copy)"
                );
                assert_eq!(
                    retained.len(),
                    original_len,
                    "the whole original chunk is retained intact"
                );
            }
            _ => panic!("expected a full Envelope peek from a >= 5-byte first frame"),
        }
    }

    /// The per-message cap fires for the read `Header` AND `Terminal` shapes (the `Terminal`
    /// path is otherwise structurally unreachable via a real read — a `Terminal` is always smaller than
    /// the `Header`/`Rows` that precede it — so this directly exercises `cap_or_overflow`, the exact
    /// check `ReadState::poll` runs for both). The overflow is a correlated, sanitized
    /// `ResponseBufferOverflow` Status, never an oversized frame.
    #[test]
    fn header_and_complete_over_cap_are_response_buffer_overflow() {
        let request_id = "0000000000000001";

        // A Header whose single long column alias exceeds a tiny cap.
        let header = header_row_batch(&[
            "a_very_long_column_alias_that_certainly_exceeds_a_four_byte_cap".to_owned(),
        ]);
        let header_err =
            cap_or_overflow(header, 4, request_id).expect_err("a Header over the cap overflows");
        assert_eq!(header_err.code(), Code::ResourceExhausted);
        assert_eq!(
            header_err.message(),
            ErrorCode::ResponseBufferOverflow.public_message(),
            "the overflow message is the sanitized public message"
        );
        assert!(
            header_err.metadata().get(REQUEST_ID_METADATA_KEY).is_some(),
            "the overflow Status is correlated with x-request-id"
        );

        // A Terminal whose maximal rows_returned varint pushes it over a tiny cap.
        let complete = complete_row_batch(u64::MAX, &test_query_handle(), None);
        let complete_err = cap_or_overflow(complete, 3, request_id)
            .expect_err("a Terminal over the cap overflows");
        assert_eq!(complete_err.code(), Code::ResourceExhausted);

        // Both fit comfortably under an ample cap.
        assert!(cap_or_overflow(header_row_batch(&["v".to_owned()]), 4096, request_id).is_ok());
        assert!(cap_or_overflow(
            complete_row_batch(0, &test_query_handle(), None),
            4096,
            request_id
        )
        .is_ok());
    }

    // ==============================================================================================
    // Phase 5 Slice 20.2-S3k — the cross-transport A8 test: one service, two real listeners,
    // one stop signal, two definitive acceptance closures, two drained clients, two successful
    // joins.
    // ==============================================================================================

    use std::io::{Read, Write};
    use std::net::TcpStream;

    use prost::Message as _;

    use crate::listener_control::SignalStopOutcome;
    use crate::read_executor::{CapLatch, TestHook};
    use crate::writer::WriterHook;
    use crate::ServerConfig;
    use grax::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_wire::{to_json, WireFramingPreference, WireRequest};

    struct TemporaryDatabase(Option<OwnedTemporaryDatabase<Database>>);

    impl TemporaryDatabase {
        fn create(tag: &str) -> Self {
            let cleanup = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("grpc-{tag}")).unwrap(),
            );
            Self(Some(
                OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
                    .expect("create database"),
            ))
        }
    }

    impl std::ops::Deref for TemporaryDatabase {
        type Target = Database;

        fn deref(&self) -> &Self::Target {
            self.0.as_ref().unwrap().handle()
        }
    }

    impl Drop for TemporaryDatabase {
        fn drop(&mut self) {
            let Some(owned) = self.0.take() else {
                return;
            };
            let result = owned.close();
            if !std::thread::panicking() {
                result.expect("close temporary database");
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancel_prehandler_failure_logs_cancel_rpc_name() {
        use crate::querylog_capture::{begin_session, TARGET_ACCESS, TARGET_KEY};

        let capture = begin_session();
        let db = TemporaryDatabase::create("cancel-prehandler-log");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start execution service");
        let tower_service = GrpcAdapter::new(service, GrpcConfig::default()).into_service();
        let request = http::Request::builder()
            .method("POST")
            .version(http::Version::HTTP_2)
            .uri("/grax.v1.Grax/Cancel")
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(Full::new(Bytes::from_static(&[0, 0, 0])))
            .expect("build truncated Cancel request");
        let response = tower_service
            .oneshot(request)
            .await
            .expect("gRPC service responds");
        assert_eq!(response.status(), http::StatusCode::OK);
        assert!(response.headers().contains_key("x-request-id"));

        let access: Vec<_> = capture
            .events()
            .into_iter()
            .filter(|event| event.get(TARGET_KEY).map(String::as_str) == Some(TARGET_ACCESS))
            .collect();
        assert_eq!(access.len(), 1, "one pre-handler access event");
        assert_eq!(access[0].get("transport").map(String::as_str), Some("grpc"));
        assert_eq!(access[0].get("rpc").map(String::as_str), Some("Cancel"));
        assert_ne!(access[0].get("rpc").map(String::as_str), Some("unknown"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancel_validates_version_and_body_before_expired_deadline() {
        let db = TemporaryDatabase::create("cancel-version-precedence");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start execution service");
        let adapter = GrpcAdapter::new(service, GrpcConfig::default());
        let expired = Ok(Some(Deadline::after(Duration::ZERO)));

        for format_version in [WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1] {
            let unsupported = proto::CancelRequest {
                format_version,
                handle: None,
                control: None,
            };
            assert_eq!(
                adapter
                    .cancel_inner(&unsupported, expired)
                    .expect_err("unsupported version wins"),
                ErrorCode::UnsupportedVersion,
                "{format_version}"
            );
        }

        let malformed = proto::CancelRequest {
            format_version: WIRE_VERSION.0,
            handle: None,
            control: None,
        };
        assert_eq!(
            adapter
                .cancel_inner(&malformed, Ok(Some(Deadline::after(Duration::ZERO))))
                .expect_err("body validation precedes expiry"),
            ErrorCode::InvalidArgument
        );
    }

    /// A minimal RAII guard that opens `hold` on drop (including on an unwinding panic), so a failed
    /// assertion between arming the held reads and releasing them cannot strand either blocking-pool
    /// client thread or either listener task. `CapLatch::open` is idempotent, so this is harmless even
    /// on the clean release path.
    struct OpenOnDrop<'a>(&'a CapLatch);
    impl Drop for OpenOnDrop<'_> {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    /// The raw HTTP/1.1 bytes for one `POST /query` executing a trivial literal read
    /// (`RETURN 1 AS n`, no data dependency), with a correct `Content-Length` and `Connection: close`
    /// so a blocking `read_to_end` client observes a clean EOF after exactly one response. Mirrors
    /// `listener::phase5_tests::post_query_request_bytes` (private to that module, so duplicated here).
    fn post_query_request_bytes() -> Vec<u8> {
        let request = WireRequest {
            query_handle: test_query_handle(),
            requested_deadline: None,
            statement: "RETURN 1 AS n".to_owned(),
            params: Default::default(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let body = to_json(&request).expect("encode request");
        format!(
            "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
        .into_bytes()
    }

    // ---- a minimal, non-Huffman, hand-rolled HTTP/2 + HPACK client (test plumbing only) ----------
    //
    // No h2/hyper/tonic-channel/HPACK crate is added: this is deliberately narrow test protocol
    // plumbing, not a reusable client. It parses/writes 9-byte HTTP/2 frame headers, encodes the exact
    // fixed header set gRPC's `Run` unary-request-of-a-stream needs, and decodes the response as a
    // sequence of length-prefixed gRPC messages (a 5-byte uncompressed envelope + a prost `RowBatch`).

    const FRAME_DATA: u8 = 0x0;
    const FRAME_HEADERS: u8 = 0x1;
    const FRAME_RST_STREAM: u8 = 0x3;
    const FRAME_SETTINGS: u8 = 0x4;
    const FRAME_PING: u8 = 0x6;
    const FRAME_GOAWAY: u8 = 0x7;

    const FLAG_END_STREAM: u8 = 0x1;
    const FLAG_ACK: u8 = 0x1;
    const FLAG_END_HEADERS: u8 = 0x4;

    /// One parsed 9-byte HTTP/2 frame header (RFC 7540 §4.1): 24-bit length, 8-bit type, 8-bit flags,
    /// 31-bit stream id (the reserved top bit is masked off, not asserted).
    struct FrameHeader {
        length: usize,
        frame_type: u8,
        flags: u8,
        stream_id: u32,
    }

    fn read_frame_header(stream: &mut TcpStream) -> std::io::Result<FrameHeader> {
        let mut buf = [0u8; 9];
        stream.read_exact(&mut buf)?;
        Ok(FrameHeader {
            length: u32::from_be_bytes([0, buf[0], buf[1], buf[2]]) as usize,
            frame_type: buf[3],
            flags: buf[4],
            stream_id: u32::from_be_bytes([buf[5], buf[6], buf[7], buf[8]]) & 0x7fff_ffff,
        })
    }

    fn write_frame(
        stream: &mut TcpStream,
        frame_type: u8,
        flags: u8,
        stream_id: u32,
        payload: &[u8],
    ) -> std::io::Result<()> {
        let len = payload.len() as u32;
        let mut header = [0u8; 9];
        header[0] = (len >> 16) as u8;
        header[1] = (len >> 8) as u8;
        header[2] = len as u8;
        header[3] = frame_type;
        header[4] = flags;
        header[5..9].copy_from_slice(&stream_id.to_be_bytes());
        stream.write_all(&header)?;
        stream.write_all(payload)
    }

    /// Append one HPACK integer (RFC 7541 §5.1) with `prefix_bits` prefix bits, ORed onto `pattern`
    /// (the representation-specific high bits, already positioned).
    fn hpack_integer(out: &mut Vec<u8>, pattern: u8, prefix_bits: u32, mut value: usize) {
        let max_prefix = (1usize << prefix_bits) - 1;
        if value < max_prefix {
            out.push(pattern | value as u8);
            return;
        }
        out.push(pattern | max_prefix as u8);
        value -= max_prefix;
        while value >= 128 {
            out.push(((value % 128) + 128) as u8);
            value /= 128;
        }
        out.push(value as u8);
    }

    /// Append one HPACK literal string (RFC 7541 §5.2), NEVER Huffman-coded — the length prefix's
    /// high (Huffman) bit is always 0.
    fn hpack_literal_string(out: &mut Vec<u8>, s: &str) {
        hpack_integer(out, 0x00, 7, s.len());
        out.extend_from_slice(s.as_bytes());
    }

    /// Append an "Indexed Header Field" (RFC 7541 §6.1) — a full static-table name+value match.
    fn hpack_indexed(out: &mut Vec<u8>, index: usize) {
        hpack_integer(out, 0x80, 7, index);
    }

    /// Append a "Literal Header Field without Indexing" with an INDEXED name (RFC 7541 §6.2.2) —
    /// `name_index` names a static-table entry; the (non-Huffman) value is a fresh literal.
    fn hpack_literal_indexed_name(out: &mut Vec<u8>, name_index: usize, value: &str) {
        hpack_integer(out, 0x00, 4, name_index);
        hpack_literal_string(out, value);
    }

    /// Append a "Literal Header Field without Indexing" with a LITERAL (new) name (RFC 7541 §6.2.2) —
    /// neither name nor value is in the static table (e.g. `te: trailers`).
    fn hpack_literal_new_name(out: &mut Vec<u8>, name: &str, value: &str) {
        out.push(0x00);
        hpack_literal_string(out, name);
        hpack_literal_string(out, value);
    }

    /// The fixed, minimal HPACK header block for one gRPC `Run` request: the
    /// required pseudo-headers (`:method: POST`, `:scheme: http`, `:path: /grax.v1.Grax/Run`,
    /// `:authority`) plus `content-type: application/grpc` and `te: trailers`. `:method`/`:scheme` are
    /// full static-table matches (indexed); the rest are non-Huffman literals (indexed or new name).
    fn build_run_request_header_block(authority: &str) -> Vec<u8> {
        let mut block = Vec::new();
        hpack_indexed(&mut block, 3); // :method: POST
        hpack_indexed(&mut block, 6); // :scheme: http
        hpack_literal_indexed_name(&mut block, 4, "/grax.v1.Grax/Run"); // :path (indexed name 4, literal value)
        hpack_literal_indexed_name(&mut block, 1, authority); // :authority (indexed name 1, literal value)
        hpack_literal_indexed_name(&mut block, 31, "application/grpc"); // content-type (indexed name 31, literal value)
        hpack_literal_new_name(&mut block, "te", "trailers"); // te is not in the static table at all
        block
    }

    // ---- minimal response-side HPACK decode (fix: require a terminal `grpc-status: 0`) -------------
    //
    // The request-encoding helpers above are deliberately non-Huffman (RFC 7541 §5.2's "H" bit left
    // unset), but the SERVER's own HPACK encoder (vendored `h2-0.4.15`, `src/hpack/encoder.rs::encode_str`)
    // Huffman-encodes every non-empty header string UNCONDITIONALLY — it never compares Huffman vs. plain
    // length, so every response/trailer string (`:status`'s value doesn't need decoding since `:status:
    // 200` is a full static-table hit, but `content-type`'s value and `grpc-status`'s name+value are not)
    // arrives Huffman-coded. Reading `grpc-status` therefore needs a real Huffman decoder, not just
    // integer/indexed-field parsing. The decode table below is RFC 7541 Appendix B's canonical Huffman
    // code — public specification data (not copied from any crate's internal source), addressed by
    // symbol (0-255); index 256 is the EOS marker and is never treated as a real decoded symbol.
    #[rustfmt::skip]
    const HUFFMAN_CODE_TABLE: [(u8, u32); 257] = [
    (13, 0x1ff8),
    (23, 0x007f_ffd8),
    (28, 0x0fff_ffe2),
    (28, 0x0fff_ffe3),
    (28, 0x0fff_ffe4),
    (28, 0x0fff_ffe5),
    (28, 0x0fff_ffe6),
    (28, 0x0fff_ffe7),
    (28, 0x0fff_ffe8),
    (24, 0x00ff_ffea),
    (30, 0x3fff_fffc),
    (28, 0x0fff_ffe9),
    (28, 0x0fff_ffea),
    (30, 0x3fff_fffd),
    (28, 0x0fff_ffeb),
    (28, 0x0fff_ffec),
    (28, 0x0fff_ffed),
    (28, 0x0fff_ffee),
    (28, 0x0fff_ffef),
    (28, 0x0fff_fff0),
    (28, 0x0fff_fff1),
    (28, 0x0fff_fff2),
    (30, 0x3fff_fffe),
    (28, 0x0fff_fff3),
    (28, 0x0fff_fff4),
    (28, 0x0fff_fff5),
    (28, 0x0fff_fff6),
    (28, 0x0fff_fff7),
    (28, 0x0fff_fff8),
    (28, 0x0fff_fff9),
    (28, 0x0fff_fffa),
    (28, 0x0fff_fffb),
    (6, 0x14),
    (10, 0x3f8),
    (10, 0x3f9),
    (12, 0xffa),
    (13, 0x1ff9),
    (6, 0x15),
    (8, 0xf8),
    (11, 0x7fa),
    (10, 0x3fa),
    (10, 0x3fb),
    (8, 0xf9),
    (11, 0x7fb),
    (8, 0xfa),
    (6, 0x16),
    (6, 0x17),
    (6, 0x18),
    (5, 0x0),
    (5, 0x1),
    (5, 0x2),
    (6, 0x19),
    (6, 0x1a),
    (6, 0x1b),
    (6, 0x1c),
    (6, 0x1d),
    (6, 0x1e),
    (6, 0x1f),
    (7, 0x5c),
    (8, 0xfb),
    (15, 0x7ffc),
    (6, 0x20),
    (12, 0xffb),
    (10, 0x3fc),
    (13, 0x1ffa),
    (6, 0x21),
    (7, 0x5d),
    (7, 0x5e),
    (7, 0x5f),
    (7, 0x60),
    (7, 0x61),
    (7, 0x62),
    (7, 0x63),
    (7, 0x64),
    (7, 0x65),
    (7, 0x66),
    (7, 0x67),
    (7, 0x68),
    (7, 0x69),
    (7, 0x6a),
    (7, 0x6b),
    (7, 0x6c),
    (7, 0x6d),
    (7, 0x6e),
    (7, 0x6f),
    (7, 0x70),
    (7, 0x71),
    (7, 0x72),
    (8, 0xfc),
    (7, 0x73),
    (8, 0xfd),
    (13, 0x1ffb),
    (19, 0x7fff0),
    (13, 0x1ffc),
    (14, 0x3ffc),
    (6, 0x22),
    (15, 0x7ffd),
    (5, 0x3),
    (6, 0x23),
    (5, 0x4),
    (6, 0x24),
    (5, 0x5),
    (6, 0x25),
    (6, 0x26),
    (6, 0x27),
    (5, 0x6),
    (7, 0x74),
    (7, 0x75),
    (6, 0x28),
    (6, 0x29),
    (6, 0x2a),
    (5, 0x7),
    (6, 0x2b),
    (7, 0x76),
    (6, 0x2c),
    (5, 0x8),
    (5, 0x9),
    (6, 0x2d),
    (7, 0x77),
    (7, 0x78),
    (7, 0x79),
    (7, 0x7a),
    (7, 0x7b),
    (15, 0x7ffe),
    (11, 0x7fc),
    (14, 0x3ffd),
    (13, 0x1ffd),
    (28, 0x0fff_fffc),
    (20, 0xfffe6),
    (22, 0x003f_ffd2),
    (20, 0xfffe7),
    (20, 0xfffe8),
    (22, 0x003f_ffd3),
    (22, 0x003f_ffd4),
    (22, 0x003f_ffd5),
    (23, 0x007f_ffd9),
    (22, 0x003f_ffd6),
    (23, 0x007f_ffda),
    (23, 0x007f_ffdb),
    (23, 0x007f_ffdc),
    (23, 0x007f_ffdd),
    (23, 0x007f_ffde),
    (24, 0x00ff_ffeb),
    (23, 0x007f_ffdf),
    (24, 0x00ff_ffec),
    (24, 0x00ff_ffed),
    (22, 0x003f_ffd7),
    (23, 0x007f_ffe0),
    (24, 0x00ff_ffee),
    (23, 0x007f_ffe1),
    (23, 0x007f_ffe2),
    (23, 0x007f_ffe3),
    (23, 0x007f_ffe4),
    (21, 0x001f_ffdc),
    (22, 0x003f_ffd8),
    (23, 0x007f_ffe5),
    (22, 0x003f_ffd9),
    (23, 0x007f_ffe6),
    (23, 0x007f_ffe7),
    (24, 0x00ff_ffef),
    (22, 0x003f_ffda),
    (21, 0x001f_ffdd),
    (20, 0xfffe9),
    (22, 0x003f_ffdb),
    (22, 0x003f_ffdc),
    (23, 0x007f_ffe8),
    (23, 0x007f_ffe9),
    (21, 0x001f_ffde),
    (23, 0x007f_ffea),
    (22, 0x003f_ffdd),
    (22, 0x003f_ffde),
    (24, 0x00ff_fff0),
    (21, 0x001f_ffdf),
    (22, 0x003f_ffdf),
    (23, 0x007f_ffeb),
    (23, 0x007f_ffec),
    (21, 0x001f_ffe0),
    (21, 0x001f_ffe1),
    (22, 0x003f_ffe0),
    (21, 0x001f_ffe2),
    (23, 0x007f_ffed),
    (22, 0x003f_ffe1),
    (23, 0x007f_ffee),
    (23, 0x007f_ffef),
    (20, 0xfffea),
    (22, 0x003f_ffe2),
    (22, 0x003f_ffe3),
    (22, 0x003f_ffe4),
    (23, 0x007f_fff0),
    (22, 0x003f_ffe5),
    (22, 0x003f_ffe6),
    (23, 0x007f_fff1),
    (26, 0x03ff_ffe0),
    (26, 0x03ff_ffe1),
    (20, 0xfffeb),
    (19, 0x7fff1),
    (22, 0x003f_ffe7),
    (23, 0x007f_fff2),
    (22, 0x003f_ffe8),
    (25, 0x01ff_ffec),
    (26, 0x03ff_ffe2),
    (26, 0x03ff_ffe3),
    (26, 0x03ff_ffe4),
    (27, 0x07ff_ffde),
    (27, 0x07ff_ffdf),
    (26, 0x03ff_ffe5),
    (24, 0x00ff_fff1),
    (25, 0x01ff_ffed),
    (19, 0x7fff2),
    (21, 0x001f_ffe3),
    (26, 0x03ff_ffe6),
    (27, 0x07ff_ffe0),
    (27, 0x07ff_ffe1),
    (26, 0x03ff_ffe7),
    (27, 0x07ff_ffe2),
    (24, 0x00ff_fff2),
    (21, 0x001f_ffe4),
    (21, 0x001f_ffe5),
    (26, 0x03ff_ffe8),
    (26, 0x03ff_ffe9),
    (28, 0x0fff_fffd),
    (27, 0x07ff_ffe3),
    (27, 0x07ff_ffe4),
    (27, 0x07ff_ffe5),
    (20, 0xfffec),
    (24, 0x00ff_fff3),
    (20, 0xfffed),
    (21, 0x001f_ffe6),
    (22, 0x003f_ffe9),
    (21, 0x001f_ffe7),
    (21, 0x001f_ffe8),
    (23, 0x007f_fff3),
    (22, 0x003f_ffea),
    (22, 0x003f_ffeb),
    (25, 0x01ff_ffee),
    (25, 0x01ff_ffef),
    (24, 0x00ff_fff4),
    (24, 0x00ff_fff5),
    (26, 0x03ff_ffea),
    (23, 0x007f_fff4),
    (26, 0x03ff_ffeb),
    (27, 0x07ff_ffe6),
    (26, 0x03ff_ffec),
    (26, 0x03ff_ffed),
    (27, 0x07ff_ffe7),
    (27, 0x07ff_ffe8),
    (27, 0x07ff_ffe9),
    (27, 0x07ff_ffea),
    (27, 0x07ff_ffeb),
    (28, 0x0fff_fffe),
    (27, 0x07ff_ffec),
    (27, 0x07ff_ffed),
    (27, 0x07ff_ffee),
    (27, 0x07ff_ffef),
    (27, 0x07ff_fff0),
    (26, 0x03ff_ffee),
    (30, 0x3fff_ffff),
    ];

    /// Decode one RFC 7541 Appendix B Huffman-coded byte string via the canonical
    /// shortest-code-matches-first rule: because the code is prefix-free, the first (smallest) length at
    /// which the accumulated leading bits exactly equal a table entry's code IS the transmitted symbol —
    /// no shorter code can ever be a true prefix of a different, longer one. Trailing 0-7 padding bits
    /// (required to be all 1s by the spec) are simply left unconsumed, never force-matched as EOS.
    fn huffman_decode(data: &[u8]) -> Vec<u8> {
        let mut by_length: Vec<(u8, u32, u16)> = HUFFMAN_CODE_TABLE
            .iter()
            .enumerate()
            .filter(|&(symbol, _)| symbol < 256)
            .map(|(symbol, &(len, code))| (len, code, symbol as u16))
            .collect();
        by_length.sort_by_key(|&(len, _, _)| len);

        let mut acc: u64 = 0;
        let mut nbits: u32 = 0;
        let mut out = Vec::new();
        for &byte in data {
            acc = (acc << 8) | u64::from(byte);
            nbits += 8;
            loop {
                let mut matched = None;
                for &(len, code, symbol) in &by_length {
                    let len = u32::from(len);
                    if len <= nbits {
                        let window = (acc >> (nbits - len)) & ((1u64 << len) - 1);
                        if window == u64::from(code) {
                            matched = Some((len, symbol));
                            break;
                        }
                    }
                }
                match matched {
                    Some((len, symbol)) => {
                        out.push(symbol as u8);
                        nbits -= len;
                        acc &= (1u64 << nbits) - 1;
                    }
                    None => break,
                }
            }
        }
        out
    }

    /// RFC 7541 Appendix A's 61-entry static table (index 1 is entry 0); index `> 61` resolves into the
    /// connection's dynamic table instead (see [`hpack_lookup`]).
    const HPACK_STATIC_TABLE: [(&str, &str); 61] = [
        (":authority", ""),
        (":method", "GET"),
        (":method", "POST"),
        (":path", "/"),
        (":path", "/index.html"),
        (":scheme", "http"),
        (":scheme", "https"),
        (":status", "200"),
        (":status", "204"),
        (":status", "206"),
        (":status", "304"),
        (":status", "400"),
        (":status", "404"),
        (":status", "500"),
        ("accept-charset", ""),
        ("accept-encoding", "gzip, deflate"),
        ("accept-language", ""),
        ("accept-ranges", ""),
        ("accept", ""),
        ("access-control-allow-origin", ""),
        ("age", ""),
        ("allow", ""),
        ("authorization", ""),
        ("cache-control", ""),
        ("content-disposition", ""),
        ("content-encoding", ""),
        ("content-language", ""),
        ("content-length", ""),
        ("content-location", ""),
        ("content-range", ""),
        ("content-type", ""),
        ("cookie", ""),
        ("date", ""),
        ("etag", ""),
        ("expect", ""),
        ("expires", ""),
        ("from", ""),
        ("host", ""),
        ("if-match", ""),
        ("if-modified-since", ""),
        ("if-none-match", ""),
        ("if-range", ""),
        ("if-unmodified-since", ""),
        ("last-modified", ""),
        ("link", ""),
        ("location", ""),
        ("max-forwards", ""),
        ("proxy-authenticate", ""),
        ("proxy-authorization", ""),
        ("range", ""),
        ("referer", ""),
        ("refresh", ""),
        ("retry-after", ""),
        ("server", ""),
        ("set-cookie", ""),
        ("strict-transport-security", ""),
        ("transfer-encoding", ""),
        ("user-agent", ""),
        ("vary", ""),
        ("via", ""),
        ("www-authenticate", ""),
    ];

    /// Resolve one HPACK header-field-table index (RFC 7541 §2.3.3): `1..=61` is the static table;
    /// `>= 62` is the connection's dynamic table, most-recently-inserted-first (index 62 == the front).
    fn hpack_lookup(index: usize, dynamic_table: &[(String, String)]) -> (String, String) {
        assert_ne!(index, 0, "HPACK index 0 is never valid");
        if index <= HPACK_STATIC_TABLE.len() {
            let (name, value) = HPACK_STATIC_TABLE[index - 1];
            (name.to_owned(), value.to_owned())
        } else {
            let dynamic_idx = index - HPACK_STATIC_TABLE.len() - 1;
            dynamic_table
                .get(dynamic_idx)
                .cloned()
                .unwrap_or_else(|| panic!("HPACK dynamic table index {index} out of range"))
        }
    }

    /// Decode one RFC 7541 §5.1 HPACK integer with `prefix_bits` prefix bits, starting at `*pos` (the
    /// representation's leading byte, not yet consumed). Advances `*pos` past however many bytes the
    /// integer occupies.
    fn hpack_decode_integer(data: &[u8], pos: &mut usize, prefix_bits: u32) -> usize {
        let mask = (1u8 << prefix_bits) - 1;
        let first = data[*pos] & mask;
        *pos += 1;
        if first < mask {
            return first as usize;
        }
        let mut value = mask as usize;
        let mut shift = 0u32;
        loop {
            let b = data[*pos];
            *pos += 1;
            value += ((b & 0x7f) as usize) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
        }
        value
    }

    /// Decode one RFC 7541 §5.2 HPACK string at `*pos` (its own length-prefix byte, not yet consumed):
    /// the high bit of that byte is the Huffman flag, the low 7 bits are a length-prefixed integer.
    fn hpack_decode_string(data: &[u8], pos: &mut usize) -> Vec<u8> {
        let huffman = data[*pos] & 0x80 != 0;
        let len = hpack_decode_integer(data, pos, 7);
        let raw = &data[*pos..*pos + len];
        *pos += len;
        if huffman {
            huffman_decode(raw)
        } else {
            raw.to_vec()
        }
    }

    /// Decode one HPACK header block into an ordered `(name, value)` list, threading `dynamic_table`
    /// (front = most recently inserted, RFC 7541 §2.3.2) across every call on the SAME connection so a
    /// later frame's "Indexed Header Field" can resolve an entry an earlier frame added via "Literal ...
    /// with Incremental Indexing". Handles exactly the four representations RFC 7541 §6 defines: Indexed
    /// Header Field (0x80), Literal with Incremental Indexing (0x40, inserted into `dynamic_table`),
    /// Dynamic Table Size Update (0x20, consumed and discarded — no header emitted), and Literal without
    /// Indexing / Never Indexed (0x00/0x10, identical decode shape, never inserted).
    fn hpack_decode_header_block(
        data: &[u8],
        dynamic_table: &mut Vec<(String, String)>,
    ) -> Vec<(String, String)> {
        let mut pos = 0usize;
        let mut headers = Vec::new();
        while pos < data.len() {
            let first = data[pos];
            if first & 0x80 != 0 {
                let index = hpack_decode_integer(data, &mut pos, 7);
                headers.push(hpack_lookup(index, dynamic_table));
            } else if first & 0x40 != 0 {
                let index = hpack_decode_integer(data, &mut pos, 6);
                let name = if index == 0 {
                    String::from_utf8_lossy(&hpack_decode_string(data, &mut pos)).into_owned()
                } else {
                    hpack_lookup(index, dynamic_table).0
                };
                let value =
                    String::from_utf8_lossy(&hpack_decode_string(data, &mut pos)).into_owned();
                dynamic_table.insert(0, (name.clone(), value.clone()));
                headers.push((name, value));
            } else if first & 0x20 != 0 {
                let _size = hpack_decode_integer(data, &mut pos, 5);
            } else {
                let index = hpack_decode_integer(data, &mut pos, 4);
                let name = if index == 0 {
                    String::from_utf8_lossy(&hpack_decode_string(data, &mut pos)).into_owned()
                } else {
                    hpack_lookup(index, dynamic_table).0
                };
                let value =
                    String::from_utf8_lossy(&hpack_decode_string(data, &mut pos)).into_owned();
                headers.push((name, value));
            }
        }
        headers
    }

    /// Perform the HTTP/2 client preface + SETTINGS handshake and acknowledge the server's mandatory
    /// first-frame SETTINGS (RFC 7540 §3.5) — mirrors
    /// `tests/phase5_gate.rs::grpc_listener_runs_on_current_thread`'s proven single-frame assumption
    /// (the server's connection preface's first frame IS SETTINGS), extended to also send the ACK the
    /// server expects after its SETTINGS.
    fn perform_http2_handshake(stream: &mut TcpStream) -> std::io::Result<()> {
        stream.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")?;
        write_frame(stream, FRAME_SETTINGS, 0, 0, &[])?;
        let header = read_frame_header(stream)?;
        let mut payload = vec![0u8; header.length];
        stream.read_exact(&mut payload)?;
        if header.frame_type != FRAME_SETTINGS || header.flags & FLAG_ACK != 0 {
            return Err(std::io::Error::other(format!(
                "expected the server's connection preface to be a non-ACK SETTINGS frame (RFC 7540 \
                 §3.5), got type {} flags {}",
                header.frame_type, header.flags
            )));
        }
        write_frame(stream, FRAME_SETTINGS, FLAG_ACK, 0, &[])
    }

    /// Open stream 1 with a `Run` request: a HEADERS frame (END_HEADERS, no END_STREAM) followed by
    /// one DATA frame carrying the 5-byte uncompressed gRPC envelope + the prost-encoded `RunRequest`
    /// (END_STREAM — the whole request is exactly one message).
    fn send_run_request(
        stream: &mut TcpStream,
        stream_id: u32,
        authority: &str,
        request: &proto::RunRequest,
    ) -> std::io::Result<()> {
        let header_block = build_run_request_header_block(authority);
        write_frame(
            stream,
            FRAME_HEADERS,
            FLAG_END_HEADERS,
            stream_id,
            &header_block,
        )?;

        let payload = request.encode_to_vec();
        let mut envelope = Vec::with_capacity(5 + payload.len());
        envelope.push(0u8); // uncompressed
        envelope.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        envelope.extend_from_slice(&payload);
        write_frame(stream, FRAME_DATA, FLAG_END_STREAM, stream_id, &envelope)
    }

    /// Drive one full raw gRPC `Run` client to completion:
    /// connect, handshake, send the request on stream 1, then read frames until END_STREAM — tolerating
    /// harmless mid-stream SETTINGS/PING/WINDOW_UPDATE, but failing loudly on RST_STREAM/GOAWAY for the
    /// held stream (proof that acceptance-close later drains rather than cancels the admitted stream).
    /// Also decodes every response HEADERS frame (there may be one for the initial response headers plus
    /// a second for trailers, or a single trailers-only frame) and REQUIRES a terminal `grpc-status: 0`
    /// (fix: the "held op drains to SUCCESS, not cancelled" claim needs this checked, not just DATA
    /// draining cleanly — a nonzero/missing `grpc-status` fails the test). Returns the decoded `RowBatch`
    /// sequence in wire order.
    fn run_grpc_client(addr: SocketAddr, statement: &str) -> Vec<proto::RowBatch> {
        let mut stream = TcpStream::connect(addr).expect("connect to the spawned gRPC listener");
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .expect("set read timeout");
        perform_http2_handshake(&mut stream).expect("HTTP/2 preface/SETTINGS handshake");

        let authority = addr.to_string();
        let request = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: statement.to_owned(),
            parameters: Vec::new(),
            mode: proto::ExecutionMode::Read as i32,
            query_handle: Some(proto::wire_query_handle_to_proto(&test_query_handle())),
            ..Default::default()
        };
        send_run_request(&mut stream, 1, &authority, &request).expect("send the Run request");

        let mut data = Vec::new();
        // Persists across every HEADERS frame on this connection (RFC 7541 §2.3.2): the initial response
        // headers and any later trailers share one HPACK dynamic-table context.
        let mut dynamic_table: Vec<(String, String)> = Vec::new();
        let mut grpc_status: Option<String> = None;
        let mut end_stream = false;
        while !end_stream {
            let header = read_frame_header(&mut stream).expect("read a response frame header");
            let mut payload = vec![0u8; header.length];
            stream
                .read_exact(&mut payload)
                .expect("read the response frame payload");
            match header.frame_type {
                FRAME_DATA if header.stream_id == 1 => {
                    data.extend_from_slice(&payload);
                    if header.flags & FLAG_END_STREAM != 0 {
                        end_stream = true;
                    }
                }
                FRAME_HEADERS if header.stream_id == 1 => {
                    assert!(
                        header.flags & FLAG_END_HEADERS != 0,
                        "the response header block must fit in one HEADERS frame (this minimal test \
                         client has no CONTINUATION support)"
                    );
                    // Decode every HEADERS frame (initial response headers AND trailers): `grpc-status`
                    // is only guaranteed to appear in trailers (either a second HEADERS frame after DATA,
                    // or a trailers-only frame carrying END_STREAM immediately), so keep the LAST value
                    // seen rather than assuming which frame carries it.
                    for (name, value) in hpack_decode_header_block(&payload, &mut dynamic_table) {
                        if name == "grpc-status" {
                            grpc_status = Some(value);
                        }
                    }
                    if header.flags & FLAG_END_STREAM != 0 {
                        end_stream = true;
                    }
                }
                FRAME_RST_STREAM if header.stream_id == 1 => {
                    panic!(
                        "the server RESET the admitted gRPC stream instead of draining it: \
                         {payload:?}"
                    );
                }
                FRAME_GOAWAY => {
                    // RFC 7540 §6.8's "graceful shutdown" GOAWAY: tonic/h2's own
                    // `serve_with_incoming_shutdown` sends this the instant the stop signal fires,
                    // announcing "no NEW streams past this point" — it carries NO_ERROR and a
                    // last_stream_id at/above ours, so our ALREADY-admitted stream 1 is still expected
                    // to drain normally afterward. This is informational, not an abandonment: only an
                    // error code, or a last_stream_id BELOW our stream (meaning stream 1 itself was
                    // abandoned), is a genuine failure.
                    assert!(
                        payload.len() >= 8,
                        "a GOAWAY frame must carry at least 8 bytes, got {}",
                        payload.len()
                    );
                    let last_stream_id =
                        u32::from_be_bytes(payload[0..4].try_into().expect("4 bytes"))
                            & 0x7fff_ffff;
                    let error_code = u32::from_be_bytes(payload[4..8].try_into().expect("4 bytes"));
                    assert!(
                        error_code == 0 && last_stream_id >= 1,
                        "the server sent an ABANDONING GOAWAY (last_stream_id={last_stream_id}, \
                         error_code={error_code}) instead of a graceful-shutdown notice, so the \
                         admitted gRPC stream was not drained"
                    );
                }
                FRAME_SETTINGS if header.flags & FLAG_ACK == 0 => {
                    write_frame(&mut stream, FRAME_SETTINGS, FLAG_ACK, 0, &[])
                        .expect("ack a mid-stream SETTINGS frame");
                }
                FRAME_PING if header.flags & FLAG_ACK == 0 => {
                    write_frame(&mut stream, FRAME_PING, FLAG_ACK, 0, &payload)
                        .expect("ack a PING frame");
                }
                // A SETTINGS ACK, a WINDOW_UPDATE, or any other harmless connection-control frame:
                // ignore (our payloads are far below the initial flow-control window).
                _ => {}
            }
        }

        assert_eq!(
            grpc_status.as_deref(),
            Some("0"),
            "the drained gRPC Run must terminate with a trailing grpc-status: 0 — a missing or nonzero \
             grpc-status means the operation was not a clean success (e.g. cancellation), got \
             {grpc_status:?}"
        );

        // Decode the accumulated DATA bytes as a sequence of length-prefixed gRPC messages: a 5-byte
        // uncompressed envelope (1-byte flag + 4-byte big-endian length) then exactly that many bytes
        // of a prost-encoded `RowBatch`.
        let mut batches = Vec::new();
        let mut offset = 0usize;
        while offset < data.len() {
            assert!(
                data.len() - offset >= 5,
                "a truncated gRPC message envelope"
            );
            assert_eq!(
                data[offset], 0,
                "the test client sends/expects only uncompressed gRPC messages"
            );
            let len = u32::from_be_bytes(
                data[offset + 1..offset + 5]
                    .try_into()
                    .expect("4 length bytes"),
            ) as usize;
            offset += 5;
            assert!(
                data.len() - offset >= len,
                "a truncated gRPC message payload"
            );
            let batch =
                proto::RowBatch::decode(&data[offset..offset + len]).expect("decode a RowBatch");
            offset += len;
            batches.push(batch);
        }
        batches
    }

    /// One call of `path` on a connection of its own, with `named` as the headers that say whom it
    /// is addressed to and from where, and `message` as its one protobuf message: the headers of
    /// the answer, trailers included, and its data.
    fn call_with(
        address: SocketAddr,
        path: &str,
        named: &[(&str, &str)],
        message: &[u8],
    ) -> (std::collections::BTreeMap<String, String>, Vec<u8>) {
        let mut block = Vec::new();
        hpack_indexed(&mut block, 3); // :method: POST
        hpack_indexed(&mut block, 6); // :scheme: http
        hpack_literal_indexed_name(&mut block, 4, path);
        for (name, value) in named {
            hpack_literal_new_name(&mut block, name, value);
        }
        hpack_literal_new_name(&mut block, "content-type", "application/grpc");
        hpack_literal_new_name(&mut block, "te", "trailers");
        let length = u32::try_from(message.len()).expect("a short message");
        let enveloped = [&[0][..], &length.to_be_bytes(), message].concat();

        let mut stream = TcpStream::connect(address).expect("connect to the gRPC listener");
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .expect("set read timeout");
        perform_http2_handshake(&mut stream).expect("HTTP/2 handshake");
        write_frame(&mut stream, FRAME_HEADERS, FLAG_END_HEADERS, 1, &block).expect("headers");
        write_frame(&mut stream, FRAME_DATA, FLAG_END_STREAM, 1, &enveloped).expect("message");

        let mut table = Vec::new();
        let mut headers = std::collections::BTreeMap::new();
        let mut data = Vec::new();
        loop {
            let frame = read_frame_header(&mut stream).expect("a frame");
            let mut payload = vec![0; frame.length];
            stream.read_exact(&mut payload).expect("its payload");
            if frame.stream_id != 1 {
                continue;
            }
            match frame.frame_type {
                FRAME_HEADERS => headers.extend(hpack_decode_header_block(&payload, &mut table)),
                FRAME_DATA => data.extend_from_slice(&payload),
                FRAME_RST_STREAM => panic!("{path} {named:?}: the stream was reset"),
                _ => continue,
            }
            if frame.flags & FLAG_END_STREAM != 0 {
                return (headers, data);
            }
        }
    }

    /// Over the listener's own socket: a call is answered only if it is addressed to an IP address
    /// or `localhost` and has no `Origin`, and a refused call runs nothing.
    #[tokio::test]
    async fn the_listener_requires_an_ip_or_localhost_and_no_origin() {
        let db = TemporaryDatabase::create("request-checks");
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("service starts");
        let join = spawn_grpc_listener(service.clone(), GrpcConfig::default())
            .await
            .expect("gRPC binds");
        let address = join.addr;
        let running = CancellationToken::new();
        let handle = test_query_handle();
        let registration = service
            .register_query(QueryHandle::from_wire(handle.clone()), running.clone())
            .expect("register");
        let observed = (running.clone(), Arc::clone(&service));
        let storage = db.clone();

        tokio::task::spawn_blocking(move || {
            let (running, service) = observed;
            let nodes = || storage.storage().node_count().expect("count");
            let run = proto::RunRequest {
                format_version: WIRE_VERSION.0,
                statement: "CREATE (:Written)".to_owned(),
                mode: proto::ExecutionMode::Write as i32,
                query_handle: Some(proto::wire_query_handle_to_proto(
                    &WireQueryHandle::from_bytes([9; 16]),
                )),
                ..Default::default()
            }
            .encode_to_vec();
            let cancel = proto::CancelRequest {
                format_version: WIRE_VERSION.0,
                handle: Some(proto::wire_query_handle_to_proto(&handle)),
                ..Default::default()
            }
            .encode_to_vec();
            let admin = proto::AdminRequest {
                format_version: WIRE_VERSION.0,
            }
            .encode_to_vec();
            let calls = [
                ("/grax.v1.Grax/Run", &run),
                ("/grax.v1.Grax/Cancel", &cancel),
                ("/grax.v1.Grax/Schema", &admin),
                ("/grax.v1.Grax/Health", &admin),
                ("/grax.v1.Grax/Nothing", &admin),
            ];

            let refused: [&[(&str, &str)]; 8] = [
                &[],
                &[(":authority", "evil.example")],
                &[(":authority", "localhost.evil.example:7474")],
                &[(":authority", "localhost"), ("host", "evil.example")],
                &[("host", "localhost"), ("host", "localhost")],
                &[(":authority", "localhost"), ("origin", "null")],
                &[(":authority", "localhost"), ("origin", "http://localhost")],
                &[(":authority", "127.0.0.1"), ("origin", "")],
            ];
            let before = nodes();
            for named in refused {
                for (path, message) in calls {
                    let (headers, data) = call_with(address, path, named, message);
                    let said = |name: &str| headers.get(name).map(String::as_str);
                    let what = format!("{path} {named:?}: {headers:?}");
                    assert_eq!(said(":status"), Some("200"), "{what}");
                    assert_eq!(said("content-type"), Some("application/grpc"), "{what}");
                    assert_eq!(said("grpc-status"), Some("7"), "{what}");
                    assert!(said("grpc-status-details-bin").is_some(), "{what}");
                    assert!(said("x-request-id").is_some(), "{what}");
                    assert!(data.is_empty(), "{what}");
                }
            }
            assert_eq!(nodes(), before);
            assert!(!running.is_cancelled());
            assert_eq!(service.query_registry_counts_for_test().0, 1);

            let here = address.to_string();
            let accepted: [&[(&str, &str)]; 5] = [
                &[(":authority", &here)],
                &[(":authority", "LocalHost.")],
                &[(":authority", "[::1]:7474")],
                &[("host", "127.0.0.1")],
                &[(":authority", "localhost"), ("host", "localhost")],
            ];
            for named in accepted {
                let (headers, data) = call_with(address, "/grax.v1.Grax/Health", named, &admin);
                assert_eq!(
                    headers.get("grpc-status").map(String::as_str),
                    Some("0"),
                    "{named:?}: {headers:?}"
                );
                assert!(!data.is_empty(), "{named:?}");
            }
            // The write and the cancel that were refused, addressed to this server.
            for (path, message) in &calls[..2] {
                let (headers, _) = call_with(address, path, &[(":authority", &here)], message);
                assert_eq!(
                    headers.get("grpc-status").map(String::as_str),
                    Some("0"),
                    "{path}: {headers:?}"
                );
            }
            assert_eq!(nodes(), before + 1);
            assert!(running.is_cancelled());
        })
        .await
        .expect("the client");

        drop(registration);
        crate::shutdown(service).await.expect("shutdown runs");
        join.join()
            .await
            .expect("the listener task ends")
            .expect("the listener served");
    }

    /// The expected successful Run sequence for a trivial literal read (versioned header, clean
    /// completion): a `Header` naming `expected_columns` first,
    /// and a `Terminal` record present (a `RETURN 1 AS n` read also emits `Rows` in between, but the
    /// row count is not asserted here — the drain proof only needs Header-then-Terminal). "Versioned"
    /// is checked directly against [`WIRE_VERSION`] (never a literal) on every decoded batch, not just
    /// asserted by naming: `format_version` lives on the `RowBatch` envelope itself, not nested inside
    /// the `Header` body.
    fn assert_successful_run_sequence(batches: &[proto::RowBatch], expected_columns: &[&str]) {
        for batch in batches {
            assert_eq!(
                batch.format_version, WIRE_VERSION.0,
                "every decoded RowBatch must carry the current wire format version, got {batch:?}"
            );
        }
        let first = batches
            .first()
            .expect("at least one RowBatch record was received");
        match &first.body {
            Some(proto::row_batch::Body::Header(h)) => {
                assert_eq!(
                    h.columns, expected_columns,
                    "the Header record names the expected columns"
                );
            }
            other => panic!("expected the first RowBatch to be a Header, got {other:?}"),
        }
        let last = batches.last().expect("at least one RowBatch record");
        assert!(
            matches!(
                &last.body,
                Some(proto::row_batch::Body::Terminal(terminal))
                    if matches!(terminal.body, Some(proto::terminal_envelope::Body::Clean(_)))
            ),
            "expected the drained sequence to end with a clean Terminal record, got {:?}",
            last.body
        );
    }

    /// The outcome of one refusal-probe attempt against a fresh connection (shared shape for both
    /// transports), named explicitly so a timeout can never be silently
    /// folded into a refusal.
    enum ProbeAttempt {
        /// A definitive signal that acceptance is closed.
        Refused,
        /// The listener had not dropped yet (an inherent pre-drop OS backlog/scheduler race); retry.
        ValidResponse,
        /// Silence, not evidence — the listener could just as well still be live and merely slow.
        Inconclusive(String),
    }

    /// Error kinds that unambiguously mean "the peer closed/refused the connection", as opposed to "no
    /// answer arrived within the probe's read deadline" (`TimedOut`/`WouldBlock`), which is classified
    /// [`ProbeAttempt::Inconclusive`] instead. `UnexpectedEof` is included: a clean close mid-read
    /// (before a complete response/handshake) is also definitive refusal evidence here.
    fn is_definitive_refusal(kind: std::io::ErrorKind) -> bool {
        matches!(
            kind,
            std::io::ErrorKind::ConnectionRefused
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::UnexpectedEof
        )
    }

    /// One HTTP refusal-probe attempt: a fresh `GET /health` request. A
    /// connect-time refusal, a mid-request closure, or a clean read with no valid `200` status line is
    /// `Refused`; a complete valid `200` is `ValidResponse`; a read/connect timeout or any other
    /// unclassified error is `Inconclusive`.
    fn classify_http_probe_attempt(addr: SocketAddr) -> ProbeAttempt {
        let mut probe = match TcpStream::connect(addr) {
            Ok(probe) => probe,
            Err(e) if is_definitive_refusal(e.kind()) => return ProbeAttempt::Refused,
            Err(e) => return ProbeAttempt::Inconclusive(format!("connect: {e}")),
        };
        // 22a-s24: a `connect()` that itself succeeds can still race an immediate, asynchronous
        // peer-side reset (this test exercises abrupt listener teardown) before the very next syscall.
        // The duration argument here is a fixed, always-valid constant, so in this narrow context
        // `InvalidInput` cannot originate from a genuinely malformed argument -- it can only mean the
        // socket is already broken, equivalent-strength evidence to the other definitive-refusal kinds.
        if let Err(e) = probe.set_read_timeout(Some(Duration::from_secs(2))) {
            return if e.kind() == std::io::ErrorKind::InvalidInput
                || is_definitive_refusal(e.kind())
            {
                ProbeAttempt::Refused
            } else {
                ProbeAttempt::Inconclusive(format!("set_read_timeout: {e}"))
            };
        }
        if let Err(e) =
            probe.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        {
            return if is_definitive_refusal(e.kind()) {
                ProbeAttempt::Refused
            } else {
                ProbeAttempt::Inconclusive(format!("write: {e}"))
            };
        }
        let _ = probe.flush();
        let mut buf = Vec::new();
        if let Err(e) = probe.read_to_end(&mut buf) {
            return if is_definitive_refusal(e.kind()) {
                ProbeAttempt::Refused
            } else {
                ProbeAttempt::Inconclusive(format!("read: {e}"))
            };
        }
        let text = String::from_utf8_lossy(&buf);
        let status_line = text.lines().next().unwrap_or_default();
        if status_line.starts_with("HTTP/1.1 200") || status_line.starts_with("HTTP/1.0 200") {
            ProbeAttempt::ValidResponse
        } else {
            ProbeAttempt::Refused
        }
    }

    /// One gRPC refusal-probe attempt (run only after the held gRPC `Run` has
    /// drained and `GrpcListenerJoin::join()` has succeeded — never while an operation is still held,
    /// since tonic keeps the fd open until drain): a fresh raw HTTP/2 preface/SETTINGS
    /// handshake attempt, WITHOUT the ACK (a probe only needs to observe the server's opening frame).
    /// Only a DEFINITIVE signal counts as evidence either way: a connect refusal/reset/abort/broken-pipe,
    /// or a clean close (EOF) before any valid server frame, is `Refused`; a validated non-ACK stream-0
    /// SETTINGS frame (RFC 7540 §3.5's mandatory connection preface) is `ValidResponse` (retry). ANY
    /// other outcome — an unfamiliar/invalid/unexpected HTTP/2 frame, a read timeout, or any other
    /// error — is `Inconclusive`, NEVER `Refused`: some bytes having arrived that aren't a clean refusal
    /// is silence, not evidence that acceptance closed.
    fn classify_grpc_probe_attempt(addr: SocketAddr) -> ProbeAttempt {
        let mut probe = match TcpStream::connect(addr) {
            Ok(probe) => probe,
            Err(e) if is_definitive_refusal(e.kind()) => return ProbeAttempt::Refused,
            Err(e) => return ProbeAttempt::Inconclusive(format!("connect: {e}")),
        };
        // 22a-s24: see the identical comment in `classify_http_probe_attempt` above.
        if let Err(e) = probe.set_read_timeout(Some(Duration::from_secs(2))) {
            return if e.kind() == std::io::ErrorKind::InvalidInput
                || is_definitive_refusal(e.kind())
            {
                ProbeAttempt::Refused
            } else {
                ProbeAttempt::Inconclusive(format!("set_read_timeout: {e}"))
            };
        }
        if let Err(e) = probe.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n") {
            return if is_definitive_refusal(e.kind()) {
                ProbeAttempt::Refused
            } else {
                ProbeAttempt::Inconclusive(format!("preface write: {e}"))
            };
        }
        if let Err(e) = write_frame(&mut probe, FRAME_SETTINGS, 0, 0, &[]) {
            return if is_definitive_refusal(e.kind()) {
                ProbeAttempt::Refused
            } else {
                ProbeAttempt::Inconclusive(format!("SETTINGS write: {e}"))
            };
        }
        let header = match read_frame_header(&mut probe) {
            Ok(header) => header,
            Err(e) if is_definitive_refusal(e.kind()) => return ProbeAttempt::Refused,
            Err(e) => return ProbeAttempt::Inconclusive(format!("read: {e}")),
        };
        // Drain the frame's declared payload (rather than trusting the 9-byte header alone) so a
        // malformed/truncated body is caught as `Inconclusive` too, not mistaken for a valid frame.
        let mut payload = vec![0u8; header.length];
        if let Err(e) = probe.read_exact(&mut payload) {
            return if is_definitive_refusal(e.kind()) {
                ProbeAttempt::Refused
            } else {
                ProbeAttempt::Inconclusive(format!("payload read: {e}"))
            };
        }
        if header.frame_type == FRAME_SETTINGS
            && header.stream_id == 0
            && header.flags & FLAG_ACK == 0
        {
            match settings_payload_validation_error(&payload) {
                None => ProbeAttempt::ValidResponse,
                Some(reason) => ProbeAttempt::Inconclusive(format!(
                    "malformed opening SETTINGS payload: {reason}"
                )),
            }
        } else {
            // Some other/malformed frame arrived instead of the mandatory non-ACK stream-0 opening
            // SETTINGS: bytes arrived, but that is not a definitive refusal signal — only a connect-level
            // refusal or a pre-frame clean close (both handled above) count as `Refused`.
            ProbeAttempt::Inconclusive(format!(
                "unexpected opening frame (type {}, stream {}, flags {}), not the mandatory non-ACK \
                 stream-0 SETTINGS",
                header.frame_type, header.stream_id, header.flags
            ))
        }
    }

    /// Validate a SETTINGS frame payload (RFC 7540 §6.5) beyond the frame header: only a well-formed
    /// payload may back [`ProbeAttempt::ValidResponse`], so a peer that merely echoes a plausible-looking
    /// but malformed/out-of-range opening frame is caught as `Inconclusive`, never silently treated as
    /// evidence the listener is still live. Returns `None` when valid, `Some(reason)` otherwise.
    ///
    /// - The payload length must be a multiple of 6 (each entry is a 2-byte identifier + 4-byte value,
    ///   RFC 7540 §6.5.1); a short/trailing-byte payload is malformed framing, not a valid SETTINGS frame.
    /// - Recognized identifiers are range-checked against their RFC-defined bounds:
    ///   `SETTINGS_ENABLE_PUSH` (0x2) must be 0 or 1; `SETTINGS_INITIAL_WINDOW_SIZE` (0x4) must be
    ///   `<= 2^31 - 1`; `SETTINGS_MAX_FRAME_SIZE` (0x5) must be in `16384..=16777215`.
    /// - Unrecognized identifiers are ignored per §6.5.2 ("An endpoint that receives a SETTINGS frame
    ///   with any unknown or unsupported identifier MUST ignore that setting") — that is not a validation
    ///   failure here either.
    fn settings_payload_validation_error(payload: &[u8]) -> Option<String> {
        const SETTINGS_ENABLE_PUSH: u16 = 0x2;
        const SETTINGS_INITIAL_WINDOW_SIZE: u16 = 0x4;
        const SETTINGS_MAX_FRAME_SIZE: u16 = 0x5;
        const MAX_FRAME_SIZE_LOWER_BOUND: u32 = 16_384;
        const MAX_FRAME_SIZE_UPPER_BOUND: u32 = 16_777_215;

        if !payload.len().is_multiple_of(6) {
            return Some(format!(
                "payload length {} is not a multiple of 6",
                payload.len()
            ));
        }
        for entry in payload.as_chunks::<6>().0 {
            let id = u16::from_be_bytes([entry[0], entry[1]]);
            let value = u32::from_be_bytes([entry[2], entry[3], entry[4], entry[5]]);
            match id {
                SETTINGS_ENABLE_PUSH if value > 1 => {
                    return Some(format!("SETTINGS_ENABLE_PUSH value {value} is not 0 or 1"));
                }
                SETTINGS_INITIAL_WINDOW_SIZE if value > i32::MAX as u32 => {
                    return Some(format!(
                        "SETTINGS_INITIAL_WINDOW_SIZE value {value} exceeds 2^31-1"
                    ));
                }
                SETTINGS_MAX_FRAME_SIZE
                    if !(MAX_FRAME_SIZE_LOWER_BOUND..=MAX_FRAME_SIZE_UPPER_BOUND)
                        .contains(&value) =>
                {
                    return Some(format!(
                        "SETTINGS_MAX_FRAME_SIZE value {value} is outside 16384..=16777215"
                    ));
                }
                // A recognized id within bounds, or an unrecognized id (ignored per §6.5.2).
                _ => {}
            }
        }
        None
    }

    /// One small, fixed-attempt, stop-at-first-refusal probe loop: the sole
    /// non-causal retry allowance in this test. `Inconclusive` (including every timeout) is an
    /// IMMEDIATE test failure, never folded into evidence of closure; only `ValidResponse` is retried.
    fn probe_until_refused(
        label: &str,
        classify: impl Fn(SocketAddr) -> ProbeAttempt,
        addr: SocketAddr,
    ) {
        const MAX_REFUSAL_ATTEMPTS: usize = 500;
        for attempt in 0..MAX_REFUSAL_ATTEMPTS {
            match classify(addr) {
                ProbeAttempt::Refused => return,
                ProbeAttempt::ValidResponse => {}
                ProbeAttempt::Inconclusive(reason) => panic!(
                    "{label} probe attempt {attempt} produced no definitive evidence of refusal (a \
                     timeout or unclassified error is not evidence that acceptance closed): {reason}"
                ),
            }
        }
        panic!(
            "{label}'s bounded retry-until-refused probe exhausted {MAX_REFUSAL_ATTEMPTS} attempts \
             without observing a definitive refusal"
        );
    }

    /// Probe-bind a free loopback port for the named acceptance test. **Fails closed**: a denied or
    /// otherwise failed probe bind fails `test` and is never downgraded to a skip.
    ///
    /// `avoid_port`, when `Some`, is reprobed away from with a small bounded retry loop (no sleep — a
    /// fresh bind just asks the OS for another ephemeral port immediately): the two transports' bound
    /// addresses must be DISTINCT, and a probe-bind-drop-rebind sequence can, in rare cases, have the OS
    /// hand back a just-released port, so a bare two independent probes could coincidentally collide.
    fn probe_bind_required(test: &str, label: &str, avoid_port: Option<u16>) -> SocketAddr {
        const MAX_DISTINCT_ATTEMPTS: usize = 20;
        for _ in 0..MAX_DISTINCT_ATTEMPTS {
            let addr =
                require_probe_bind(std::net::TcpListener::bind(("127.0.0.1", 0)), test, label);
            if avoid_port != Some(addr.port()) {
                return addr;
            }
        }
        panic!(
            "{test}: {label}'s bounded distinct-port probe exhausted {MAX_DISTINCT_ATTEMPTS} attempts \
             without finding a port different from the other transport's {avoid_port:?}"
        );
    }

    /// The decision point for [`probe_bind_required`], separate so a synthetic error can drive it (a
    /// real `PermissionDenied` cannot be provoked portably). **Every** `Err` panics with the fatal marker
    /// and the test's own name; there is no branch that yields a skip.
    fn require_probe_bind(
        result: std::io::Result<std::net::TcpListener>,
        test: &str,
        label: &str,
    ) -> SocketAddr {
        match result {
            Ok(listener) => listener.local_addr().expect("probe local_addr"),
            Err(e) => panic!(
                "{test}: HARD ACCEPTANCE FAILURE -- the {label} probe bind failed ({e}); a denied bind \
                 fails the row and is never a skip"
            ),
        }
    }

    /// The two transport-listener rows (stop without lifecycle; retained handles after join) fail closed: a denied or failed probe bind, driven through the real decision helper
    /// with each row's own name, fails that row with the fatal marker and its name; and each row's own
    /// body still probes through [`probe_bind_required`] under its own name with no skip pattern.
    #[test]
    fn probe_bind_denial_fails_each_row_through_the_real_decision_helper() {
        // (row, probes per transport): the second row starts two services, so it probes twice per transport.
        const ROWS: [(&str, usize); 2] = [
            ("transport_listeners_stop_without_transport_lifecycle", 1),
            (
                "retained_native_http_and_grpc_handles_report_stopped_and_failed_after_listener_join",
                2,
            ),
        ];
        let source = include_str!("grpc.rs");
        for (test, per_transport) in ROWS {
            for kind in [
                std::io::ErrorKind::PermissionDenied,
                std::io::ErrorKind::AddrInUse,
            ] {
                let payload = std::panic::catch_unwind(|| {
                    let _ = require_probe_bind(Err(std::io::Error::from(kind)), test, "HTTP");
                })
                .expect_err("a failed probe bind must fail the row, not skip");
                let text = payload
                    .downcast_ref::<String>()
                    .cloned()
                    .unwrap_or_else(|| "<non-string panic payload>".to_owned());
                assert!(
                    text.contains("HARD ACCEPTANCE FAILURE") && text.contains(test),
                    "{test}: {kind:?} must fail with the marker and the row's name, got: {text}"
                );
            }
            // The row's own body (line comments removed) probes under its own name and never skips.
            let header = format!("async fn {test}() {{\n");
            let start = source.find(&header).expect("the acceptance test exists") + header.len();
            let body = &source[start..];
            let end = body.find("\n    }\n").expect("the test body ends");
            let code: String = body[..end]
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n");
            let compact: String = code.split_whitespace().collect();
            for label in ["HTTP", "gRPC"] {
                let needle = format!("probe_bind_required(\"{test}\",\"{label}\",");
                assert_eq!(
                    compact.matches(&needle).count(),
                    per_transport,
                    "{test}: every {label} probe must go through probe_bind_required under the row's own name"
                );
            }
            for banned in [
                "SKIP",
                "PermissionDenied",
                "TcpListener::bind",
                "/*",
                "return;",
                "None => return",
                "Err(_) => return",
                "Err(e) => return",
            ] {
                assert!(
                    !code.contains(banned),
                    "{test} must not contain `{banned}`: a skip branch, an early exit or a raw probe"
                );
            }
        }
    }

    /// One `Arc<ExecutionService>`, one real HTTP listener, one real gRPC listener,
    /// one stop signal. Both listeners subscribe their own receiver eagerly (before either is
    /// spawned); one real read is admitted and held (deterministically parked in the shared
    /// pre-columns hold) through EACH transport; `signal_stop()` returns `Signalled` without waiting
    /// for either held operation or either join.
    ///
    /// The two transports' refusal proofs are deliberately asymmetric in TIMING, because
    /// axum and tonic close acceptance differently:
    ///
    /// - **HTTP proves refusal WHILE held.** Axum 0.8.9 drops its listening socket the instant graceful
    ///   shutdown is signalled, independent of drain, so a bounded HTTP refusal probe proves closure
    ///   while both the HTTP and gRPC operations are still parked in the shared hold.
    /// - **gRPC proves refusal only AFTER drain and join.** Tonic 0.14.6's
    ///   `serve_with_incoming_shutdown` keeps the gRPC listener fd open until every already-accepted
    ///   connection — including the held one — finishes draining, so a gRPC connect attempted while
    ///   held would merely time out (`Inconclusive`, never evidence). This test therefore performs NO
    ///   gRPC refusal probe while held: it releases the hold, lets the admitted gRPC `Run` stream drain
    ///   to a successful completion, awaits a successful `GrpcListenerJoin::join()` (`Ok(Ok(()))`), and
    ///   only THEN probes a fresh gRPC connection — deterministically refused once tonic has actually
    ///   dropped the listener fd.
    ///
    /// Releasing the shared hold also lets the admitted HTTP request drain to a successful completion
    /// (proving acceptance-close drains rather than cancels); both `HttpListenerJoin`/`GrpcListenerJoin`
    /// resolve `Ok(Ok(()))`.
    ///
    /// The only non-causal steps are the two bounded retry-until-refused probe loops (the HTTP one
    /// covering the inherent accept-loop/socket-drop race right after `signal_stop()`; the gRPC one
    /// covering the same kind of race right after the successful `GrpcListenerJoin::join()`); every
    /// other assertion here is a direct causal proof via channel/latch/join state — no sleep,
    /// elapsed-time threshold, or scheduler yield.
    #[tokio::test(flavor = "current_thread")]
    async fn transport_listeners_stop_without_transport_lifecycle() {
        let db = TemporaryDatabase::create("two-listener-stop");

        let (pre_columns_tx, pre_columns_rx) = std::sync::mpsc::channel::<()>();
        let pre_columns_hold = Arc::new(CapLatch::new(pre_columns_tx));
        // Left CLOSED: both held reads park here until the RAII guard or the explicit `open()` below
        // releases it. Constructed before any fallible step so a panic anywhere below still releases it.
        let _release_guard = OpenOnDrop(&pre_columns_hold);

        let mut read_hook = TestHook::default();
        read_hook.pre_columns_hold = Some(Arc::clone(&pre_columns_hold));

        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
        )
        .expect("service starts");

        let http_addr = probe_bind_required(
            "transport_listeners_stop_without_transport_lifecycle",
            "HTTP",
            None,
        );
        // Reprobed away from `http_addr`'s port (fix: distinct listener addresses, never a coincidental
        // collision on a just-released ephemeral port).
        let grpc_addr = probe_bind_required(
            "transport_listeners_stop_without_transport_lifecycle",
            "gRPC",
            Some(http_addr.port()),
        );

        let http_cfg = crate::HttpConfig {
            bind_addr: http_addr,
            allow_insecure_remote: false,
            max_response_bytes: 1_000_000,
            max_request_bytes: crate::http::DEFAULT_MAX_REQUEST_BYTES,
        };
        let grpc_cfg = GrpcConfig {
            bind_addr: grpc_addr,
            ..GrpcConfig::default()
        };

        // Eager startup: each bind completes and each non-async builder
        // subscribes before spawning, so a successful return proves two ready sockets and two
        // registered stop receivers without a readiness sleep/retry.
        let http_join = crate::listener::spawn_http_listener(Arc::clone(&service), http_cfg)
            .await
            .expect("the HTTP listener binds and starts");
        let grpc_join = spawn_grpc_listener(Arc::clone(&service), grpc_cfg)
            .await
            .expect("the gRPC listener binds and starts");

        // --- Admit and identify one held operation per transport. ---
        let http_request_bytes = post_query_request_bytes();
        let http_client = tokio::task::spawn_blocking(move || {
            let mut stream =
                std::net::TcpStream::connect(http_addr).expect("connect to the HTTP listener");
            stream
                .set_read_timeout(Some(Duration::from_secs(30)))
                .expect("set read timeout");
            stream
                .write_all(&http_request_bytes)
                .expect("write the HTTP request");
            stream.flush().expect("flush the HTTP request");
            let mut buf = Vec::new();
            stream
                .read_to_end(&mut buf)
                .expect("read the HTTP response");
            buf
        });

        // The first CapLatch arrival: starting the HTTP client alone before the gRPC client causally
        // identifies this arrival as HTTP. The receiver is handed back out of the
        // blocking closure so the SAME channel can be awaited a second time for the gRPC arrival.
        let pre_columns_rx = tokio::task::spawn_blocking(move || {
            pre_columns_rx
                .recv()
                .expect("the HTTP request arrives at the pre-columns latch");
            pre_columns_rx
        })
        .await
        .expect("the HTTP arrival wait joins");

        // Then the raw gRPC client: started only AFTER the HTTP arrival was
        // already consumed, so the SECOND CapLatch arrival below causally proves the real gRPC Run
        // passed listener acceptance, HTTP/2/gRPC decode, adapter dispatch, and admission, reaching the
        // same closed pre-columns hold.
        let grpc_client =
            tokio::task::spawn_blocking(move || run_grpc_client(grpc_addr, "RETURN 1 AS n"));

        tokio::task::spawn_blocking(move || {
            pre_columns_rx
                .recv()
                .expect("the gRPC request arrives at the pre-columns latch")
        })
        .await
        .expect("the gRPC arrival wait joins");

        // --- One signal, two definitive acceptance closures. ---
        assert_eq!(
            service.listener_control().signal_stop(),
            Ok(SignalStopOutcome::Signalled),
            "the one stop signal must publish successfully"
        );

        tokio::task::spawn_blocking(move || {
            probe_until_refused("HTTP", classify_http_probe_attempt, http_addr)
        })
        .await
        .expect("the bounded HTTP refusal probe joins");

        // Deliberately NO gRPC "refused while held" probe here: tonic 0.14.6's
        // `serve_with_incoming_shutdown` keeps the gRPC listener fd open until every already-accepted
        // connection — including the one still parked in the pre-columns hold below — finishes
        // draining. A fresh gRPC connect attempted in this window can enter the kernel backlog and
        // simply time out; that is `Inconclusive`, never refusal evidence, and this test treats every
        // `Inconclusive` as an immediate failure rather than folding silence into closure. The gRPC
        // refusal proof instead runs after the held Run drains and `GrpcListenerJoin::join()` succeeds
        // (below), when tonic has actually dropped the listener fd and refusal is deterministic. This
        // is the same axum-vs-tonic timing asymmetry documented on the test function itself.

        // --- Release, then prove both drains. ---
        pre_columns_hold.open();

        let http_response = http_client
            .await
            .expect("the HTTP blocking client task joins");
        let http_status_line = String::from_utf8_lossy(&http_response)
            .lines()
            .next()
            .unwrap_or_default()
            .to_owned();
        assert!(
            http_status_line.contains("200"),
            "the pre-signal admitted HTTP request must complete successfully after release, got \
             {http_status_line:?}"
        );

        let grpc_batches = grpc_client
            .await
            .expect("the gRPC blocking client task joins");
        assert_successful_run_sequence(&grpc_batches, &["n"]);

        // --- Join gRPC, THEN prove gRPC refusal is now deterministic. ---
        match grpc_join.join().await {
            Ok(Ok(())) => {}
            other => panic!(
                "expected both the outer Tokio join and the inner gRPC transport result to succeed, \
                 got {other:?}"
            ),
        }

        // Only now, after the successful join, has tonic dropped the listener fd: a fresh gRPC
        // connection attempt is deterministically refused, never merely delayed.
        tokio::task::spawn_blocking(move || {
            probe_until_refused("gRPC", classify_grpc_probe_attempt, grpc_addr)
        })
        .await
        .expect("the bounded post-join gRPC refusal probe joins");

        // --- Join HTTP last. ---
        match http_join.join().await {
            Ok(Ok(())) => {}
            other => panic!(
                "expected both the outer Tokio join and the inner HTTP transport result to succeed, \
                 got {other:?}"
            ),
        }

        drop(service);
    }

    /// Bind both listeners and get one request held in each.
    async fn one_request_held_on_each(
        service: &Arc<ExecutionService>,
        arrived: std::sync::mpsc::Receiver<()>,
    ) -> HeldWork {
        use crate::listener::Listener;

        let http = Listener::bind_http(Arc::clone(service), crate::HttpConfig::default()).await;
        let http = http.expect("HTTP binds");
        let grpc = Listener::bind_grpc(Arc::clone(service), GrpcConfig::default()).await;
        let grpc = grpc.expect("gRPC binds");

        let (http_addr, grpc_addr) = (http.bound_addr(), grpc.bound_addr());
        let request = post_query_request_bytes();
        let http_client = tokio::task::spawn_blocking(move || {
            let mut stream = std::net::TcpStream::connect(http_addr).expect("connect");
            stream
                .set_read_timeout(Some(Duration::from_secs(30)))
                .expect("set read timeout");
            stream.write_all(&request).expect("write");
            let mut response = Vec::new();
            stream.read_to_end(&mut response).expect("read");
            response
        });
        let grpc_client =
            tokio::task::spawn_blocking(move || run_grpc_client(grpc_addr, "RETURN 1 AS n"));
        tokio::task::spawn_blocking(move || {
            for _ in 0..2 {
                arrived
                    .recv_timeout(Duration::from_secs(30))
                    .expect("a held request arrives");
            }
        })
        .await
        .expect("both arrive");

        HeldWork {
            http,
            grpc,
            http_client,
            grpc_client,
        }
    }

    struct HeldWork {
        http: crate::Listener,
        grpc: crate::Listener,
        http_client: tokio::task::JoinHandle<Vec<u8>>,
        grpc_client: tokio::task::JoinHandle<Vec<proto::RowBatch>>,
    }

    /// The listeners, no longer watched, end once their requests have.
    async fn listeners_end(service: &Arc<ExecutionService>) {
        // The servers are no longer watched; each gives up its handle on the service as it ends.
        let give_up = std::time::Instant::now() + Duration::from_secs(30);
        while Arc::strong_count(service) > 1 {
            assert!(
                std::time::Instant::now() < give_up,
                "a listener never ended"
            );
            tokio::task::yield_now().await;
        }
    }

    #[test]
    fn both_listeners_holding_work_time_out_under_one_deadline() {
        crate::hosted::bounded(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(async {
                    use crate::listener::ListenerOutcome;

                    let db = TemporaryDatabase::create("two-listener-deadline");
                    let (arrived_tx, arrived) = std::sync::mpsc::channel::<()>();
                    let hold = Arc::new(CapLatch::new(arrived_tx));
                    let _release = OpenOnDrop(&hold);
                    let mut read_hook = TestHook::default();
                    read_hook.pre_columns_hold = Some(Arc::clone(&hold));
                    let service = ExecutionService::start_with_test_hooks(
                        db.clone(),
                        ServerConfig::default(),
                        read_hook,
                        WriterHook::default(),
                    )
                    .expect("service starts");
                    let held = one_request_held_on_each(&service, arrived).await;

                    assert_eq!(
                        service.listener_control().signal_stop(),
                        Ok(SignalStopOutcome::Signalled)
                    );
                    let deadline = std::time::Instant::now() + Duration::from_millis(200);
                    assert_eq!(
                        held.http.join_until(deadline).await,
                        ListenerOutcome::TimedOut
                    );
                    assert_eq!(
                        held.grpc.join_until(deadline).await,
                        ListenerOutcome::TimedOut
                    );

                    hold.open();
                    let response = held.http_client.await.expect("HTTP client");
                    assert!(String::from_utf8_lossy(&response).starts_with("HTTP/1.1 200"));
                    let batches = held.grpc_client.await.expect("gRPC client");
                    assert_successful_run_sequence(&batches, &["n"]);
                    listeners_end(&service).await;
                });
        });
    }

    #[test]
    fn a_stopping_listener_keeps_a_connection_whose_call_outlasts_the_client_limit() {
        crate::hosted::bounded(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(async {
                    use crate::listener::ListenerOutcome;

                    const LIMIT: Duration = Duration::from_millis(200);
                    let db = TemporaryDatabase::create("held-call-stop");
                    let (arrived_tx, arrived) = std::sync::mpsc::channel::<()>();
                    let hold = Arc::new(CapLatch::new(arrived_tx));
                    let _release = OpenOnDrop(&hold);
                    let mut read_hook = TestHook::default();
                    read_hook.pre_columns_hold = Some(Arc::clone(&hold));
                    let config = ServerConfig {
                        slow_client_timeout: LIMIT,
                        ..ServerConfig::default()
                    };
                    let service = ExecutionService::start_with_test_hooks(
                        db.clone(),
                        config,
                        read_hook,
                        WriterHook::default(),
                    )
                    .expect("service starts");
                    let held = one_request_held_on_each(&service, arrived).await;

                    assert_eq!(
                        service.listener_control().signal_stop(),
                        Ok(SignalStopOutcome::Signalled)
                    );
                    // The client says nothing while its call is held, for many times the limit.
                    let deadline = std::time::Instant::now() + LIMIT * 8;
                    assert_eq!(
                        held.grpc.join_until(deadline).await,
                        ListenerOutcome::TimedOut,
                        "a connection with a call in flight was closed"
                    );

                    hold.open();
                    let batches = held.grpc_client.await.expect("gRPC client");
                    assert_successful_run_sequence(&batches, &["n"]);
                    held.http_client.await.expect("HTTP client");
                    held.http.join_until(deadline + LIMIT * 8).await;
                    listeners_end(&service).await;
                });
        });
    }

    #[test]
    fn a_hosted_shutdown_reports_both_holding_transports_as_timed_out() {
        crate::hosted::bounded(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(async {
                    use crate::listener::ListenerOutcome;

                    let db = TemporaryDatabase::create("two-listener-hosted");
                    let (arrived_tx, arrived) = std::sync::mpsc::channel::<()>();
                    let hold = Arc::new(CapLatch::new(arrived_tx));
                    let _release = OpenOnDrop(&hold);
                    let mut read_hook = TestHook::default();
                    read_hook.pre_columns_hold = Some(Arc::clone(&hold));
                    let mut options = crate::HostedOptions::default();
                    options.deadlines.reader_drain = Duration::from_millis(200);
                    options.deadlines.transport_join = Duration::from_millis(200);
                    let service = ExecutionService::start_hooked(
                        db.clone(),
                        ServerConfig::default(),
                        read_hook,
                        WriterHook::default(),
                        Lifecycle::new(),
                        Some(options),
                    )
                    .expect("hosted start");
                    let held = one_request_held_on_each(&service, arrived).await;

                    let outcome =
                        crate::shutdown_hosted(&service, Some(held.http), Some(held.grpc))
                            .await
                            .expect("report");
                    assert_eq!(outcome.http, Some(ListenerOutcome::TimedOut));
                    assert_eq!(outcome.grpc, Some(ListenerOutcome::TimedOut));
                    assert_eq!(
                        outcome.report.release_status(),
                        Some(crate::ReleaseStatus::NotCompleted),
                        "the held reads keep the database"
                    );
                    assert!(!outcome.clean());

                    // The connections are cut: neither call is answered, though both reads are held.
                    let response = held.http_client.await.expect("HTTP client");
                    assert_eq!(String::from_utf8_lossy(&response), "");
                    assert!(held.grpc_client.await.is_err(), "the call went on");
                    hold.open();
                    let give_up = std::time::Instant::now() + Duration::from_secs(30);
                    while service.active_reads() > 0 {
                        assert!(std::time::Instant::now() < give_up, "a read went on");
                        tokio::task::yield_now().await;
                    }
                    listeners_end(&service).await;
                });
        });
    }

    // ==============================================================================================
    // Phase 5 Slice 20.2-S3v — the A3 cross-transport five-state observation matrix: native
    // `ExecutionService`/`Lifecycle` introspection, in-process HTTP `/health`, and in-process
    // protobuf `Health` must exhaustively agree at `Running`, `Draining`, `Stopping`,
    // `Stopped`, and `Failed`.
    // Each of the five states is observed through all three views.
    // ==============================================================================================

    use axum::body::to_bytes;
    use bytes::{Buf, BytesMut};
    use http_body::Body as HttpBody;
    use http_body_util::Full;
    use tower::ServiceExt as _;

    use crate::lifecycle::{
        Lifecycle, LifecycleState, ShutdownActionError, ShutdownActions, ShutdownCoordinator,
        ShutdownFailure, ShutdownResult, ShutdownStep, ShutdownStepOutcome, TestEvent, TestGate,
    };
    use crate::{HttpAdapter, ServiceState};
    use grax_wire::{from_json, WireServiceState};

    /// A deadlock failsafe ONLY — never ordering/state evidence. Every checkpoint below is proven by
    /// a real `TestEvent`/`TestGate` arrival or a joined thread result, never by this timeout expiring.
    const S3V_FAILSAFE: Duration = Duration::from_secs(10);

    /// Block (a plain synchronous call, safe here: nothing else needs this current-thread runtime's
    /// attention while waiting) until `rx` yields the expected `TestEvent::StatePublished(expected)`,
    /// skipping every other event kind. Panics — rather than silently timing out — if `expected` never
    /// arrives, since a timeout is a deadlock failsafe, not evidence that the state was never reached.
    fn recv_until_state(rx: &std::sync::mpsc::Receiver<TestEvent>, expected: LifecycleState) {
        loop {
            match rx.recv_timeout(S3V_FAILSAFE) {
                Ok(TestEvent::StatePublished(state)) if state == expected => return,
                Ok(_other) => continue,
                Err(_) => panic!(
                    "timed out waiting for TestEvent::StatePublished({expected:?}): the real \
                     coordinator must genuinely publish this state"
                ),
            }
        }
    }

    /// Assert `service.state()` and the coordinator's own shared `lifecycle.state()` both equal
    /// `expected`, using the SAME `ServiceState::from(LifecycleState)` conversion production code
    /// uses (Phase 5 Slice 20.2-S3g) rather than a second hand-written table.
    fn assert_native_state(
        service: &ExecutionService,
        lifecycle: &Lifecycle,
        expected: LifecycleState,
    ) {
        assert_eq!(
            lifecycle.state(),
            expected,
            "the coordinator's own shared Lifecycle must report {expected:?}"
        );
        assert_eq!(
            service.state(),
            ServiceState::from(expected),
            "ExecutionService::state() must report the same {expected:?}"
        );
    }

    /// Drive a real in-process `GET /health` through `HttpAdapter::into_router()` (no socket bind)
    /// and return the decoded response's wire state. Asserts `200 OK` and the current `WIRE_VERSION`.
    async fn http_health_state(service: Arc<ExecutionService>) -> WireServiceState {
        let app = HttpAdapter::new(service, 1_000_000, crate::http::DEFAULT_MAX_REQUEST_BYTES)
            .into_router();
        let request = http::Request::builder()
            .header("host", "localhost")
            .method("GET")
            .uri("/health")
            .body(axum::body::Body::empty())
            .expect("build /health request");
        let response = app.oneshot(request).await.expect("router responds");
        assert_eq!(
            response.status(),
            http::StatusCode::OK,
            "HTTP /health must be 200"
        );
        let bytes = to_bytes(response.into_body(), 1_000_000)
            .await
            .expect("collect /health response body");
        let health: WireHealthResponse =
            from_json(std::str::from_utf8(&bytes).expect("utf8 /health body"))
                .expect("decode /health response");
        assert_eq!(
            health.format_version, WIRE_VERSION,
            "HTTP health format version"
        );
        health.state
    }

    /// Drive a real in-process protobuf `Health` RPC through `GrpcAdapter::into_service()` (no
    /// socket bind), following the exact framing/deframing algorithm
    /// `tests/support/grpc.rs::GrpcCall` uses (that module is compiled only into the external
    /// integration-test crate and is unreachable from this in-crate unit test). Returns the decoded,
    /// validated `proto::ServiceState` discriminant — never an unchecked raw `i32` comparison.
    async fn grpc_health_state(service: Arc<ExecutionService>) -> proto::ServiceState {
        let tower_service = GrpcAdapter::new(service, GrpcConfig::default()).into_service();
        let request_msg = proto::AdminRequest {
            format_version: WIRE_VERSION.0,
        };
        let payload = request_msg.encode_to_vec();
        let mut framed = BytesMut::with_capacity(5 + payload.len());
        framed.extend_from_slice(&[0]);
        framed.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        framed.extend_from_slice(&payload);
        let request = http::Request::builder()
            .method("POST")
            .version(http::Version::HTTP_2)
            .uri("/grax.v1.Grax/Health")
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(Full::new(framed.freeze()))
            .expect("build gRPC Health request");
        let response = tower_service
            .oneshot(request)
            .await
            .expect("gRPC service responds (Infallible)");
        assert_eq!(
            response.status(),
            http::StatusCode::OK,
            "gRPC Health always answers with HTTP 200 (the gRPC status rides the trailers)"
        );
        let (parts, body) = response.into_parts();
        let mut body = Box::pin(body);
        let mut buf = BytesMut::new();
        let mut messages: Vec<Bytes> = Vec::new();
        // `Trailers` is the normal end of a streamed/unary response; `CleanEof` is the trailers-only
        // shape for a pre-first-byte error (the `grpc-status` then lives in the initial response
        // headers instead, per gRPC framing — see `tests/support/grpc.rs`'s module doc). A mid-stream
        // transport error, an unparseable non-data/non-trailers frame, or leftover undecoded bytes are
        // all hard failures here, never silently folded into success.
        enum BodyEnd {
            Trailers(http::HeaderMap),
            CleanEof,
        }
        let end = loop {
            if buf.len() >= 5 {
                assert_eq!(
                    buf[0], 0,
                    "the server sent a compressed gRPC message; this test client only decodes \
                     uncompressed messages"
                );
                let len =
                    u32::from_be_bytes(buf[1..5].try_into().expect("4 length bytes")) as usize;
                if buf.len() >= 5 + len {
                    buf.advance(5);
                    messages.push(buf.split_to(len).freeze());
                    continue;
                }
            }
            match std::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await {
                Some(Ok(frame)) => match frame.into_data() {
                    Ok(data) => buf.extend_from_slice(&data),
                    Err(frame) => {
                        let trailers = frame.into_trailers().unwrap_or_else(|_| {
                            panic!("a gRPC frame was neither data nor trailers")
                        });
                        break BodyEnd::Trailers(trailers);
                    }
                },
                Some(Err(e)) => panic!("gRPC Health response body errored before completion: {e}"),
                None => break BodyEnd::CleanEof,
            }
        };
        assert!(
            buf.is_empty(),
            "trailing/truncated bytes remained after the gRPC response body ended: {} byte(s)",
            buf.len()
        );
        let status = match &end {
            BodyEnd::Trailers(trailers) if trailers.contains_key("grpc-status") => {
                Status::from_header_map(trailers)
                    .expect("a parseable grpc-status in the response trailers")
            }
            BodyEnd::Trailers(_) | BodyEnd::CleanEof => Status::from_header_map(&parts.headers)
                .expect(
                "a trailers-only response's grpc-status must be in the initial response headers",
            ),
        };
        assert_eq!(
            status.code(),
            Code::Ok,
            "gRPC Health must succeed: {:?}",
            status.message()
        );
        assert_eq!(
            messages.len(),
            1,
            "gRPC Health returns exactly one HealthResponse message, got {}",
            messages.len()
        );
        let response =
            proto::HealthResponse::decode(messages[0].clone()).expect("decode HealthResponse");
        assert_eq!(
            response.format_version, WIRE_VERSION.0,
            "gRPC health format version"
        );
        proto::ServiceState::try_from(response.state).expect("a known ServiceState discriminant")
    }

    /// Prove native, HTTP, and protobuf agree at `expected` — before, between, and after the two
    /// sequential transport calls — so the observation is one stable checkpoint, not two unrelated
    /// samples that merely happened to agree.
    async fn assert_health_checkpoint(
        service: &Arc<ExecutionService>,
        lifecycle: &Lifecycle,
        expected_lifecycle: LifecycleState,
        expected_wire: WireServiceState,
        expected_proto: proto::ServiceState,
    ) {
        assert_native_state(service, lifecycle, expected_lifecycle);
        let observed_wire = http_health_state(Arc::clone(service)).await;
        assert_native_state(service, lifecycle, expected_lifecycle);
        assert_eq!(
            observed_wire, expected_wire,
            "HTTP /health state mismatch at {expected_lifecycle:?}"
        );
        let observed_proto = grpc_health_state(Arc::clone(service)).await;
        assert_native_state(service, lifecycle, expected_lifecycle);
        assert_eq!(
            observed_proto, expected_proto,
            "gRPC Health state mismatch at {expected_lifecycle:?}"
        );
    }

    /// Drives one real service through the real `ShutdownCoordinator` (a
    /// synthetic, state-observation-only action table — NOT the production D7 action bodies S3s
    /// already proves) to `Running -> Draining -> Stopping -> Stopped`, then drives a second real
    /// service through a minimal single injected action failure to terminal `Failed`. At each of the
    /// five checkpoints, native `ExecutionService`/`Lifecycle` introspection, in-process HTTP
    /// `/health`, and in-process protobuf `Health` are proven to agree. `Draining`
    /// and `Stopping` are held by explicit `TestGate`s reached only after their authoritative
    /// `TestEvent::StatePublished` events, so neither checkpoint races the coordinator moving past it.
    #[tokio::test]
    async fn native_http_and_grpc_health_observe_all_five_lifecycle_states() {
        // --- Fixture 1: Running -> Draining -> Stopping -> Stopped. ---
        let close_admission_gate = TestGate::new();
        let join_writer_gate = TestGate::new();

        let (events_tx, events_rx) = std::sync::mpsc::channel::<TestEvent>();
        let lifecycle = Lifecycle::new_with_test_event_sender(events_tx);
        let observed_lifecycle = lifecycle.clone();

        let close_admission_gate_action = Arc::clone(&close_admission_gate);
        let join_writer_gate_action = Arc::clone(&join_writer_gate);
        let actions = ShutdownActions::new(
            Box::new(|| Ok(())), // StopListeners
            Box::new(move || {
                // Core has already published `Draining` before invoking this action.
                close_admission_gate_action.enter();
                Ok(())
            }), // CloseAdmission
            Box::new(|| Ok(())), // CancelWork
            Box::new(|| Ok(())), // FinishCommits
            Box::new(|| Ok(())), // StopScheduler
            Box::new(|| Ok(())), // DrainReaders
            Box::new(move || {
                // Core has already published `Stopping` (after slot 6) before invoking this action.
                join_writer_gate_action.enter();
                Ok(())
            }), // JoinWriter
            Box::new(|| Ok(())), // JoinLog
            Box::new(|| Ok(())), // ReleaseBackend
        );
        let coordinator = ShutdownCoordinator::new(lifecycle, actions);

        let db = TemporaryDatabase::create("s3v-health-matrix-success");
        let service = ExecutionService::start_with_test_hooks_and_shutdown_coordinator(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
            coordinator,
        )
        .expect("service starts");

        // Panic-safe cleanup insurance ONLY (never ordering proof): opens both gates on any unwind so
        // a failed assertion can never strand the coordinator thread.
        struct GateRelease(Arc<TestGate>, Arc<TestGate>);
        impl Drop for GateRelease {
            fn drop(&mut self) {
                self.0.open();
                self.1.open();
            }
        }
        let _release_guard = GateRelease(
            Arc::clone(&close_admission_gate),
            Arc::clone(&join_writer_gate),
        );

        // Checkpoint 1: Running (no coordinator thread exists yet, so this state cannot move).
        assert_health_checkpoint(
            &service,
            &observed_lifecycle,
            LifecycleState::Running,
            WireServiceState::Running,
            proto::ServiceState::Running,
        )
        .await;

        let shutdown_service = Arc::clone(&service);
        let shutdown_thread = std::thread::spawn(move || shutdown_service.shutdown());

        // Checkpoint 2: Draining, held at the slot-2 gate.
        recv_until_state(&events_rx, LifecycleState::Draining);
        close_admission_gate.wait_until_arrived();
        assert_health_checkpoint(
            &service,
            &observed_lifecycle,
            LifecycleState::Draining,
            WireServiceState::Draining,
            proto::ServiceState::Draining,
        )
        .await;
        close_admission_gate.open();

        // Checkpoint 3: Stopping, held at the slot-7 gate.
        recv_until_state(&events_rx, LifecycleState::Stopping);
        join_writer_gate.wait_until_arrived();
        assert_health_checkpoint(
            &service,
            &observed_lifecycle,
            LifecycleState::Stopping,
            WireServiceState::Stopping,
            proto::ServiceState::Stopping,
        )
        .await;
        join_writer_gate.open();

        // Checkpoint 4: terminal Stopped, after the joined result.
        recv_until_state(&events_rx, LifecycleState::Stopped);
        let shutdown_result = shutdown_thread.join().expect("shutdown thread joins");
        assert_eq!(shutdown_result, ShutdownResult::Stopped);
        assert_health_checkpoint(
            &service,
            &observed_lifecycle,
            LifecycleState::Stopped,
            WireServiceState::Stopped,
            proto::ServiceState::Stopped,
        )
        .await;
        drop(service);

        // --- Fixture 2: a minimal single injected failure to terminal Failed. A normal and a failed
        // terminal cannot occur on one monotonic lifecycle, so this fixture gets its own service. ---
        let (events_tx2, events_rx2) = std::sync::mpsc::channel::<TestEvent>();
        let lifecycle2 = Lifecycle::new_with_test_event_sender(events_tx2);
        let observed_lifecycle2 = lifecycle2.clone();
        let actions2 = ShutdownActions::new(
            Box::new(|| Ok(())), // StopListeners
            Box::new(|| {
                Err(ShutdownActionError::new(
                    "S3v synthetic health projection failure",
                ))
            }), // CloseAdmission
            Box::new(|| Ok(())), // CancelWork
            Box::new(|| Ok(())), // FinishCommits
            Box::new(|| Ok(())), // StopScheduler
            Box::new(|| Ok(())), // DrainReaders
            Box::new(|| Ok(())), // JoinWriter
            Box::new(|| Ok(())), // JoinLog
            Box::new(|| Ok(())), // ReleaseBackend
        );
        let coordinator2 = ShutdownCoordinator::new(lifecycle2, actions2);

        let db2 = TemporaryDatabase::create("s3v-health-matrix-failed");
        let service2 = ExecutionService::start_with_test_hooks_and_shutdown_coordinator(
            db2.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
            coordinator2,
        )
        .expect("service starts");

        let shutdown_service2 = Arc::clone(&service2);
        let shutdown_thread2 = std::thread::spawn(move || shutdown_service2.shutdown());
        recv_until_state(&events_rx2, LifecycleState::Failed);
        let shutdown_result2 = shutdown_thread2.join().expect("shutdown thread joins");
        match &shutdown_result2 {
            ShutdownResult::Failed(failure) => {
                assert_eq!(
                    failure.step,
                    ShutdownStep::CloseAdmission,
                    "the injected CloseAdmission error must be the recorded first failure"
                );
            }
            other => panic!("expected ShutdownResult::Failed, got {other:?}"),
        }

        // Checkpoint 5: terminal Failed.
        assert_health_checkpoint(
            &service2,
            &observed_lifecycle2,
            LifecycleState::Failed,
            WireServiceState::Failed,
            proto::ServiceState::Failed,
        )
        .await;
        drop(service2);
    }

    // ==============================================================================================
    // Phase 5 Slice 20.2-S3w — the A4 retained-handle terminal readability proof: after a REAL
    // listener-based shutdown (real bound sockets, the real production nine-slot coordinator, real
    // slot-9 backend-claim release), a caller that still holds the original `Arc<ExecutionService>`
    // must be able to build FRESH in-process `HttpAdapter`/`GrpcAdapter` instances and read the
    // terminal state correctly — while a fresh connection attempt to the now-closed listener socket
    // is definitively refused.
    // The test composes S3k's real listeners with S3v's retained-handle health
    // drivers.
    // ==============================================================================================

    use std::collections::HashMap;

    use crate::ServerWriteError;

    /// Two fixtures over separate real databases and listener pairs, each
    /// starting real HTTP/gRPC listeners, driving the real default nine-slot coordinator through
    /// `crate::runtime_bridge::shutdown_and_join`, and — only after both listener joins and a
    /// definitive post-join refusal probe — proving native `ExecutionService::state()`, a fresh
    /// in-process HTTP `/health`, and a fresh in-process gRPC `Health` all still report the
    /// intended terminal state through the retained Arc. Closed sockets and retained in-process
    /// handles are proven to be genuinely distinct paths. S3r already proves native readability
    /// without listeners; S3v already proves cross-transport readability without real listeners;
    /// this test is the first to combine both.
    #[tokio::test(flavor = "current_thread")]
    async fn retained_native_http_and_grpc_handles_report_stopped_and_failed_after_listener_join() {
        // --- Fixture 1: clean Stopped after real listeners and real slot 9. ---
        let db = TemporaryDatabase::create("s3w-retained-stopped");
        // `start_with_test_hooks` with default hooks still selects the real production
        // `default_shutdown_coordinator` (mirrors the plain public startup constructor exactly) —
        // used here instead of that bare constructor because this crate's own source-scan gate
        // (`listeners_never_call_execution_service_start`) forbids that exact call text appearing
        // anywhere in this file, comments included.
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("service starts through the production default coordinator");
        let lifecycle = service.shutdown_coordinator().lifecycle();

        let http_addr = probe_bind_required(
            "retained_native_http_and_grpc_handles_report_stopped_and_failed_after_listener_join",
            "HTTP",
            None,
        );
        let grpc_addr = probe_bind_required(
            "retained_native_http_and_grpc_handles_report_stopped_and_failed_after_listener_join",
            "gRPC",
            Some(http_addr.port()),
        );
        let http_cfg = crate::HttpConfig {
            bind_addr: http_addr,
            allow_insecure_remote: false,
            max_response_bytes: 1_000_000,
            max_request_bytes: crate::http::DEFAULT_MAX_REQUEST_BYTES,
        };
        let grpc_cfg = GrpcConfig {
            bind_addr: grpc_addr,
            ..GrpcConfig::default()
        };
        let http_join = crate::listener::spawn_http_listener(Arc::clone(&service), http_cfg)
            .await
            .expect("the HTTP listener binds and starts");
        let grpc_join = spawn_grpc_listener(Arc::clone(&service), grpc_cfg)
            .await
            .expect("the gRPC listener binds and starts");

        let outcome = match crate::runtime_bridge::shutdown_and_join(
            Arc::clone(&service),
            Some(http_join),
            Some(grpc_join),
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(_) => panic!(
                "the bridge must complete via the normal coordinator-completed path, never the \
                 spawn_blocking JoinError path"
            ),
        };

        assert_eq!(outcome.shutdown, ShutdownResult::Stopped);
        match outcome.http {
            Some(Ok(Ok(()))) => {}
            other => panic!("expected the HTTP listener to join successfully, got {other:?}"),
        }
        match outcome.grpc {
            Some(Ok(Ok(()))) => {}
            other => panic!("expected the gRPC listener to join successfully, got {other:?}"),
        }

        let barriers = service.shutdown_coordinator().barriers();
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());
        assert!(barriers
            .iter()
            .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));
        assert_eq!(barriers[8].step, ShutdownStep::ReleaseBackend);
        assert!(!db.is_serving(), "slot 9 must have released the claim");

        tokio::task::spawn_blocking(move || {
            probe_until_refused("HTTP", classify_http_probe_attempt, http_addr)
        })
        .await
        .expect("the bounded HTTP post-join refusal probe joins");
        tokio::task::spawn_blocking(move || {
            probe_until_refused("gRPC", classify_grpc_probe_attempt, grpc_addr)
        })
        .await
        .expect("the bounded gRPC post-join refusal probe joins");

        // The novel retained-handle assertion: fresh adapters over the still-retained Arc, built
        // only after the coordinator, slot-9 release, listener joins, and refusal evidence are all
        // complete.
        assert_health_checkpoint(
            &service,
            &lifecycle,
            LifecycleState::Stopped,
            WireServiceState::Stopped,
            proto::ServiceState::Stopped,
        )
        .await;
        drop(service);

        // --- Fixture 2: real Failed after real listeners and real slot 9. ---
        let db2 = TemporaryDatabase::create("s3w-retained-failed");

        // The established S3p seam: poison `start_log` BEFORE installing it as a writer hook,
        // under `catch_unwind` on THIS test thread (never the writer thread), so the real
        // `grax-writer` OS thread unwinds outside the per-job pipeline's own catch boundary — an
        // honest whole-thread panic, not a caught per-job fault.
        let poisoned_start_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let poison_target = Arc::clone(&poisoned_start_log);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _guard = poison_target.lock().unwrap();
            panic!("grax-server test: deterministically poisoning S3w's start_log seam");
        }));
        assert!(
            poisoned_start_log.is_poisoned(),
            "the start_log mutex must be poisoned before it is installed as a writer hook"
        );
        let writer_hook = WriterHook {
            start_log: Some(poisoned_start_log),
            ..WriterHook::default()
        };

        let service2 = ExecutionService::start_with_test_hooks(
            db2.clone(),
            ServerConfig::default(),
            TestHook::default(),
            writer_hook,
        )
        .expect("service starts through the production default coordinator");
        let lifecycle2 = service2.shutdown_coordinator().lifecycle();

        let http_addr2 = probe_bind_required(
            "retained_native_http_and_grpc_handles_report_stopped_and_failed_after_listener_join",
            "HTTP",
            None,
        );
        let grpc_addr2 = probe_bind_required(
            "retained_native_http_and_grpc_handles_report_stopped_and_failed_after_listener_join",
            "gRPC",
            Some(http_addr2.port()),
        );
        let http_cfg2 = crate::HttpConfig {
            bind_addr: http_addr2,
            allow_insecure_remote: false,
            max_response_bytes: 1_000_000,
            max_request_bytes: crate::http::DEFAULT_MAX_REQUEST_BYTES,
        };
        let grpc_cfg2 = GrpcConfig {
            bind_addr: grpc_addr2,
            ..GrpcConfig::default()
        };
        let http_join2 = crate::listener::spawn_http_listener(Arc::clone(&service2), http_cfg2)
            .await
            .expect("the HTTP listener binds and starts");
        let grpc_join2 = spawn_grpc_listener(Arc::clone(&service2), grpc_cfg2)
            .await
            .expect("the gRPC listener binds and starts");

        // Submit one real registered write: the poisoned start_log panics the whole `grax-writer`
        // OS thread BEFORE the per-job pipeline's own catch_unwind, so this future observes the
        // existing disconnected-responder classification — deterministic proof the writer thread
        // has unwound.
        let write_result = service2
            .execute_write("CREATE (:S3wFailedReadability)".to_string(), HashMap::new())
            .await;
        assert!(
            matches!(write_result, Err(ServerWriteError::Internal)),
            "an unwound writer thread must drop the response sender unsent: {write_result:?}"
        );

        let outcome2 = match crate::runtime_bridge::shutdown_and_join(
            Arc::clone(&service2),
            Some(http_join2),
            Some(grpc_join2),
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(_) => panic!(
                "the bridge must complete via the normal coordinator-completed path, never the \
                 spawn_blocking JoinError path"
            ),
        };

        match &outcome2.shutdown {
            ShutdownResult::Failed(ShutdownFailure { step, .. }) => {
                assert_eq!(*step, ShutdownStep::JoinWriter);
            }
            other => panic!("expected ShutdownResult::Failed at JoinWriter, got {other:?}"),
        }
        match outcome2.http {
            Some(Ok(Ok(()))) => {}
            other => panic!("expected the HTTP listener to join successfully, got {other:?}"),
        }
        match outcome2.grpc {
            Some(Ok(Ok(()))) => {}
            other => panic!("expected the gRPC listener to join successfully, got {other:?}"),
        }

        let barriers2 = service2.shutdown_coordinator().barriers();
        let steps2: Vec<_> = barriers2.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps2, ShutdownStep::ALL.to_vec());
        assert_eq!(barriers2[6].step, ShutdownStep::JoinWriter);
        assert!(matches!(
            barriers2[6].outcome,
            ShutdownStepOutcome::Failed(_)
        ));
        assert_eq!(barriers2[8].step, ShutdownStep::ReleaseBackend);
        assert_eq!(barriers2[8].outcome, ShutdownStepOutcome::Completed);
        assert!(!db2.is_serving(), "slot 9 must have released the claim");

        tokio::task::spawn_blocking(move || {
            probe_until_refused("HTTP", classify_http_probe_attempt, http_addr2)
        })
        .await
        .expect("the bounded HTTP post-join refusal probe joins");
        tokio::task::spawn_blocking(move || {
            probe_until_refused("gRPC", classify_grpc_probe_attempt, grpc_addr2)
        })
        .await
        .expect("the bounded gRPC post-join refusal probe joins");

        assert_health_checkpoint(
            &service2,
            &lifecycle2,
            LifecycleState::Failed,
            WireServiceState::Failed,
            proto::ServiceState::Failed,
        )
        .await;
        drop(service2);
    }

    /// The ADR-037 fallback must be reachable for a plan the wire format cannot represent.
    ///
    /// A query's plan depth is not bounded by `MAX_NESTING_DEPTH`, so a sufficiently deep `PROFILE`
    /// plan fails the checked terminal conversion. On the **write** lane the mutation has already
    /// committed, so the only truthful answer is `Committed` — reporting an error would imply a
    /// rollback that did not happen. On the **read** lane there is no mutation to acknowledge, so the
    /// same failure is returned as its typed error.
    ///
    /// The response cap is deliberately generous, so this proves the CONVERSION path, not the
    /// size-cap path that `grpc_commit_truthfulness_committed_fallback` already covers.
    #[test]
    fn over_deep_plan_falls_back_to_committed_only_on_the_write_lane() {
        use crate::resolver::{OwnedEntityNames, ResolvedStatementOutcome};
        use grax_core::{
            MemoryGovernor, PublicPlanDocument, PublicPlanNode, PublicPlanProfile, StatementOutcome,
        };
        use std::time::Duration;

        // Every node carries a profile, so this is a real PROFILE plan. An unprofiled tree would be
        // an EXPLAIN, which production always classifies onto the read lane — pairing one with the
        // write lane would construct an unreachable state, and could pass even if only unprofiled
        // plans were validated.
        fn chain(remaining: usize) -> PublicPlanNode {
            PublicPlanNode {
                id: remaining as u64,
                name: "Nested".to_owned(),
                args: vec![],
                children: (remaining > 0)
                    .then(|| chain(remaining - 1))
                    .into_iter()
                    .collect(),
                profile: Some(PublicPlanProfile {
                    rows: 1,
                    work: 2,
                    time_coarse: Duration::from_nanos(3),
                }),
            }
        }

        let governor = MemoryGovernor::new(1 << 20);
        let resolved = |depth: usize| ResolvedStatementOutcome {
            outcome: StatementOutcome::Plan {
                plan: PublicPlanDocument {
                    segments: vec![chain(depth)],
                },
            },
            names: Ok(OwnedEntityNames::empty(&governor).expect("an empty name table")),
        };

        let over_deep = grax_wire::MAX_NESTING_DEPTH + 1;
        let cap = 1 << 20;
        let handle = test_query_handle();
        let expected_handle = proto::wire_query_handle_to_proto(&handle);

        // Write lane: already committed, so the truthful answer is the acknowledgement.
        let write = build_write_terminal(resolved(over_deep), "write", cap, &handle)
            .expect("a committed write-lane profile falls back rather than erroring");
        assert_eq!(write.handle, Some(expected_handle.clone()));
        assert!(
            matches!(write.body, Some(proto::row_batch::Body::Committed(_))),
            "an over-deep committed write-lane plan must fall back to Committed, got {:?}",
            write.body
        );

        // Read lane (a read-PROFILE): nothing to acknowledge, so it is a typed error.
        assert_eq!(
            build_write_terminal(resolved(over_deep), "read", cap, &handle)
                .expect_err("a read-lane plan has no mutation to acknowledge"),
            grax_core::ErrorCode::InvalidArgument,
            "a read-lane over-deep plan is a typed error, never Committed"
        );

        // The fallback is triggered by the depth violation, not by the lane: a plan within the limit
        // still delivers its detail on the write lane.
        let shallow = build_write_terminal(resolved(3), "write", cap, &handle)
            .expect("a plan within the limit converts");
        assert_eq!(shallow.handle, Some(expected_handle));
        assert!(
            matches!(shallow.body, Some(proto::row_batch::Body::Plan(_))),
            "a representable plan is delivered in full, got {:?}",
            shallow.body
        );
    }

    /// An honest but unrepresentable partial PROFILE plan must not make a failure undecodable.
    ///
    /// ADR-064's partial plan is optional detail; the failure's code and sanitized message are the
    /// definitive part. Emitting an over-deep plan would leave `consume_proto_failure` rejecting the
    /// whole detail, so the plan is dropped and the failure still decodes.
    #[test]
    fn over_deep_partial_plan_is_dropped_so_the_failure_still_decodes() {
        use grax_wire::{
            consume_proto_failure, WireErrorCode, WirePlanDocument, WirePlanNode, WirePlanProfile,
        };

        fn chain(remaining: usize) -> WirePlanNode {
            WirePlanNode {
                id: remaining as u64,
                name: "Nested".to_owned(),
                args: vec![],
                children: (remaining > 0)
                    .then(|| chain(remaining - 1))
                    .into_iter()
                    .collect(),
                profile: Some(WirePlanProfile {
                    rows: 1,
                    work: 2,
                    time_coarse: "3".to_owned(),
                }),
            }
        }

        fn detail_of(status: &Status) -> proto::ErrorDetail {
            <proto::ErrorDetail as prost::Message>::decode(status.details())
                .expect("the status carries a decodable ErrorDetail")
        }

        let over_deep = WirePlanDocument {
            segments: vec![chain(grax_wire::MAX_NESTING_DEPTH + 1)],
        };
        let status = status_for(ErrorCode::ResourceLimit, "req-1", Some(&over_deep));
        let detail = detail_of(&status);
        assert!(
            detail.partial_plan.is_none(),
            "an unrepresentable partial plan is dropped, not emitted"
        );

        // The definitive part survives, and the whole detail still decodes through the P6 seam.
        let failure = consume_proto_failure(&detail)
            .expect("a failure with the plan dropped is still decodable");
        assert_eq!(failure.code, WireErrorCode::ResourceLimit);
        assert_eq!(failure.message, ErrorCode::ResourceLimit.public_message());
        assert!(failure.partial_plan.is_none());

        // A representable plan is still delivered in full.
        let within = WirePlanDocument {
            segments: vec![chain(3)],
        };
        let kept = detail_of(&status_for(
            ErrorCode::ResourceLimit,
            "req-2",
            Some(&within),
        ));
        assert!(kept.partial_plan.is_some(), "a bounded plan is preserved");
        assert_eq!(
            consume_proto_failure(&kept)
                .expect("a bounded partial plan decodes")
                .partial_plan,
            Some(within)
        );
    }
}
