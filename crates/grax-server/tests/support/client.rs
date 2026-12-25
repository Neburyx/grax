//! A Phase-5-only client classifier for ADR-037/049 outcome tests.
//!
//! This deliberately lives under `tests/support`: production client classification is deferred to
//! Phase 6. The server answers `OUTCOME_UNKNOWN` only for a commit it cannot vouch for.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{header, Request as HttpRequest, StatusCode};
use grax_core::ErrorCode;
use grax_server::{router, ExecutionService};
use grax_wire::{
    from_json, to_json, WireCell, WireErrorResponse, WireExecutionMode, WireFramingPreference,
    WireQueryHandle, WireRequest, WireResponse, WIRE_VERSION,
};
use tower::ServiceExt as _;

use super::install_capture;

/// The write outcome visible to the test client.
#[derive(Clone, Debug, PartialEq)]
pub enum ClientWriteOutcome {
    /// A normal `200` response carried a definitive committed outcome.
    Committed(WireResponse),
    /// A typed server error response carried a definitive failure classification.
    Failed(ErrorCode),
    /// The response was lost after dispatch, so this client cannot know the definitive outcome.
    OutcomeUnknown,
}

/// An in-process client over the real server router.
pub struct TestClient {
    app: axum::Router,
    post_dispatch_transport_loss: bool,
}

impl TestClient {
    /// Build a client over `router(service, max_response_bytes)`.
    pub fn new(service: Arc<ExecutionService>, max_response_bytes: usize) -> Self {
        install_capture();
        Self {
            app: router(service, max_response_bytes),
            post_dispatch_transport_loss: false,
        }
    }

    /// Model transport loss after the write was dispatched by discarding the already-produced
    /// response. The server still reaches and records its own definitive outcome.
    pub fn with_post_dispatch_transport_loss(mut self) -> Self {
        self.post_dispatch_transport_loss = true;
        self
    }

    /// POST one JSON-framed write through the real router and classify the client-visible outcome.
    pub async fn post_write(
        &self,
        statement: impl Into<String>,
        params: BTreeMap<String, WireCell>,
    ) -> ClientWriteOutcome {
        let wire = WireRequest {
            query_handle: Self::next_query_handle(),
            requested_deadline: None,
            statement: statement.into(),
            params,
            mode: WireExecutionMode::Write,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let body = to_json(&wire).expect("encode test-client write request");
        let request = HttpRequest::builder()
            .header("host", "localhost")
            .method("POST")
            .uri("/query")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .expect("build test-client write request");
        let response = self
            .app
            .clone()
            .oneshot(request)
            .await
            .expect("the in-process router responds");

        if self.post_dispatch_transport_loss {
            // Dropping the already-produced response models a connection that was lost after dispatch:
            // the client must not infer either success or failure from a response it did not receive.
            drop(response);
            return ClientWriteOutcome::OutcomeUnknown;
        }

        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect test-client response body");
        let text = std::str::from_utf8(&bytes).expect("test-client response is UTF-8");
        if status == StatusCode::OK {
            ClientWriteOutcome::Committed(
                from_json(text).expect("decode definitive committed response"),
            )
        } else {
            let wire: WireErrorResponse =
                from_json(text).expect("decode definitive typed error response");
            match error_code_for_public_message(&wire.message) {
                ErrorCode::OutcomeUnknown => ClientWriteOutcome::OutcomeUnknown,
                code => ClientWriteOutcome::Failed(code),
            }
        }
    }

    fn next_query_handle() -> WireQueryHandle {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let mut bytes = [0; 16];
        bytes[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
        WireQueryHandle::from_bytes(bytes)
    }
}

/// Slice 16's wire error body intentionally carries only the stable sanitized message; its
/// machine-readable discriminant lands in Slice 17. This test-only client reverses that allowlist so
/// it can expose the requested `Failed(ErrorCode)` classification without changing `grax-wire`.
fn error_code_for_public_message(message: &str) -> ErrorCode {
    const CODES: [ErrorCode; 42] = [
        ErrorCode::SyntaxError,
        ErrorCode::UnsupportedStatement,
        ErrorCode::UnsupportedVersion,
        ErrorCode::ResourceLimit,
        ErrorCode::UndefinedVariable,
        ErrorCode::UnknownFunction,
        ErrorCode::InvalidQuery,
        ErrorCode::UnknownParameter,
        ErrorCode::InvalidArgument,
        ErrorCode::TypeError,
        ErrorCode::DdlRequiresAutoCommit,
        ErrorCode::RequestTooLarge,
        ErrorCode::WriteTooLarge,
        ErrorCode::ArithmeticOverflow,
        ErrorCode::CapacityError,
        ErrorCode::Cancelled,
        ErrorCode::DeadlineExceeded,
        ErrorCode::Busy,
        ErrorCode::DatabaseBusy,
        ErrorCode::SchedulerAlreadyRunning,
        ErrorCode::SchedulerPanicked,
        ErrorCode::AlreadyServing,
        ErrorCode::InvalidConfiguration,
        ErrorCode::UnsupportedFile,
        ErrorCode::MigrationRequired,
        ErrorCode::IoError,
        ErrorCode::CodecError,
        ErrorCode::Corruption,
        ErrorCode::NodeNotFound,
        ErrorCode::EdgeNotFound,
        ErrorCode::MissingEndpoint,
        ErrorCode::NodeHasEdges,
        ErrorCode::IndexEncodingError,
        ErrorCode::IndexAlreadyExists,
        ErrorCode::IndexNotFound,
        ErrorCode::IndexJobNotFound,
        ErrorCode::InternalError,
        ErrorCode::ResponseBufferOverflow,
        ErrorCode::SchedulerStopped,
        ErrorCode::StorageUnavailable,
        ErrorCode::NotPermitted,
        ErrorCode::OutcomeUnknown,
    ];

    CODES
        .into_iter()
        .find(|code| code.public_message() == message)
        .unwrap_or_else(|| {
            panic!("typed error response had an unknown public message: {message:?}")
        })
}
