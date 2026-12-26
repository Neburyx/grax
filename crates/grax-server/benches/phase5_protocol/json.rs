//! The in-process HTTP/JSON adapter runner (21c-S13).
//!
//! [`run_json`] builds the REAL `POST /query` router (`grax_server::router`, no socket bind) over the
//! fixture's own service, JSON-encodes 21c-S11's `LogicalWorkload::to_json_request()`'s `WireRequest`,
//! drives it through the router in-process via `tower::ServiceExt::oneshot` (the SAME pattern
//! `crates/grax-server/tests/phase5_gate.rs`'s own `post_query`/`post_query_response` helpers already
//! use), collects the raw response bytes, and decodes them back into rows. It returns a
//! [`JsonRunResult`] carrying the SAME single-column-integer logical fact (`row_count`, `returned_key`)
//! 21c-S12's direct runner already extracts — decoded straight off the wire as a [`grax_wire::WireCell`],
//! never converted to a `grax_core::ResultCell` (that conversion exists for the SERVER's own
//! request-decode direction, not this client-side response-decode direction) — plus `request_bytes`/
//! `response_bytes`, the JSON encode/decode byte accounting this story's acceptance requires.
//!
//! **No socket/listener is involved** (a deliberate, stated boundary): `grax_server::router` returns a
//! plain `axum::Router` (a `tower::Service`); `.oneshot(request)` drives it entirely in-process, with no
//! `TcpListener`/`serve_http` call anywhere — the SAME "no real socket listener" boundary
//! `phase5_gate.rs`'s own HTTP tests already establish for the production HTTP surface.

use super::workload::LogicalWorkload;
use std::sync::Arc;

/// Comfortably above `grax_wire::MIN_RESPONSE_BYTES` (64) and this workload's own tiny single-int
/// response.
const MAX_RESPONSE_BYTES: usize = 4096;

/// The JSON adapter leg's outcome: the SAME logical fact 21c-S12's direct runner extracts, plus the
/// JSON-specific encode/decode byte accounting this story's acceptance requires — present ONLY on this
/// leg, never on S12's `DirectRunResult`, proving this is a genuinely separate observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct JsonRunResult {
    pub(crate) row_count: usize,
    pub(crate) returned_key: i64,
    /// The JSON-encoded request body's byte length.
    pub(crate) request_bytes: usize,
    /// The raw JSON response body's byte length, before decoding.
    pub(crate) response_bytes: usize,
}

/// Drives the workload's JSON request through the real in-process `/query` router.
pub(crate) fn run_json(
    service: &Arc<grax_server::ExecutionService>,
    runtime: &tokio::runtime::Runtime,
    workload: &LogicalWorkload,
) -> JsonRunResult {
    let request = workload.to_json_request();
    let encoded = grax_wire::to_json(&request.wire).expect("encoding the JSON request succeeds");
    let request_bytes = encoded.len();

    let router = grax_server::router(Arc::clone(service), MAX_RESPONSE_BYTES);
    let (status, body_bytes) = runtime.block_on(async {
        let http_request = axum::http::Request::builder()
            .header("host", "localhost")
            .method("POST")
            .uri("/query")
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(encoded))
            .expect("building the HTTP request succeeds");
        let response = tower::ServiceExt::oneshot(router, http_request)
            .await
            .expect("the in-process router responds");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collecting the response body succeeds");
        (status, bytes.to_vec())
    });
    assert_eq!(
        status,
        axum::http::StatusCode::OK,
        "the JSON point-lookup request must succeed"
    );
    let response_bytes = body_bytes.len();

    let decoded =
        grax_wire::decode_response(&body_bytes).expect("decoding the JSON response succeeds");
    let (row_count, returned_key) = match decoded.body {
        grax_wire::WireResponseBody::Rows { rows, .. } => {
            assert_eq!(
                rows.len(),
                1,
                "the point-lookup workload expects exactly one row, got {rows:?}"
            );
            match &rows[0][..] {
                [grax_wire::WireCell::Int(i)] => (rows.len(), *i),
                other => panic!("expected a single Int cell, got {other:?}"),
            }
        }
        other => panic!("expected WireResponseBody::Rows, got {other:?}"),
    };

    JsonRunResult {
        row_count,
        returned_key,
        request_bytes,
        response_bytes,
    }
}
