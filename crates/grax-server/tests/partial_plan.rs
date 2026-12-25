//! What each transport sends of the plan of a `PROFILE` that failed while running.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderMap, Request, StatusCode, Version};
use bytes::{BufMut as _, BytesMut};
use grax_server::{router, ExecutionService, GrpcAdapter, GrpcConfig, ServerConfig};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    decode_error_response, decode_terminal_envelope, proto, to_json, WireErrorCode,
    WireExecutionMode, WireFramingPreference, WireQueryHandle, WireRequest, WireTerminalBody,
    WIRE_VERSION,
};
use http_body_util::{BodyExt as _, Full};
use prost::Message as _;
use tower::ServiceExt as _;

const OMITTED: &str = "x-grax-partial-plan";

/// The least that a common client takes of headers or trailers on default settings: gRPC core and
/// grpc-java stop at 8 KiB, counted with 32 bytes for each field.
const CLIENT_HEADER_LIMIT: usize = 8 * 1024;

struct Server {
    service: Arc<ExecutionService>,
    _authority: TemporaryCleanupAuthority,
}

impl Server {
    /// A served store holding the one node that makes [`failing_profile`] fail while running.
    async fn start(label: &str) -> Server {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(label).unwrap());
        let database = grax::Database::create(authority.path().unwrap()).unwrap();
        let service = ExecutionService::start(database, ServerConfig::default()).unwrap();
        let server = Server {
            service,
            _authority: authority,
        };
        let (status, _, body) = server.post("CREATE (:P {x: 1})", 1024 * 1024).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        server
    }

    async fn post(
        &self,
        statement: &str,
        response_limit: usize,
    ) -> (StatusCode, HeaderMap, String) {
        self.post_framed(statement, response_limit, WireFramingPreference::Json)
            .await
    }

    async fn post_framed(
        &self,
        statement: &str,
        response_limit: usize,
        framing: WireFramingPreference,
    ) -> (StatusCode, HeaderMap, String) {
        let request = WireRequest {
            query_handle: handle(),
            requested_deadline: None,
            statement: statement.to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Write,
            framing,
            format_version: WIRE_VERSION,
        };
        let request = Request::builder()
            .header("host", "localhost")
            .method("POST")
            .uri("/query")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(to_json(&request).unwrap()))
            .unwrap();
        let app = router(Arc::clone(&self.service), response_limit);
        let response = app.oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        let body = to_bytes(body, usize::MAX).await.unwrap();
        let body = String::from_utf8(body.to_vec()).unwrap();
        (parts.status, parts.headers, body)
    }

    /// The trailers of a `Run` that fails.
    async fn run(&self, statement: &str) -> HeaderMap {
        let message = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: statement.to_owned(),
            parameters: Vec::new(),
            mode: proto::ExecutionMode::Write as i32,
            query_handle: Some(proto::wire_query_handle_to_proto(&handle())),
            requested_deadline: None,
        }
        .encode_to_vec();
        let mut framed = BytesMut::new();
        framed.put_u8(0);
        framed.put_u32(u32::try_from(message.len()).unwrap());
        framed.extend_from_slice(&message);
        let request = Request::builder()
            .header("host", "localhost")
            .method("POST")
            .version(Version::HTTP_2)
            .uri("/grax.v1.Grax/Run")
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(Full::new(framed.freeze()))
            .unwrap();
        let adapter = GrpcAdapter::new(Arc::clone(&self.service), GrpcConfig::default());
        let response = adapter.into_service().oneshot(request).await.unwrap();
        let collected = response.into_body().collect().await.unwrap();
        collected.trailers().expect("trailers").clone()
    }
}

fn handle() -> WireQueryHandle {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let mut bytes = [0; 16];
    bytes[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    WireQueryHandle::from_bytes(bytes)
}

/// A `PROFILE` that fails with a type error, with a plan that grows with `literals`.
fn failing_profile(literals: usize) -> String {
    let list: Vec<String> = (1..=literals).map(|i| i.to_string()).collect();
    format!(
        "PROFILE MATCH (n:P) WHERE n.x IN [{}] CREATE (:Y {{bad: n}})",
        list.join(", ")
    )
}

fn detail(trailers: &HeaderMap) -> (tonic::Status, proto::ErrorDetail) {
    let status = tonic::Status::from_header_map(trailers).expect("a gRPC status");
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    let detail = proto::ErrorDetail::decode(status.details()).expect("error detail");
    assert_eq!(detail.code, proto::ErrorCode::TypeError as i32);
    (status, detail)
}

/// The size of a header block as HTTP/2 counts it against a client's limit.
fn header_list_size(headers: &HeaderMap) -> usize {
    headers
        .iter()
        .map(|(name, value)| name.as_str().len() + value.len() + 32)
        .sum()
}

#[tokio::test]
async fn a_small_partial_plan_is_in_the_grpc_error() {
    let server = Server::start("partial-plan-grpc-small").await;
    let trailers = server.run(&failing_profile(3)).await;
    let (_, detail) = detail(&trailers);
    assert!(detail.partial_plan.is_some());
    assert!(!trailers.contains_key(OMITTED));
}

#[tokio::test]
async fn a_large_partial_plan_is_left_out_of_the_grpc_error_and_said_so() {
    let server = Server::start("partial-plan-grpc-large").await;
    for literals in [300, 2000] {
        let trailers = server.run(&failing_profile(literals)).await;
        let size = header_list_size(&trailers);
        assert!(
            size < CLIENT_HEADER_LIMIT,
            "{literals} literals: trailers of {size} bytes"
        );
        let (status, detail) = detail(&trailers);
        assert_eq!(detail.partial_plan, None, "{literals} literals");
        assert_eq!(status.message(), detail.message);
        assert_eq!(
            trailers.get(OMITTED).map(|value| value.as_bytes()),
            Some(&b"omitted"[..]),
            "{literals} literals"
        );
    }
}

#[tokio::test]
async fn the_largest_partial_plan_that_is_sent_fits_the_smallest_client_limit() {
    let server = Server::start("partial-plan-grpc-limit").await;
    let mut largest = None;
    for literals in 1..200 {
        let trailers = server.run(&failing_profile(literals)).await;
        let (status, detail) = detail(&trailers);
        if detail.partial_plan.is_none() {
            break;
        }
        largest = Some((header_list_size(&trailers), status.details().len()));
    }
    let (block, details) = largest.expect("some plan is sent");
    assert!(
        details > 3500,
        "a plan near the limit: details of {details} bytes"
    );
    assert!(block < CLIENT_HEADER_LIMIT, "trailers of {block} bytes");
}

#[tokio::test]
async fn a_failed_profile_under_ndjson_framing_is_a_json_error_with_its_plan() {
    let server = Server::start("partial-plan-http-ndjson").await;
    let (status, headers, body) = server
        .post_framed(
            &failing_profile(3),
            1024 * 1024,
            WireFramingPreference::Ndjson,
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(headers[header::CONTENT_TYPE], "application/json");
    let error = decode_error_response(body.as_bytes()).expect("an error response");
    assert!(error.partial_plan.is_some(), "{body}");
}

#[tokio::test]
async fn a_partial_plan_is_in_the_http_error() {
    let server = Server::start("partial-plan-http").await;
    let (status, headers, body) = server.post(&failing_profile(300), 1024 * 1024).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let error = decode_error_response(body.as_bytes()).expect("an error response");
    assert_eq!(error.code, WireErrorCode::TypeError);
    assert!(error.partial_plan.is_some(), "{body}");
    assert!(!headers.contains_key(OMITTED));
}

#[tokio::test]
async fn a_partial_plan_over_the_response_limit_is_left_out_over_http_and_said_so() {
    let server = Server::start("partial-plan-http-limit").await;
    let (status, headers, body) = server.post(&failing_profile(2000), 8 * 1024).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body.len() <= 8 * 1024);
    let terminal = decode_terminal_envelope(body.as_bytes()).expect("a terminal object");
    assert!(
        matches!(
            terminal.body,
            WireTerminalBody::Error {
                code: WireErrorCode::TypeError,
                ..
            }
        ),
        "{body}"
    );
    assert_eq!(
        headers.get(OMITTED).map(|value| value.as_bytes()),
        Some(&b"omitted"[..])
    );
}
