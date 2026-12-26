//! What each transport answers once the store can no longer write: every refused request gets
//! `STORAGE_UNAVAILABLE`, with a message that says it was not applied.

#[path = "support/grpc.rs"]
mod grpc;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use grax_server::{router, ExecutionService, GrpcAdapter, GrpcConfig, ServerConfig};
use grax_storage::{FaultPlan, FaultStatusKind};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    decode_error_response, decode_index_list, decode_terminal_envelope, proto, to_json,
    WireErrorCode, WireExecutionMode, WireFramingPreference, WireIndexDdlRequest, WireIndexState,
    WireQueryHandle, WireRequest, WireTerminalBody, WIRE_VERSION,
};
use prost::Message as _;
use tower::ServiceExt as _;

const MESSAGE: &str = "The store cannot accept writes. This request was not applied.";
const ENGINE_TEXT: &str = "RefusedEngineText-51ab";

/// Statements that reach the store by different routes: a create, two changes of what a match
/// found, a profiled write and two schema changes.
const REFUSED: [&str; 6] = [
    "CREATE (:Item {name: 'b'})",
    "MATCH (n:Item) SET n.name = 'c'",
    "MATCH (n:Item) DETACH DELETE n",
    "PROFILE CREATE (:Item {name: 'd'})",
    "CREATE INDEX ON :Item(other)",
    "DROP INDEX ON :Item(name)",
];

struct Store {
    service: Arc<ExecutionService>,
    app: axum::Router,
    plan: FaultPlan,
    _authority: TemporaryCleanupAuthority,
}

impl Store {
    /// A served store holding one node and one index.
    async fn start(label: &str) -> Store {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(label).unwrap());
        let plan = FaultPlan::new();
        let storage = grax_storage::Database::create_with_fault_plan_for_test(
            authority.path().unwrap(),
            plan.clone(),
        )
        .unwrap();
        let database = grax::Database::from_storage_for_test(storage).unwrap();
        let service = ExecutionService::start(database, ServerConfig::default()).unwrap();
        let app = router(Arc::clone(&service), 1024 * 1024);
        let store = Store {
            service,
            app,
            plan,
            _authority: authority,
        };
        for statement in ["CREATE INDEX ON :Item(name)", "CREATE (:Item {name: 'a'})"] {
            let (status, body) = store.query(statement, handle()).await;
            assert!(status.is_success(), "{statement}: {status} {body}");
        }
        store.wait_for_index().await;
        store
    }

    /// Waits until the scheduler has built the index. The build commits on its own thread, and
    /// one that came after a fault was armed would take it in place of the test's write.
    async fn wait_for_index(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let (status, body) = self.send("GET", "/indexes", String::new()).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let list = decode_index_list(body.as_bytes()).unwrap();
            let states: Vec<_> = list.indexes.iter().map(|index| index.state).collect();
            if states.iter().all(|state| *state == WireIndexState::Online) {
                return;
            }
            assert!(Instant::now() < deadline, "the index stayed {states:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Fails one commit for want of space, after which the store refuses every write. The write
    /// that failed was not refused. The fault stands for a failure ahead of the engine's commit, so
    /// it keeps its own code; a failure of that commit itself would be answered
    /// `OUTCOME_UNKNOWN`.
    async fn stop_taking_writes(&self) {
        self.plan.arm_next_commit_failure_with_status(
            FaultStatusKind::Io,
            format!("IO error: No space left on device: {ENGINE_TEXT}"),
        );
        let (status, body) = self.query("CREATE (:Item {name: 'first'})", handle()).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        assert_eq!(failure(&body).0, WireErrorCode::IoError, "{body}");
    }

    async fn send(&self, method: &str, uri: &str, body: String) -> (StatusCode, String) {
        let request = Request::builder()
            .header("host", "localhost")
            .method(method)
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .unwrap();
        let response = self.app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }

    async fn query(&self, statement: &str, handle: WireQueryHandle) -> (StatusCode, String) {
        let request = WireRequest {
            query_handle: handle,
            requested_deadline: None,
            statement: statement.to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Auto,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        self.send("POST", "/query", to_json(&request).unwrap())
            .await
    }

    async fn run(&self, statement: &str, handle: &WireQueryHandle) -> grpc::GrpcOutcome {
        let request = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: statement.to_owned(),
            parameters: Vec::new(),
            mode: proto::ExecutionMode::Auto as i32,
            query_handle: Some(proto::wire_query_handle_to_proto(handle)),
            requested_deadline: None,
        };
        let adapter = GrpcAdapter::new(Arc::clone(&self.service), GrpcConfig::default());
        grpc::call_message(adapter, "Run", &request).await
    }
}

fn handle() -> WireQueryHandle {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let mut bytes = [0; 16];
    bytes[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    WireQueryHandle::from_bytes(bytes)
}

/// The code and message of a failed request's body: the terminal of an admitted statement, or the
/// error document of a request turned away before that.
fn failure(body: &str) -> (WireErrorCode, String) {
    if let Ok(error) = decode_error_response(body.as_bytes()) {
        return (error.code, error.message);
    }
    match decode_terminal_envelope(body.as_bytes()).unwrap().body {
        WireTerminalBody::Error { code, message } => (code, message),
        other => panic!("not a failure: {other:?}"),
    }
}

fn assert_refused(what: &str, status: StatusCode, body: &str) {
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{what}: {body}");
    let (code, message) = failure(body);
    assert_eq!(code, WireErrorCode::StorageUnavailable, "{what}");
    assert_eq!(message, MESSAGE, "{what}");
    assert!(!body.contains(ENGINE_TEXT), "{what}: {body}");
}

#[tokio::test(flavor = "current_thread")]
async fn a_refused_statement_is_unavailable_over_http() {
    let store = Store::start("refused-http").await;
    store.stop_taking_writes().await;
    for statement in REFUSED {
        let (status, body) = store.query(statement, handle()).await;
        assert_refused(statement, status, &body);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_refused_index_request_is_unavailable_on_the_admin_routes() {
    let store = Store::start("refused-admin").await;
    store.stop_taking_writes().await;
    for (method, property) in [("POST", "other"), ("DELETE", "name")] {
        let request = WireIndexDdlRequest {
            label: "Item".to_owned(),
            property: property.to_owned(),
            format_version: WIRE_VERSION,
        };
        let (status, body) = store
            .send(method, "/indexes", to_json(&request).unwrap())
            .await;
        assert_refused(method, status, &body);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_refused_statement_is_unavailable_over_grpc() {
    let store = Store::start("refused-grpc").await;
    store.stop_taking_writes().await;
    for statement in REFUSED {
        let outcome = store.run(statement, &handle()).await;
        assert_eq!(outcome.status, tonic::Code::Unavailable, "{statement}");
        assert_eq!(
            outcome.grpc_message.as_deref(),
            Some(MESSAGE),
            "{statement}"
        );
        let details = outcome.details.expect("a typed failure carries details");
        assert!(!String::from_utf8_lossy(&details).contains(ENGINE_TEXT));
        let detail = proto::ErrorDetail::decode(details).unwrap();
        assert_eq!(
            detail.code,
            proto::ErrorCode::StorageUnavailable as i32,
            "{statement}"
        );
        assert_eq!(detail.message, MESSAGE, "{statement}");
    }
}

/// A client that lost the answer to a saved write and sends it again must not be told that it was
/// not applied: the handle is refused before the store is asked.
#[tokio::test(flavor = "current_thread")]
async fn a_resent_copy_of_a_saved_write_is_refused_for_its_handle() {
    let store = Store::start("refused-resend").await;
    let statement = "CREATE (:Item {name: 'saved'})";
    let (over_http, over_grpc) = (handle(), handle());
    let (status, body) = store.query(statement, over_http.clone()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let saved = store.run(statement, &over_grpc).await;
    assert_eq!(saved.status, tonic::Code::Ok, "{:?}", saved.grpc_message);

    store.stop_taking_writes().await;

    let (status, body) = store.query(statement, over_http).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(failure(&body).0, WireErrorCode::InvalidArgument, "{body}");
    let resent = store.run(statement, &over_grpc).await;
    assert_eq!(resent.status, tonic::Code::InvalidArgument);

    // The same statement under a handle of its own is the one the store turns away.
    let (status, body) = store.query(statement, handle()).await;
    assert_refused(statement, status, &body);
}
