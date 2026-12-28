//! What each transport answers when a commit fails without proving that nothing was written:
//! `OUTCOME_UNKNOWN`, with a message that says to check before repeating.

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
    decode_error_response, decode_index_list, decode_terminal_envelope, from_json, proto, to_json,
    WireErrorCode, WireExecutionMode, WireFramingPreference, WireIndexDdlRequest, WireIndexState,
    WireNdjsonRecord, WireQueryHandle, WireRequest, WireTerminalBody, WIRE_VERSION,
};
use prost::Message as _;
use tower::ServiceExt as _;

const MESSAGE: &str = "The outcome of the change is unknown. Check before repeating it.";
/// What the injected failure says for itself; no answer may carry it.
const ENGINE_TEXT: &str = "simulated failure after the commit applied";
const PANIC_TEXT: &str = "injected panic after the commit applied";

/// Statements that reach the store by different routes: a create, a change of what a match found, a
/// profiled write and two schema changes.
const STATEMENTS: [&str; 5] = [
    "CREATE (:Item {name: 'b'})",
    "MATCH (n:Item) SET n.name = 'c'",
    "PROFILE CREATE (:Item {name: 'd'})",
    "CREATE INDEX ON :Item(other)",
    "DROP INDEX ON :Item(name)",
];

/// The code in the detail of a failed gRPC call.
fn grpc_code(details: Option<prost::bytes::Bytes>) -> proto::ErrorCode {
    let details = details.expect("a typed failure carries details");
    let detail = proto::ErrorDetail::decode(details).expect("an error detail");
    proto::ErrorCode::try_from(detail.code).expect("a known code")
}

struct Store {
    service: Arc<ExecutionService>,
    app: axum::Router,
    plan: FaultPlan,
    _authority: TemporaryCleanupAuthority,
}

impl Store {
    /// A served store holding one node and two indexes.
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
        for statement in [
            "CREATE INDEX ON :Item(name)",
            "CREATE INDEX ON :Item(size)",
            "CREATE (:Item {name: 'a'})",
        ] {
            let (status, body) = store.query(statement, handle()).await;
            assert!(status.is_success(), "{statement}: {status} {body}");
        }
        store.indexes_online().await;
        store
    }

    /// Waits for the index builder to finish, so that the next commit, which the armed failure
    /// takes, is the test's own.
    async fn indexes_online(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let (status, body) = self.send("GET", "/indexes", String::new()).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let list = decode_index_list(body.as_bytes()).unwrap();
            if list
                .indexes
                .iter()
                .all(|index| index.state == WireIndexState::Online)
            {
                return;
            }
            assert!(Instant::now() < deadline, "{body}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    async fn send(&self, method: &str, uri: &str, body: String) -> (StatusCode, String) {
        let request = Request::builder()
            .header(header::HOST, "localhost")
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

    async fn query_ndjson(&self, statement: &str) -> (StatusCode, String) {
        let request = WireRequest {
            query_handle: handle(),
            requested_deadline: None,
            statement: statement.to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Auto,
            framing: WireFramingPreference::Ndjson,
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

fn assert_unknown(what: &str, status: StatusCode, body: &str) {
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{what}: {body}");
    let (code, message) = failure(body);
    assert_eq!(code, WireErrorCode::OutcomeUnknown, "{what}");
    assert_eq!(message, MESSAGE, "{what}");
    assert!(!body.contains(ENGINE_TEXT), "{what}: {body}");
}

#[tokio::test(flavor = "current_thread")]
async fn a_statement_whose_commit_applied_and_failed_is_unknown_over_http() {
    let store = Store::start("unknown-http").await;
    for statement in STATEMENTS {
        // The index a statement before asked for may still be building.
        store.indexes_online().await;
        store.plan.arm_after_commit_failure();
        let (status, body) = store.query(statement, handle()).await;
        assert_unknown(statement, status, &body);
    }
}

/// A write has no stream to head, also where NDJSON was asked for.
#[tokio::test(flavor = "current_thread")]
async fn a_write_asked_for_as_ndjson_answers_one_terminal_record() {
    let store = Store::start("unknown-ndjson").await;
    store.plan.arm_after_commit_failure();
    let (status, body) = store.query_ndjson(STATEMENTS[0]).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    let records: Vec<&str> = body.lines().collect();
    assert_eq!(records.len(), 1, "{body}");
    match from_json::<WireNdjsonRecord>(records[0]).unwrap() {
        WireNdjsonRecord::Terminal(envelope) => assert!(
            matches!(
                envelope.body,
                WireTerminalBody::Error {
                    code: WireErrorCode::OutcomeUnknown,
                    ..
                }
            ),
            "{body}"
        ),
        record => panic!("not a terminal: {record:?}"),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn an_index_request_whose_commit_applied_and_failed_is_unknown_on_the_admin_routes() {
    let store = Store::start("unknown-admin").await;
    for (method, property) in [("POST", "other"), ("DELETE", "size")] {
        let request = WireIndexDdlRequest {
            label: "Item".to_owned(),
            property: property.to_owned(),
            format_version: WIRE_VERSION,
        };
        store.indexes_online().await;
        store.plan.arm_after_commit_failure();
        let (status, body) = store
            .send(method, "/indexes", to_json(&request).unwrap())
            .await;
        assert_unknown(method, status, &body);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_statement_whose_commit_applied_and_failed_is_unknown_over_grpc() {
    let store = Store::start("unknown-grpc").await;
    for statement in STATEMENTS {
        // The index a statement before asked for may still be building.
        store.indexes_online().await;
        store.plan.arm_after_commit_failure();
        let outcome = store.run(statement, &handle()).await;
        assert_eq!(outcome.status, tonic::Code::Unknown, "{statement}");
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
            proto::ErrorCode::OutcomeUnknown as i32,
            "{statement}"
        );
    }
}

/// No result comes back from the commit at all: the writer's execution panics past it.
#[tokio::test(flavor = "current_thread")]
async fn a_statement_that_panicked_after_its_commit_is_unknown_on_every_route() {
    let store = Store::start("unknown-panic").await;
    for statement in STATEMENTS {
        store.indexes_online().await;
        store.plan.arm_after_commit_panic();
        let (status, body) = store.query(statement, handle()).await;
        assert_unknown(statement, status, &body);
        assert!(!body.contains(PANIC_TEXT), "{statement}: {body}");
    }
    for (method, property) in [("POST", "third"), ("DELETE", "size")] {
        let request = WireIndexDdlRequest {
            label: "Item".to_owned(),
            property: property.to_owned(),
            format_version: WIRE_VERSION,
        };
        store.indexes_online().await;
        store.plan.arm_after_commit_panic();
        let (status, body) = store
            .send(method, "/indexes", to_json(&request).unwrap())
            .await;
        assert_unknown(method, status, &body);
        assert!(!body.contains(PANIC_TEXT), "{method}: {body}");
    }
    store.indexes_online().await;
    store.plan.arm_after_commit_panic();
    let outcome = store.run("CREATE (:Item {name: 'e'})", &handle()).await;
    assert_eq!(outcome.status, tonic::Code::Unknown);
    assert_eq!(outcome.grpc_message.as_deref(), Some(MESSAGE));
    let details = outcome.details.expect("a typed failure carries details");
    assert!(!String::from_utf8_lossy(&details).contains(PANIC_TEXT));
}

/// A profiled schema change commits nothing, so an armed panic stays armed.
#[tokio::test(flavor = "current_thread")]
async fn a_profiled_schema_change_is_never_unknown() {
    let store = Store::start("unknown-profile-ddl").await;
    store.plan.arm_after_commit_panic();
    let (_, body) = store
        .query("PROFILE CREATE INDEX ON :Item(other)", handle())
        .await;
    assert_eq!(failure(&body).0, WireErrorCode::UnsupportedStatement);
}

/// A client that was told the outcome is unknown sends the write again once the store takes no
/// writes: it must not be told that the write was not applied, for it was.
#[tokio::test(flavor = "current_thread")]
async fn an_unknown_write_sent_again_to_a_store_that_takes_none_is_not_called_unapplied() {
    let store = Store::start("unknown-stopped").await;
    let statement = "CREATE (:Item {name: 'unknown'})";
    let (over_http, over_grpc) = (handle(), handle());
    store.plan.arm_after_commit_failure();
    let (status, body) = store.query(statement, over_http.clone()).await;
    assert_unknown("HTTP", status, &body);
    store.plan.arm_after_commit_failure();
    let outcome = store.run(statement, &over_grpc).await;
    assert_eq!(outcome.status, tonic::Code::Unknown);
    assert_eq!(grpc_code(outcome.details), proto::ErrorCode::OutcomeUnknown);

    // A commit that fails for want of space, after which the store refuses every write.
    store.plan.arm_next_commit_failure_with_status(
        FaultStatusKind::Io,
        format!("IO error: No space left on device: {ENGINE_TEXT}"),
    );
    let (status, body) = store.query("CREATE (:Item {name: 'full'})", handle()).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(failure(&body).0, WireErrorCode::IoError);

    let (status, body) = store.query(statement, over_http).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(failure(&body).0, WireErrorCode::InvalidArgument, "{body}");
    let resent = store.run(statement, &over_grpc).await;
    assert_eq!(resent.status, tonic::Code::InvalidArgument);
    assert_eq!(grpc_code(resent.details), proto::ErrorCode::InvalidArgument);

    let (status, body) = store.query(statement, handle()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(failure(&body).0, WireErrorCode::StorageUnavailable);
    let refused = store.run(statement, &handle()).await;
    assert_eq!(refused.status, tonic::Code::Unavailable);
    assert_eq!(
        grpc_code(refused.details),
        proto::ErrorCode::StorageUnavailable
    );

    let (status, body) = store
        .query("MATCH (n:Item {name: 'unknown'}) RETURN n.name", handle())
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body.matches("\"unknown\"").count(), 2, "{body}");
}

/// The write did not reach the engine's commit, so it keeps the failure's own code.
#[tokio::test(flavor = "current_thread")]
async fn a_statement_that_failed_ahead_of_the_commit_keeps_its_own_code() {
    let store = Store::start("unknown-before").await;
    for statement in STATEMENTS {
        store.plan.arm_next_commit_failure();
        let (status, body) = store.query(statement, handle()).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
        assert_eq!(failure(&body).0, WireErrorCode::IoError, "{statement}");
    }
}
