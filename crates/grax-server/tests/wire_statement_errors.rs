//! Each error a statement can cause, produced by a real request on both transports: the status, the
//! whole answer, nothing of the statement, the store's path or the engine in it, and a store that a
//! failed statement left as it was.

#[path = "support/grpc.rs"]
mod grpc;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderMap, Request, StatusCode};
use grax_server::{router, ExecutionService, GrpcAdapter, GrpcConfig, ServerConfig};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    decode_error_response, decode_index_list, decode_terminal_envelope, proto, to_json,
    WireEffectiveDeadline, WireErrorCode, WireErrorResponse, WireExecutionMode,
    WireFramingPreference, WireIndexState, WireQueryHandle, WireRequest, WireTerminalBody,
    WireTerminalEnvelope, WIRE_VERSION,
};
use prost::Message as _;
use tower::ServiceExt as _;

/// A word that failing statements carry in their names and values, which no answer may repeat.
const MARKER: &str = "Zq7Marker";

/// Text of the engine, of its types and of a failure's own description.
const INTERNAL: [&str; 6] = ["rocksdb", "RocksDB", "NodeId", "EdgeId", "span", "grax_"];

/// What the store holds before every failing statement.
const SEED: [&str; 4] = [
    "CREATE INDEX ON :Idx(v)",
    "CREATE (:Item {name: 'a'})-[:LINKS]->(:Hub)",
    "CREATE (:Big {v: 9223372036854775807})",
    "CREATE (:Big {v: 9223372036854775807})",
];

/// What a failed statement could have changed, read back beside the schema and the index list.
const CONTENTS: [&str; 2] = ["MATCH (n) RETURN n", "MATCH ()-[r]->() RETURN r"];

/// The deadline an admitted statement is given when it asks for none, in milliseconds.
const DEADLINE_MS: u64 = 30_000;

/// Where a statement is turned away, which decides the shape of the two answers.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Turned {
    /// Before admission: an error document.
    AtTheDoor,
    /// While it runs: over HTTP the terminal of its handle, over gRPC a failed status.
    Running,
    /// After a read has sent its column names: as `Running` over HTTP, but over gRPC the call
    /// succeeds and the error is the terminal record inside the stream.
    Reading,
}

/// What both transports answer for one error.
struct Failure {
    code: WireErrorCode,
    proto_code: proto::ErrorCode,
    http: StatusCode,
    grpc: tonic::Code,
    message: &'static str,
}

struct Store {
    service: Arc<ExecutionService>,
    app: axum::Router,
    path: String,
    _database: OwnedTemporaryDatabase<grax::Database>,
    _authority: TemporaryCleanupAuthority,
}

impl Store {
    async fn start(label: &str) -> Store {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(label).unwrap());
        let path = authority.path().unwrap().display().to_string();
        let database =
            OwnedTemporaryDatabase::create(&authority, |path| grax::Database::create(path))
                .unwrap();
        let service =
            ExecutionService::start(database.handle().clone(), ServerConfig::default()).unwrap();
        let app = router(Arc::clone(&service), 1024 * 1024);
        let store = Store {
            service,
            app,
            path,
            _database: database,
            _authority: authority,
        };
        for statement in SEED {
            let (status, _, body) = store
                .post(statement, WireExecutionMode::Auto, &handle())
                .await;
            assert!(status.is_success(), "{statement}: {status} {body}");
        }
        store.indexes_online().await;
        store
    }

    /// Waits for the index builder, so that the values of the indexed property are checked and
    /// the index list no longer changes.
    async fn indexes_online(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let body = self.get("/indexes").await;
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

    async fn get(&self, uri: &str) -> String {
        let request = Request::get(uri)
            .header(header::HOST, "localhost")
            .body(Body::empty())
            .unwrap();
        let response = self.app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{uri}");
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    async fn post(
        &self,
        statement: &str,
        mode: WireExecutionMode,
        handle: &WireQueryHandle,
    ) -> (StatusCode, HeaderMap, String) {
        let request = WireRequest {
            query_handle: handle.clone(),
            requested_deadline: None,
            statement: statement.to_owned(),
            params: BTreeMap::new(),
            mode,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let request = Request::post("/query")
            .header(header::HOST, "localhost")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(to_json(&request).unwrap()))
            .unwrap();
        let response = self.app.clone().oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        let bytes = to_bytes(body, usize::MAX).await.unwrap();
        (
            parts.status,
            parts.headers,
            String::from_utf8(bytes.to_vec()).unwrap(),
        )
    }

    async fn run(
        &self,
        statement: &str,
        mode: WireExecutionMode,
        handle: &WireQueryHandle,
    ) -> grpc::GrpcOutcome {
        let mode = match mode {
            WireExecutionMode::Auto => proto::ExecutionMode::Auto,
            WireExecutionMode::Read => proto::ExecutionMode::Read,
            WireExecutionMode::Write => proto::ExecutionMode::Write,
        };
        let request = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: statement.to_owned(),
            parameters: Vec::new(),
            mode: mode as i32,
            query_handle: Some(proto::wire_query_handle_to_proto(handle)),
            requested_deadline: None,
        };
        let adapter = GrpcAdapter::new(Arc::clone(&self.service), GrpcConfig::default());
        grpc::call_message_with_header(adapter, "Run", &request, "host", "localhost").await
    }

    /// The nodes, the relationships, the names and the indexes the store knows.
    async fn contents(&self) -> Vec<String> {
        let mut contents = Vec::new();
        for statement in CONTENTS {
            let handle = handle();
            let (status, _, body) = self.post(statement, WireExecutionMode::Read, &handle).await;
            assert_eq!(status, StatusCode::OK, "{statement}: {body}");
            contents.push(body.replace(handle.as_str(), ""));
        }
        contents.push(self.get("/schema").await);
        contents.push(self.get("/indexes").await);
        contents
    }

    fn assert_silent(&self, what: &str, answer: &str) {
        for text in INTERNAL.iter().copied().chain([MARKER, self.path.as_str()]) {
            assert!(!answer.contains(text), "{what} shows {text:?}: {answer}");
        }
    }

    /// `statement` fails with `failure` over both transports and changes nothing.
    async fn refuses(
        &self,
        statement: &str,
        mode: WireExecutionMode,
        turned: Turned,
        failure: &Failure,
    ) {
        let what: String = statement.chars().take(100).collect();
        let before = self.contents().await;

        let handle = handle();
        let (status, headers, body) = self.post(statement, mode, &handle).await;
        assert_eq!(status, failure.http, "{what}: {body}");
        self.assert_silent(&what, &body);
        self.assert_silent(&what, &format!("{headers:?}"));
        match turned {
            Turned::AtTheDoor => {
                let expected = WireErrorResponse {
                    format_version: WIRE_VERSION,
                    code: failure.code,
                    message: failure.message.to_owned(),
                    partial_plan: None,
                };
                assert_eq!(
                    decode_error_response(body.as_bytes()).unwrap(),
                    expected,
                    "{what}"
                );
                assert_eq!(body, to_json(&expected).unwrap(), "{what}");
            }
            Turned::Running | Turned::Reading => {
                let expected = WireTerminalEnvelope {
                    format_version: WIRE_VERSION,
                    handle: Some(handle),
                    effective_deadline: Some(WireEffectiveDeadline {
                        timeout_ms: DEADLINE_MS,
                        clamped: false,
                    }),
                    body: WireTerminalBody::Error {
                        code: failure.code,
                        message: failure.message.to_owned(),
                    },
                };
                assert_eq!(
                    decode_terminal_envelope(body.as_bytes()).unwrap(),
                    expected,
                    "{what}"
                );
                assert_eq!(body, to_json(&expected).unwrap(), "{what}");
            }
        }

        let handle = self::handle();
        let outcome = self.run(statement, mode, &handle).await;
        assert!(outcome.request_id.is_some(), "{what}");
        assert_ne!(outcome.status_source, grpc::StatusSource::Synthesized);
        for message in &outcome.messages {
            self.assert_silent(&what, &String::from_utf8_lossy(message));
        }
        if turned == Turned::Reading {
            assert_eq!(outcome.status, tonic::Code::Ok, "{what}");
            assert_eq!(outcome.grpc_message, None, "{what}");
            assert_eq!(outcome.details, None, "{what}");
            assert_terminal(&what, &outcome, &handle, failure);
        } else {
            assert!(outcome.messages.is_empty(), "{what}");
            self.assert_status(&what, outcome, failure);
        }

        assert_eq!(self.contents().await, before, "{what} changed the store");
    }

    /// A failed gRPC status: its code, its message and the whole of its details.
    fn assert_status(&self, what: &str, outcome: grpc::GrpcOutcome, failure: &Failure) {
        assert_eq!(outcome.status, failure.grpc, "{what}");
        assert_eq!(
            outcome.grpc_message.as_deref(),
            Some(failure.message),
            "{what}"
        );
        let details = outcome.details.expect("a typed failure carries details");
        self.assert_silent(what, &String::from_utf8_lossy(&details));
        let expected = proto::ErrorDetail {
            format_version: WIRE_VERSION.0,
            code: failure.proto_code as i32,
            message: failure.message.to_owned(),
            partial_plan: None,
        };
        assert_eq!(
            proto::ErrorDetail::decode(details).unwrap(),
            expected,
            "{what}"
        );
    }

    async fn close(self) {
        grax_server::shutdown(Arc::clone(&self.service))
            .await
            .unwrap();
        drop(self.app);
        drop(self.service);
        self._database.close().unwrap();
    }
}

/// One record of column names, then the terminal record that holds the error.
fn assert_terminal(
    what: &str,
    outcome: &grpc::GrpcOutcome,
    handle: &WireQueryHandle,
    failure: &Failure,
) {
    let records = outcome.decode_all::<proto::RowBatch>();
    let [header, last] = records.as_slice() else {
        panic!("{what}: not a header and a terminal: {records:?}");
    };
    assert!(
        matches!(header.body, Some(proto::row_batch::Body::Header(_))),
        "{what}: {header:?}"
    );
    let Some(proto::row_batch::Body::Terminal(terminal)) = &last.body else {
        panic!("{what}: no terminal record: {last:?}");
    };
    assert_eq!(terminal.format_version, WIRE_VERSION.0, "{what}");
    assert_eq!(
        terminal.handle,
        Some(proto::wire_query_handle_to_proto(handle)),
        "{what}"
    );
    assert_eq!(
        terminal
            .effective_deadline
            .as_ref()
            .map(|deadline| (deadline.timeout_ms, deadline.clamped)),
        Some((DEADLINE_MS, false)),
        "{what}"
    );
    let Some(proto::terminal_envelope::Body::Error(error)) = &terminal.body else {
        panic!("{what}: not an error: {terminal:?}");
    };
    assert_eq!(
        (error.code, error.message.as_str()),
        (failure.proto_code as i32, failure.message),
        "{what}"
    );
}

fn handle() -> WireQueryHandle {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let mut bytes = [0; 16];
    bytes[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    WireQueryHandle::from_bytes(bytes)
}

/// Runs each of `statements` in `auto` mode against one store.
async fn each_refused(label: &str, statements: &[&str], turned: Turned, failure: Failure) {
    let store = Store::start(label).await;
    for statement in statements {
        store
            .refuses(statement, WireExecutionMode::Auto, turned, &failure)
            .await;
    }
    store.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_statement_that_does_not_parse_is_a_syntax_error() {
    each_refused(
        "wire-syntax",
        &[
            "CREATE (:Zq7Marker) THIS @",
            "CREATE (:Item {name: 'Zq7Marker",
            "CREATE (:Zq7Marker) MATCH (n) RETURN n",
        ],
        Turned::AtTheDoor,
        Failure {
            code: WireErrorCode::SyntaxError,
            proto_code: proto::ErrorCode::SyntaxError,
            http: StatusCode::BAD_REQUEST,
            grpc: tonic::Code::InvalidArgument,
            message: "The statement is not valid.",
        },
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_clause_that_is_not_supported_is_refused_at_the_door() {
    each_refused(
        "wire-unsupported",
        &[
            "MERGE (n:Zq7Marker)",
            "OPTIONAL MATCH (n:Zq7Marker) RETURN n",
        ],
        Turned::AtTheDoor,
        unsupported(),
    )
    .await;
}

fn unsupported() -> Failure {
    Failure {
        code: WireErrorCode::UnsupportedStatement,
        proto_code: proto::ErrorCode::UnsupportedStatement,
        http: StatusCode::BAD_REQUEST,
        grpc: tonic::Code::Unimplemented,
        message: "The statement uses an unsupported feature.",
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_variable_that_was_never_bound_is_undefined() {
    each_refused(
        "wire-undefined",
        &[
            "CREATE (:Zq7Marker) RETURN Zq7Marker",
            "MATCH (n:Item) SET n.name = Zq7Marker",
        ],
        Turned::Running,
        Failure {
            code: WireErrorCode::UndefinedVariable,
            proto_code: proto::ErrorCode::UndefinedVariable,
            http: StatusCode::BAD_REQUEST,
            grpc: tonic::Code::InvalidArgument,
            message: "The statement references an undefined variable.",
        },
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_function_that_does_not_exist_is_unknown() {
    each_refused(
        "wire-function",
        &["CREATE (:Item) RETURN Zq7Marker(1)", "RETURN Zq7Marker()"],
        Turned::Running,
        Failure {
            code: WireErrorCode::UnknownFunction,
            proto_code: proto::ErrorCode::UnknownFunction,
            http: StatusCode::BAD_REQUEST,
            grpc: tonic::Code::Unimplemented,
            message: "The statement references an unknown function.",
        },
    )
    .await;
}

fn invalid_query() -> Failure {
    Failure {
        code: WireErrorCode::InvalidQuery,
        proto_code: proto::ErrorCode::InvalidQuery,
        http: StatusCode::BAD_REQUEST,
        grpc: tonic::Code::InvalidArgument,
        message: "The query is not valid for this operation.",
    }
}

#[tokio::test(flavor = "current_thread")]
async fn an_aggregate_in_a_filter_is_an_invalid_query() {
    each_refused(
        "wire-aggregate",
        &["MATCH (Zq7Marker) WHERE count(Zq7Marker) > 1 DELETE Zq7Marker"],
        Turned::Running,
        invalid_query(),
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_write_in_read_mode_is_an_invalid_query() {
    let store = Store::start("wire-read-mode").await;
    store
        .refuses(
            "CREATE (:Zq7Marker)",
            WireExecutionMode::Read,
            Turned::AtTheDoor,
            &invalid_query(),
        )
        .await;
    store.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn index_ddl_in_read_mode_requires_auto_commit() {
    let store = Store::start("wire-read-ddl").await;
    let failure = Failure {
        code: WireErrorCode::DdlRequiresAutoCommit,
        proto_code: proto::ErrorCode::DdlRequiresAutoCommit,
        http: StatusCode::BAD_REQUEST,
        grpc: tonic::Code::FailedPrecondition,
        message: "Index DDL requires auto-commit.",
    };
    for statement in [
        "CREATE INDEX ON :Zq7Marker(Zq7Marker)",
        "DROP INDEX ON :Idx(v)",
    ] {
        store
            .refuses(
                statement,
                WireExecutionMode::Read,
                Turned::AtTheDoor,
                &failure,
            )
            .await;
    }
    store.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_parameter_that_was_not_sent_is_unknown() {
    each_refused(
        "wire-parameter",
        &[
            "CREATE (:Item {name: $Zq7Marker})",
            "MATCH (n:Item) WHERE n.name = $Zq7Marker RETURN n",
        ],
        Turned::Running,
        Failure {
            code: WireErrorCode::UnknownParameter,
            proto_code: proto::ErrorCode::UnknownParameter,
            http: StatusCode::BAD_REQUEST,
            grpc: tonic::Code::InvalidArgument,
            message: "A required query parameter was not provided.",
        },
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_value_of_the_wrong_kind_is_a_type_error() {
    each_refused(
        "wire-type",
        &[
            "MATCH (n:Item) CREATE (:Zq7Marker {of: n})",
            "MATCH (n:Item) SET n.Zq7Marker = 1 WITH n.name AS name SET name.x = 1",
        ],
        Turned::Running,
        Failure {
            code: WireErrorCode::TypeError,
            proto_code: proto::ErrorCode::TypeError,
            http: StatusCode::BAD_REQUEST,
            grpc: tonic::Code::InvalidArgument,
            message: "The operation encountered an incompatible value type.",
        },
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_sum_past_the_largest_integer_is_an_arithmetic_overflow() {
    let failure = Failure {
        code: WireErrorCode::ArithmeticOverflow,
        proto_code: proto::ErrorCode::ArithmeticOverflow,
        http: StatusCode::INTERNAL_SERVER_ERROR,
        grpc: tonic::Code::OutOfRange,
        message: "Checked arithmetic overflowed.",
    };
    let store = Store::start("wire-overflow").await;
    for (statement, turned) in [
        (
            "MATCH (Zq7Marker:Big) RETURN sum(Zq7Marker.v) AS total",
            Turned::Reading,
        ),
        (
            "MATCH (n:Big) WITH sum(n.v) AS total CREATE (:Zq7Marker {total: total})",
            Turned::Running,
        ),
    ] {
        store
            .refuses(statement, WireExecutionMode::Auto, turned, &failure)
            .await;
    }
    store.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_node_with_relationships_cannot_be_deleted() {
    each_refused(
        "wire-has-edges",
        &["MATCH (n:Item) CREATE (:Zq7Marker) DELETE n"],
        Turned::Running,
        Failure {
            code: WireErrorCode::NodeHasEdges,
            proto_code: proto::ErrorCode::NodeHasEdges,
            http: StatusCode::CONFLICT,
            grpc: tonic::Code::FailedPrecondition,
            message: "The node still has relationships; use detach delete.",
        },
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_value_an_index_cannot_hold_is_an_index_encoding_error() {
    let too_long = format!("CREATE (:Idx {{v: '{}'}})", MARKER.repeat(400));
    each_refused(
        "wire-index-value",
        &[
            "CREATE (:Zq7Marker) CREATE (:Idx {v: ['Zq7Marker']})",
            "MATCH (n:Item) SET n:Idx, n.v = ['Zq7Marker']",
            &too_long,
        ],
        Turned::Running,
        Failure {
            code: WireErrorCode::IndexEncodingError,
            proto_code: proto::ErrorCode::IndexEncodingError,
            http: StatusCode::BAD_REQUEST,
            grpc: tonic::Code::InvalidArgument,
            message: "An indexed value cannot be encoded.",
        },
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_relationship_to_a_deleted_node_has_a_missing_endpoint() {
    each_refused(
        "wire-endpoint",
        &["MATCH (n:Item) DETACH DELETE n CREATE (n)-[:LINKS]->(:Zq7Marker)"],
        Turned::Running,
        Failure {
            code: WireErrorCode::MissingEndpoint,
            proto_code: proto::ErrorCode::MissingEndpoint,
            http: StatusCode::BAD_REQUEST,
            grpc: tonic::Code::NotFound,
            message: "A relationship endpoint does not exist.",
        },
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_change_to_a_deleted_node_finds_no_node() {
    each_refused(
        "wire-node",
        &["MATCH (n:Item) DETACH DELETE n SET n.Zq7Marker = 1"],
        Turned::Running,
        Failure {
            code: WireErrorCode::NodeNotFound,
            proto_code: proto::ErrorCode::NodeNotFound,
            http: StatusCode::NOT_FOUND,
            grpc: tonic::Code::NotFound,
            message: "The requested node does not exist.",
        },
    )
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_change_to_a_deleted_relationship_finds_no_edge() {
    each_refused(
        "wire-edge",
        &["MATCH (:Item)-[r:LINKS]->() DELETE r SET r.Zq7Marker = 1"],
        Turned::Running,
        Failure {
            code: WireErrorCode::EdgeNotFound,
            proto_code: proto::ErrorCode::EdgeNotFound,
            http: StatusCode::NOT_FOUND,
            grpc: tonic::Code::NotFound,
            message: "The requested edge does not exist.",
        },
    )
    .await;
}
