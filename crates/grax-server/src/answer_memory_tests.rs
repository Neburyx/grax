//! The memory a write's encoded answer holds, and what is answered where there is no room for it.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use grax::Database;
use grax_core::{ErrorCode, MemoryOwner, PropMap, Value};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    decode_error_response, decode_response, proto, to_json, WireEffectiveDeadline, WireErrorCode,
    WireExecutionMode, WireFramingPreference, WireQueryHandle, WireRequest, WireResponse,
    WireResponseBody, WIRE_VERSION,
};
use prost::Message as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tower::ServiceExt as _;

use crate::listener::Listener;
use crate::querylog_capture::{
    begin_session, CaptureSession, CapturedEvent, TARGET_ACCESS, TARGET_KEY,
};
use crate::read_executor::TestHook;
use crate::writer::WriterHook;
use crate::{
    router, shutdown_hosted, ExecutionService, GrpcConfig, HostedOptions, HttpConfig, ServerConfig,
};

/// The rows of a large answer, and the bytes of text in each.
const ROWS: usize = 2_000;
const TEXT: usize = 4 * 1024;
const LARGE: &str = "MATCH (n) SET n.seen = 1 RETURN n.blob AS blob";

struct Fixture {
    service: Arc<ExecutionService>,
    database: Option<OwnedTemporaryDatabase<Database>>,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("answer-{tag}")).unwrap(),
        );
        let database = OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
            .expect("create database");
        let service = ExecutionService::start_with_test_hooks(
            database.handle().clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("start service");
        Self {
            service,
            database: Some(database),
        }
    }

    fn database(&self) -> &Database {
        self.database.as_ref().unwrap().handle()
    }

    /// Nodes whose text makes an answer far larger than the sockets on the way will take.
    fn fill(&self) {
        self.nodes(ROWS, TEXT);
    }

    fn nodes(&self, rows: usize, text: usize) {
        let write = self.database().storage().begin_write().unwrap();
        let blob = write.intern_propkey("blob").unwrap();
        for _ in 0..rows {
            let mut properties = PropMap::new();
            properties.insert(blob, Value::Str("x".repeat(text)));
            write.create_node(Vec::new(), properties).unwrap();
        }
        write.commit().unwrap();
    }

    fn no_room(&self) {
        self.service
            .no_room_for_answers
            .store(true, Ordering::SeqCst);
    }

    fn held(&self) -> usize {
        self.service
            .governor()
            .in_use_by(MemoryOwner::OutputChannel)
    }

    /// Waits until the room for `count` answers has been taken. The engine charges a statement's
    /// rows to the same owner while it runs, so the amount held says nothing before this.
    async fn wait_for_answers(&self, count: usize) {
        answers_taken(&self.service, count).await;
    }

    async fn wait_until_held(&self, wanted: impl Fn(usize) -> bool) {
        tokio::time::timeout(Duration::from_secs(20), async {
            while !wanted(self.held()) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} bytes held", self.held()));
    }
}

async fn answers_taken(service: &ExecutionService, count: usize) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while service.answers_held.load(Ordering::SeqCst) < count {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("room taken for the answers");
}

/// An HTTP query request, under a handle of its own.
fn request(statement: &str, mode: WireExecutionMode, framing: WireFramingPreference) -> String {
    request_with_handle(statement, mode, framing).0
}

fn request_with_handle(
    statement: &str,
    mode: WireExecutionMode,
    framing: WireFramingPreference,
) -> (String, WireQueryHandle) {
    static HANDLES: AtomicU8 = AtomicU8::new(100);
    let handle = WireQueryHandle::from_bytes([HANDLES.fetch_add(1, Ordering::Relaxed); 16]);
    let body = to_json(&WireRequest {
        query_handle: handle.clone(),
        requested_deadline: None,
        statement: statement.to_owned(),
        params: BTreeMap::new(),
        mode,
        framing,
        format_version: WIRE_VERSION,
    })
    .expect("encode the request");
    (body, handle)
}

async fn post(service: &Arc<ExecutionService>, body: String) -> axum::response::Response {
    let request = Request::post("/query")
        .header(header::HOST, "localhost")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .expect("a request");
    router(Arc::clone(service), 10 * 1024 * 1024)
        .oneshot(request)
        .await
        .expect("a response")
}

/// An HTTP/2 call to `Run`, whose answer is read only as far as the caller reads it.
struct Call {
    response: h2::client::ResponseFuture,
    connection: tokio::task::JoinHandle<Result<(), h2::Error>>,
}

async fn run(listener: &Listener, statement: &str, mode: proto::ExecutionMode) -> Call {
    run_with_window(listener, statement, mode, 65_535).await
}

/// [`run`] by a client that lets `window` bytes of the answer come before it has read any.
async fn run_with_window(
    listener: &Listener,
    statement: &str,
    mode: proto::ExecutionMode,
    window: u32,
) -> Call {
    let socket = tokio::net::TcpStream::connect(listener.bound_addr())
        .await
        .expect("connect");
    let (sender, connection) = h2::client::Builder::new()
        .initial_window_size(window)
        .handshake::<_, bytes::Bytes>(socket)
        .await
        .expect("a connection");
    let connection = tokio::spawn(connection);
    let message = proto::RunRequest {
        format_version: WIRE_VERSION.0,
        statement: statement.to_owned(),
        mode: mode as i32,
        query_handle: Some(proto::wire_query_handle_to_proto(
            &WireQueryHandle::from_bytes([8; 16]),
        )),
        ..Default::default()
    }
    .encode_to_vec();
    let mut framed = vec![0];
    framed.extend(u32::try_from(message.len()).unwrap().to_be_bytes());
    framed.extend(message);
    let request = axum::http::Request::post("http://localhost/grax.v1.Grax/Run")
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(())
        .expect("a request");
    let mut sender = sender.ready().await.expect("the connection");
    let (response, mut sent) = sender.send_request(request, false).expect("a call");
    sent.send_data(framed.into(), true).expect("the request");
    Call {
        response,
        connection,
    }
}

impl Call {
    /// The messages of the whole answer, and the status that ended it.
    async fn read(self) -> (Vec<proto::RowBatch>, tonic::Status) {
        let response = self.response.await.expect("a response");
        let early = tonic::Status::from_header_map(response.headers());
        let mut body = response.into_body();
        let mut data = Vec::new();
        while let Some(piece) = body.data().await {
            let piece = piece.expect("a piece");
            body.flow_control()
                .release_capacity(piece.len())
                .expect("capacity");
            data.extend_from_slice(&piece);
        }
        let trailers = body.trailers().await.expect("trailers");
        let status = trailers
            .as_ref()
            .and_then(tonic::Status::from_header_map)
            .or(early)
            .expect("a status");
        let mut messages = Vec::new();
        let mut after = &data[..];
        while let [_, a, b, c, d, rest @ ..] = after {
            let length = u32::from_be_bytes([*a, *b, *c, *d]) as usize;
            messages.push(proto::RowBatch::decode(&rest[..length]).expect("a batch"));
            after = &rest[length..];
        }
        (messages, status)
    }
}

/// The `committed` answer to the call [`run`] makes.
fn committed() -> proto::RowBatch {
    let mut batch = proto::wire_body_to_terminal_row_batch(&WireResponseBody::Committed);
    let handle = proto::wire_query_handle_to_proto(&WireQueryHandle::from_bytes([8; 16]));
    match batch.body.as_mut() {
        Some(proto::row_batch::Body::Terminal(terminal)) => terminal.handle = Some(handle),
        _ => batch.handle = Some(handle),
    }
    batch
}

fn access(events: Vec<CapturedEvent>) -> Vec<(String, String)> {
    events
        .into_iter()
        .filter(|event| event.get(TARGET_KEY).map(String::as_str) == Some(TARGET_ACCESS))
        .map(|event| (event["status"].clone(), event["code"].clone()))
        .collect()
}

/// The access lines, waited for: a gRPC call's is written as its response body is dropped.
async fn access_when_written(capture: &CaptureSession) -> Vec<(String, String)> {
    tokio::time::timeout(Duration::from_secs(20), async {
        while access(capture.events()).is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("an access line");
    access(capture.events())
}

async fn grpc(fixture: &Fixture) -> Listener {
    Listener::bind_grpc(Arc::clone(&fixture.service), GrpcConfig::default())
        .await
        .expect("gRPC binds")
}

/// Committed statements of each kind that has an answer to hold, and how many nodes and indexes
/// each leaves.
const COMMITTING: [(&str, usize, usize); 3] = [
    ("CREATE (n:Kept {v: 1}) RETURN n.v AS v", 1, 0),
    ("CREATE INDEX ON :Kept(v)", 0, 1),
    ("PROFILE CREATE (n:Kept {v: 1}) RETURN n.v AS v", 1, 0),
];

/// Statements that commit nothing and are answered with a plan.
const PLANNING: [&str; 2] = ["EXPLAIN MATCH (n) RETURN n", "PROFILE MATCH (n) RETURN n"];

fn assert_left(fixture: &Fixture, nodes: usize, indexes: usize, statement: &str) {
    let database = fixture.database();
    let counted = database.storage().node_count().unwrap();
    assert_eq!(counted, nodes as u64, "{statement}");
    let listed = database.indexes().expect("the indexes");
    assert_eq!(listed.value().len(), indexes, "{statement}");
}

#[tokio::test]
async fn a_write_with_no_room_for_its_answer_is_answered_committed_over_http() {
    for (statement, nodes, indexes) in COMMITTING {
        for framing in [WireFramingPreference::Json, WireFramingPreference::Ndjson] {
            let capture = begin_session();
            let fixture = Fixture::new("committed-http");
            fixture.no_room();

            let (body, handle) = request_with_handle(statement, WireExecutionMode::Write, framing);
            let response = post(&fixture.service, body).await;

            assert_eq!(response.status(), StatusCode::OK, "{statement} {framing:?}");
            let answer = to_bytes(response.into_body(), 4096).await.expect("a body");
            assert_eq!(
                decode_response(&answer).expect("a response"),
                WireResponse {
                    format_version: WIRE_VERSION,
                    handle: Some(handle),
                    effective_deadline: Some(WireEffectiveDeadline {
                        timeout_ms: 30_000,
                        clamped: false,
                    }),
                    body: WireResponseBody::Committed,
                },
                "{statement} {framing:?}"
            );
            assert_eq!(
                access(capture.events()),
                [("200".to_owned(), "None".to_owned())]
            );
            assert_left(&fixture, nodes, indexes, statement);
            assert_eq!(fixture.held(), 0);
        }
    }
}

#[tokio::test]
async fn a_write_with_no_room_for_its_answer_is_answered_committed_over_grpc() {
    for (statement, nodes, indexes) in COMMITTING {
        let capture = begin_session();
        let fixture = Fixture::new("committed-grpc");
        let listener = grpc(&fixture).await;
        fixture.no_room();

        let call = run(&listener, statement, proto::ExecutionMode::Write).await;
        let (messages, status) = call.read().await;

        assert_eq!(status.code(), tonic::Code::Ok, "{statement}: {status:?}");
        assert_eq!(messages, [committed()], "{statement}");
        assert_eq!(
            access_when_written(&capture).await,
            [("0".to_owned(), "None".to_owned())]
        );
        assert_left(&fixture, nodes, indexes, statement);
        assert_eq!(fixture.held(), 0);
    }
}

#[tokio::test]
async fn a_plan_with_no_room_for_its_answer_is_a_resource_limit() {
    for statement in PLANNING {
        let fixture = Fixture::new("plan");
        let listener = grpc(&fixture).await;
        fixture.no_room();

        for framing in [WireFramingPreference::Json, WireFramingPreference::Ndjson] {
            let body = request(statement, WireExecutionMode::Read, framing);
            let response = post(&fixture.service, body).await;
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            let answer = to_bytes(response.into_body(), 4096).await.expect("a body");
            let error = decode_error_response(&answer).expect("an error response");
            assert_eq!(
                error.code,
                WireErrorCode::from(ErrorCode::ResourceLimit),
                "{statement} {framing:?}"
            );
        }

        let call = run(&listener, statement, proto::ExecutionMode::Read).await;
        let (messages, status) = call.read().await;
        assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
        assert!(messages.is_empty(), "{statement}");
    }
}

/// An answer small enough that the transport has all of it at once.
#[tokio::test]
async fn a_small_grpc_write_answer_stays_charged_while_its_client_takes_none() {
    const SMALL: usize = 20 * 1024;
    let fixture = Fixture::new("held-small");
    fixture.nodes(1, SMALL);
    let listener = grpc(&fixture).await;
    let call = run_with_window(&listener, LARGE, proto::ExecutionMode::Write, 0).await;
    let response = call.response.await.expect("a response");

    fixture.wait_for_answers(1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(fixture.held() >= SMALL, "{} bytes held", fixture.held());

    drop(response);
    call.connection.abort();
    fixture.wait_until_held(|held| held == 0).await;
}

#[tokio::test]
async fn an_http_write_answer_stays_charged_until_its_client_is_gone() {
    let fixture = Fixture::new("held-http");
    fixture.fill();
    let listener = Listener::bind_http(Arc::clone(&fixture.service), HttpConfig::default())
        .await
        .expect("HTTP binds");
    let body = request(LARGE, WireExecutionMode::Write, WireFramingPreference::Json);
    let mut socket = tokio::net::TcpStream::connect(listener.bound_addr())
        .await
        .expect("connect");
    let head = format!(
        "POST /query HTTP/1.1\r\nhost: localhost\r\nContent-Type: application/json\r\n\
         content-length: {}\r\n\r\n",
        body.len()
    );
    socket.write_all(head.as_bytes()).await.expect("head");
    socket.write_all(body.as_bytes()).await.expect("body");
    let mut status = [0; 15];
    socket.read_exact(&mut status).await.expect("an answer");
    assert_eq!(&status, b"HTTP/1.1 200 OK");

    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        fixture.held() >= ROWS * TEXT,
        "{} bytes held",
        fixture.held()
    );

    drop(socket);
    fixture.wait_until_held(|held| held == 0).await;
}

#[tokio::test]
async fn a_grpc_write_answer_stays_charged_until_its_client_is_gone() {
    let fixture = Fixture::new("held-grpc");
    fixture.fill();
    let listener = grpc(&fixture).await;
    let call = run(&listener, LARGE, proto::ExecutionMode::Write).await;
    let response = call.response.await.expect("a response");

    fixture.wait_for_answers(1).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        fixture.held() >= ROWS * TEXT,
        "{} bytes held",
        fixture.held()
    );

    drop(response);
    call.connection.abort();
    fixture.wait_until_held(|held| held == 0).await;
}

#[tokio::test]
async fn a_write_answer_taken_in_full_is_no_longer_charged() {
    let fixture = Fixture::new("taken");
    fixture.fill();

    for framing in [WireFramingPreference::Json, WireFramingPreference::Ndjson] {
        let body = request(LARGE, WireExecutionMode::Write, framing);
        let response = post(&fixture.service, body).await;
        assert!(fixture.held() >= ROWS * TEXT, "{framing:?}");
        let answer = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("a body");
        assert!(answer.len() >= ROWS * TEXT, "{framing:?}");
        drop(answer);
        assert_eq!(fixture.held(), 0, "{framing:?}");
    }

    let listener = grpc(&fixture).await;
    let call = run(&listener, LARGE, proto::ExecutionMode::Write).await;
    let (messages, status) = call.read().await;
    assert_eq!(status.code(), tonic::Code::Ok, "{status:?}");
    assert_eq!(messages.len(), 1);
    fixture.wait_until_held(|held| held == 0).await;
}

#[test]
fn an_answer_that_is_not_taken_does_not_keep_a_shutdown_from_finishing() {
    let cleanup = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("answer-shutdown").unwrap(),
    );
    let database = Database::create(cleanup.path().expect("a path")).expect("create database");
    let write = database.storage().begin_write().unwrap();
    let blob = write.intern_propkey("blob").unwrap();
    for _ in 0..ROWS {
        let mut properties = PropMap::new();
        properties.insert(blob, Value::Str("x".repeat(TEXT)));
        write.create_node(Vec::new(), properties).unwrap();
    }
    write.commit().unwrap();
    // A stopping listener gives an untaken answer a quarter of this.
    let mut options = HostedOptions::default();
    options.deadlines.transport_join = Duration::from_secs(8);
    let service = ExecutionService::start_hosted(database, ServerConfig::default(), options)
        .expect("start service");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");

    runtime.block_on(async {
        let http = Listener::bind_http(Arc::clone(&service), HttpConfig::default())
            .await
            .expect("HTTP binds");
        let grpc = Listener::bind_grpc(Arc::clone(&service), GrpcConfig::default())
            .await
            .expect("gRPC binds");
        let body = request(LARGE, WireExecutionMode::Write, WireFramingPreference::Json);
        let mut socket = tokio::net::TcpStream::connect(http.bound_addr())
            .await
            .expect("connect");
        let head = format!(
            "POST /query HTTP/1.1\r\nhost: localhost\r\nContent-Type: application/json\r\n\
             content-length: {}\r\n\r\n",
            body.len()
        );
        socket.write_all(head.as_bytes()).await.expect("head");
        socket.write_all(body.as_bytes()).await.expect("body");
        let call = run(&grpc, LARGE, proto::ExecutionMode::Write).await;
        let response = call.response.await.expect("a response");
        let held = || service.governor().in_use_by(MemoryOwner::OutputChannel);
        answers_taken(&service, 2).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(held() >= 2 * ROWS * TEXT, "{} bytes held", held());

        let outcome = shutdown_hosted(&service, Some(http), Some(grpc))
            .await
            .expect("shutdown runs");

        assert!(outcome.clean(), "{outcome:?}");
        assert_eq!(held(), 0);
        drop((socket, response));
    });
    drop(service);
    cleanup.checked_cleanup().expect("clean up");
}
