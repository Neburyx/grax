//! Finished statements and held transactions as a client of the server sees them: a statement sent
//! again under a handle that was already used, what the server remembers when its memory of handles
//! is full, what is read and written while a transaction is open on the database, and what a
//! statement that fails leaves behind.

mod support;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use axum::Router;
use grax::{Database, SchedulerConfig};
use grax_core::{PropMap, Value};
use grax_server::{router, ExecutionService, GrpcAdapter, GrpcConfig, ServerConfig};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    decode_error_response, decode_index_list, decode_response, decode_schema_response, from_json,
    proto, to_json, WireCancelRequest, WireCell, WireErrorCode, WireExecutionMode,
    WireFramingPreference, WireQueryHandle, WireRequest, WireResponseBody, WireTerminalBody,
    WireTerminalEnvelope, WireTerminalReason, WIRE_VERSION,
};
use tower::ServiceExt;

const ITEMS: &str = "MATCH (i:Item) RETURN i.n AS n ORDER BY n";

struct Server {
    app: Router,
    service: Arc<ExecutionService>,
    db: Database,
    _store: OwnedTemporaryDatabase<Database>,
}

impl Server {
    /// A server over a new database that remembers up to `remembered` finished statements.
    fn start(tag: &str, remembered: usize) -> Self {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("statements-{tag}")).expect("reserve"),
        );
        // No repeat scheduler ticks, so a queued write is the only thing that can be waiting.
        let quiet = SchedulerConfig {
            poll_interval: Duration::from_secs(3600),
            ..SchedulerConfig::default()
        };
        let store = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_scheduler_config(path, quiet)
        })
        .expect("create database");
        let db = store.handle().clone();
        wait_until("the scheduler parks", || db.scheduler_idle_waits() >= 1);
        let config = ServerConfig {
            max_retained_queries: remembered,
            // Neither can pass while a test holds a transaction open.
            default_query_deadline: Duration::from_secs(300),
            max_query_deadline: Duration::from_secs(300),
            ..ServerConfig::default()
        };
        let service = ExecutionService::start(db.clone(), config).expect("start");
        Self {
            app: router(service.clone(), 1_000_000),
            service,
            db,
            _store: store,
        }
    }

    async fn query(&self, statement: &str, handle: &WireQueryHandle) -> (StatusCode, Vec<u8>) {
        query(self.app.clone(), statement.to_owned(), handle.clone()).await
    }

    /// A statement that must succeed, under a handle of its own.
    async fn run(&self, statement: &str) -> WireResponseBody {
        let (status, bytes) = self.query(statement, &handle()).await;
        succeeded(statement, status, &bytes)
    }

    async fn ints(&self, statement: &str) -> Vec<i64> {
        match self.run(statement).await {
            WireResponseBody::Rows { rows, .. } => rows
                .iter()
                .map(|row| match row[..] {
                    [WireCell::Int(value)] => value,
                    _ => panic!("{statement}: unexpected row {row:?}"),
                })
                .collect(),
            other => panic!("{statement}: expected rows, got {other:?}"),
        }
    }

    async fn grpc(&self, statement: &str, handle: &WireQueryHandle) -> support::grpc::GrpcOutcome {
        let request = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: statement.to_owned(),
            mode: proto::ExecutionMode::Auto as i32,
            query_handle: Some(proto::wire_query_handle_to_proto(handle)),
            ..Default::default()
        };
        let adapter = GrpcAdapter::new(self.service.clone(), GrpcConfig::default());
        support::grpc::call_message(adapter, "Run", &request).await
    }

    /// One integer column over gRPC, from a stream that must end cleanly.
    async fn grpc_ints(&self, statement: &str) -> Vec<i64> {
        let outcome = self.grpc(statement, &handle()).await;
        assert_eq!(outcome.status, tonic::Code::Ok, "{statement}");
        let (mut values, mut clean) = (Vec::new(), false);
        for batch in outcome.decode_all::<proto::RowBatch>() {
            match batch.body {
                Some(proto::row_batch::Body::Rows(rows)) => {
                    for row in rows.rows {
                        match row.values[..] {
                            [proto::Value {
                                kind: Some(proto::value::Kind::IntValue(value)),
                            }] => values.push(value),
                            _ => panic!("{statement}: unexpected row {row:?}"),
                        }
                    }
                }
                Some(proto::row_batch::Body::Terminal(terminal)) => {
                    let envelope = proto::proto_to_terminal_envelope(&terminal).expect("terminal");
                    clean = matches!(envelope.body, WireTerminalBody::Clean { .. });
                }
                _ => {}
            }
        }
        assert!(clean, "{statement}: no clean terminal");
        values
    }

    /// `POST /query/cancel` for `handle`.
    async fn cancel(&self, handle: &WireQueryHandle) -> StatusCode {
        let body = to_json(&WireCancelRequest {
            format_version: WIRE_VERSION,
            handle: handle.clone(),
            control: Default::default(),
        })
        .expect("encode");
        send(self.app.clone(), "POST", "/query/cancel", body)
            .await
            .0
    }

    /// Wait until the finished statement's handle is among the remembered ones (or forgotten): a
    /// cancel is accepted only while the statement is still counted as running.
    async fn retired(&self, handle: &WireQueryHandle) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while self.cancel(handle).await == StatusCode::OK {
            assert!(Instant::now() < deadline, "the statement stayed active");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Send `statement` under `handle`, require success, and wait until it is finished.
    async fn finish(&self, statement: &str, handle: &WireQueryHandle) {
        let (status, bytes) = self.query(statement, handle).await;
        succeeded(statement, status, &bytes);
        self.retired(handle).await;
    }

    /// Both transports refuse `statement` under this already used `handle`.
    async fn refused_as_used(&self, statement: &str, handle: &WireQueryHandle) {
        let (status, bytes) = self.query(statement, handle).await;
        assert!(
            status.is_client_error(),
            "{statement} over HTTP: {status} {}",
            String::from_utf8_lossy(&bytes)
        );
        let outcome = self.grpc(statement, handle).await;
        assert_eq!(
            outcome.status,
            tonic::Code::InvalidArgument,
            "{statement} over gRPC"
        );
    }

    fn nodes(&self) -> u64 {
        self.db.storage().node_count().expect("count")
    }
}

/// A request made while a transaction is held: none of them may wait for it to end.
async fn prompt<T>(request: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), request)
        .await
        .expect("answered while the transaction is open")
}

async fn send(app: Router, method: &str, uri: &str, body: String) -> (StatusCode, Vec<u8>) {
    let request = Request::builder()
        .header("host", "localhost")
        .method(method)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .expect("build request");
    let response = app.oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("collect body");
    (status, bytes.to_vec())
}

async fn query(app: Router, statement: String, handle: WireQueryHandle) -> (StatusCode, Vec<u8>) {
    let request = WireRequest {
        query_handle: handle,
        requested_deadline: None,
        statement,
        params: BTreeMap::new(),
        mode: WireExecutionMode::Auto,
        framing: WireFramingPreference::Json,
        format_version: WIRE_VERSION,
    };
    send(app, "POST", "/query", to_json(&request).expect("encode")).await
}

fn succeeded(what: &str, status: StatusCode, bytes: &[u8]) -> WireResponseBody {
    let text = String::from_utf8_lossy(bytes);
    assert_eq!(status, StatusCode::OK, "{what}: {text}");
    decode_response(bytes).expect("decode response").body
}

/// The code of a statement that failed after it was admitted.
fn error_code(bytes: &[u8]) -> WireErrorCode {
    let text = std::str::from_utf8(bytes).expect("utf8");
    let envelope: WireTerminalEnvelope = from_json(text).expect("decode error");
    match envelope.body {
        WireTerminalBody::Error { code, .. } => code,
        other => panic!("expected an error, got {other:?}"),
    }
}

fn handle() -> WireQueryHandle {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let mut bytes = [0; 16];
    bytes[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    WireQueryHandle::from_bytes(bytes)
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_statement_sent_again_under_a_used_handle_is_refused_and_does_not_run() {
    let server = Server::start("resent", 100);
    const CREATE: &str = "CREATE (:Item {n: 1})";

    // A write that succeeded, first over one transport and then over the other.
    let over_http = handle();
    server.finish(CREATE, &over_http).await;
    let over_grpc = handle();
    assert_eq!(
        server.grpc(CREATE, &over_grpc).await.status,
        tonic::Code::Ok
    );
    server.retired(&over_grpc).await;
    assert_eq!(server.nodes(), 2);
    for used in [&over_http, &over_grpc] {
        server.refused_as_used(CREATE, used).await;
        // The handle is what is refused, whatever it is sent with.
        server.refused_as_used("CREATE (:Item {n: 2})", used).await;
    }
    assert_eq!(server.nodes(), 2);

    // A finished read's handle is no handle for a write either.
    let read = handle();
    server.finish(ITEMS, &read).await;
    server.refused_as_used(CREATE, &read).await;
    assert_eq!(server.nodes(), 2);

    // A statement that failed is remembered too: the copy does not run once it could succeed.
    server.run("CREATE (:Hub)-[:LINKS]->(:Hub)").await;
    const DELETE: &str = "MATCH (h:Hub) DELETE h";
    let failed = handle();
    let (status, _) = server.query(DELETE, &failed).await;
    assert_ne!(status, StatusCode::OK);
    server.retired(&failed).await;
    server.run("MATCH (:Hub)-[r:LINKS]->(:Hub) DELETE r").await;
    server.refused_as_used(DELETE, &failed).await;
    assert_eq!(server.nodes(), 4);
    server.run(DELETE).await;
    assert_eq!(server.nodes(), 2);

    // So is an index statement: the copy does not bring back a dropped index.
    const INDEX: &str = "CREATE INDEX ON :Item(n)";
    let index = handle();
    server.finish(INDEX, &index).await;
    server.run("DROP INDEX ON :Item(n)").await;
    server.refused_as_used(INDEX, &index).await;
    let (status, bytes) = send(server.app.clone(), "GET", "/indexes", String::new()).await;
    assert_eq!(status, StatusCode::OK);
    assert!(decode_index_list(&bytes)
        .expect("decode list")
        .indexes
        .is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn a_full_memory_of_statements_forgets_reads_before_writes_and_then_the_oldest_write() {
    let server = Server::start("full", 2);
    let (first, second, third) = (handle(), handle(), handle());
    let (older_read, newer_read) = (handle(), handle());

    server.finish("CREATE (:Item {n: 1})", &first).await;
    server.finish(ITEMS, &older_read).await;
    server.finish(ITEMS, &newer_read).await;

    // Three finished, two remembered: the older read went, though the write is older still.
    server
        .refused_as_used("CREATE (:Item {n: 1})", &first)
        .await;
    server.finish(ITEMS, &older_read).await;
    server
        .refused_as_used("CREATE (:Item {n: 1})", &first)
        .await;
    assert_eq!(server.nodes(), 1);

    // Writes alone fill it: the oldest write is forgotten and its copy runs again.
    server.finish("CREATE (:Item {n: 2})", &second).await;
    server.finish("CREATE (:Item {n: 3})", &third).await;
    server
        .refused_as_used("CREATE (:Item {n: 2})", &second)
        .await;
    server
        .refused_as_used("CREATE (:Item {n: 3})", &third)
        .await;
    assert_eq!(server.nodes(), 3);
    server.finish("CREATE (:Item {n: 1})", &first).await;
    assert_eq!(server.nodes(), 4);
}

#[tokio::test(flavor = "current_thread")]
async fn a_server_that_remembers_no_statement_runs_a_copy_again() {
    let server = Server::start("none", 0);
    let used = handle();
    server.finish("CREATE (:Item {n: 1})", &used).await;
    server.finish("CREATE (:Item {n: 1})", &used).await;
    assert_eq!(server.nodes(), 2);
}

/// How the held transaction ends.
#[derive(Clone, Copy, Debug)]
enum End {
    Commit,
    Rollback,
    Drop,
}

#[tokio::test(flavor = "current_thread")]
async fn a_held_transaction_is_not_read_and_a_waiting_write_runs_on_what_it_left() {
    for end in [End::Commit, End::Rollback, End::Drop] {
        let server = Server::start("held", 100);
        server.run("CREATE (:Item {n: 1})").await;
        server.run("CREATE (:Item {n: 2})").await;

        let db = server.db.clone();
        let write = db.storage().begin_write().expect("begin");
        let item = write.intern_label("Item").expect("label");
        let extra = write.intern_label("Pending").expect("label");
        let n = write.intern_propkey("n").expect("property");
        let mut props = PropMap::new();
        props.insert(n, Value::Int(3));
        write.create_node(vec![item, extra], props).expect("create");

        // Reads do not wait for the transaction and see none of it.
        assert_eq!(prompt(server.ints(ITEMS)).await, [1, 2], "{end:?}");
        assert_eq!(prompt(server.grpc_ints(ITEMS)).await, [1, 2], "{end:?}");
        assert!(!prompt(labels(&server))
            .await
            .contains(&"Pending".to_owned()));

        // A write does wait. The same handle cannot be used for a second one meanwhile.
        const COPY: &str = "MATCH (i:Item) CREATE (:Copy {n: i.n})";
        let waiting = handle();
        let sent = tokio::spawn(query(server.app.clone(), COPY.to_owned(), waiting.clone()));
        let deadline = Instant::now() + Duration::from_secs(30);
        while db.storage().write_waiter_count() != 1 {
            assert!(Instant::now() < deadline, "the write never queued");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        prompt(server.refused_as_used(COPY, &waiting)).await;
        assert_eq!(prompt(server.ints(ITEMS)).await, [1, 2], "{end:?}");
        assert!(!sent.is_finished(), "{end:?}");

        let kept: &[i64] = match end {
            End::Commit => {
                write.commit().expect("commit");
                &[1, 2, 3]
            }
            End::Rollback => {
                write.rollback();
                &[1, 2]
            }
            End::Drop => {
                drop(write);
                &[1, 2]
            }
        };
        let (status, bytes) = sent.await.expect("join");
        succeeded(COPY, status, &bytes);
        assert_eq!(server.ints(ITEMS).await, kept, "{end:?}");
        assert_eq!(server.grpc_ints(ITEMS).await, kept, "{end:?}");
        assert_eq!(
            server
                .ints("MATCH (c:Copy) RETURN c.n AS n ORDER BY n")
                .await,
            kept,
            "{end:?}"
        );
        assert_eq!(
            labels(&server).await.contains(&"Pending".to_owned()),
            matches!(end, End::Commit),
            "{end:?}"
        );
    }
}

async fn labels(server: &Server) -> Vec<String> {
    let (status, bytes) = send(server.app.clone(), "GET", "/schema", String::new()).await;
    assert_eq!(status, StatusCode::OK);
    decode_schema_response(&bytes)
        .expect("decode schema")
        .labels
}

#[tokio::test(flavor = "current_thread")]
async fn a_write_cancelled_while_it_waits_for_a_transaction_never_runs() {
    let server = Server::start("cancelled", 100);
    let write = server.db.storage().begin_write().expect("begin");

    const CREATE: &str = "CREATE (:Item {n: 1})";
    let waiting = handle();
    let sent = tokio::spawn(query(
        server.app.clone(),
        CREATE.to_owned(),
        waiting.clone(),
    ));
    let deadline = Instant::now() + Duration::from_secs(30);
    while server.db.storage().write_waiter_count() != 1 {
        assert!(Instant::now() < deadline, "the write never queued");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(prompt(server.cancel(&waiting)).await, StatusCode::OK);

    // Answered while the transaction is still open.
    let (status, bytes) = tokio::time::timeout(Duration::from_secs(30), sent)
        .await
        .expect("answered before the transaction ends")
        .expect("join");
    assert_ne!(status, StatusCode::OK);
    let text = std::str::from_utf8(&bytes).expect("utf8");
    let envelope: WireTerminalEnvelope = from_json(text).expect("decode terminal");
    assert!(
        matches!(
            envelope.body,
            WireTerminalBody::Reason {
                reason: WireTerminalReason::Cancelled,
                ..
            }
        ),
        "{text}"
    );

    write.commit().expect("commit");
    // A later write has gone through the queue, so the cancelled one is not still to come.
    server.run("CREATE (:Item {n: 2})").await;
    assert_eq!(server.ints(ITEMS).await, [2]);
}

#[tokio::test(flavor = "current_thread")]
async fn each_statement_is_its_own_transaction_and_a_failed_one_leaves_nothing() {
    let server = Server::start("statement", 100);

    // No statement opens or ends a transaction.
    for word in ["BEGIN", "COMMIT", "ROLLBACK"] {
        let (status, bytes) = server.query(word, &handle()).await;
        assert!(
            status.is_client_error(),
            "{word}: {status} {}",
            String::from_utf8_lossy(&bytes)
        );
        assert_ne!(
            server.grpc(word, &handle()).await.status,
            tonic::Code::Ok,
            "{word}"
        );
    }
    server.run("CREATE (:Item {n: 1})").await;
    assert_eq!(server.nodes(), 1);

    // The first item can be deleted and the second cannot: neither is.
    server.run("CREATE (:Item {n: 2})-[:LINKS]->(:Hub)").await;
    const DELETE: &str = "MATCH (i:Item) DELETE i";
    let (status, bytes) = server.query(DELETE, &handle()).await;
    assert_ne!(status, StatusCode::OK);
    assert_eq!(error_code(&bytes), WireErrorCode::NodeHasEdges);
    assert_eq!(server.ints(ITEMS).await, [1, 2]);
    assert_ne!(server.grpc(DELETE, &handle()).await.status, tonic::Code::Ok);
    assert_eq!(server.grpc_ints(ITEMS).await, [1, 2]);
}

#[tokio::test]
async fn a_statement_over_a_bound_is_refused_as_too_large_and_the_next_one_runs() {
    let server = Server::start("over-bound", 64);
    let tall = format!("RETURN 1{} AS n", "+1".repeat(96));
    let long = vec!["CREATE (:Item)"; 201].join(" ");
    for statement in [tall, long] {
        let (status, bytes) = server.query(&statement, &handle()).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        // Refused before it was admitted, so the body is an error response, not a terminal.
        let refused = decode_error_response(&bytes).expect("decode the refusal");
        assert_eq!(refused.code, WireErrorCode::RequestTooLarge);
        assert_eq!(server.ints("RETURN 1 AS n").await, [1]);

        let outcome = server.grpc(&statement, &handle()).await;
        assert_eq!(outcome.status, tonic::Code::ResourceExhausted);
        assert_eq!(server.grpc_ints("RETURN 1 AS n").await, [1]);
    }
    assert_eq!(server.nodes(), 0, "a refused write leaves nothing");
}
