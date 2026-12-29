//! What each transport answers when a request meets a limit or finds the server busy, including a
//! read that fails after it has delivered rows. Each failure comes from a real request. The answer
//! holds the code and its fixed message, and nothing of the statement, the store's path or the
//! engine's own text. The size limits of a request parameter are here too, at and over each.

#[path = "support/grpc.rs"]
mod grpc;

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use grax::{Database, WriteLimits};
use grax_core::{IndexJobState, MemoryOwner, PropMap, Value};
use grax_server::{
    read_queue_slot_bytes, router, ExecutionService, GrpcAdapter, GrpcConfig, HttpAdapter,
    ServerConfig,
};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    consume_proto_run, decode_error_response, decode_response, decode_terminal_envelope, from_json,
    proto, to_json, ReadOutcome, WireCell, WireErrorCode, WireErrorResponse, WireExecutionMode,
    WireFramingPreference, WireNdjsonRecord, WireQueryHandle, WireRequest, WireResponseBody,
    WireTerminalBody, MAX_NESTING_DEPTH, MAX_PARAMETER_BYTES, MAX_VALUE_BYTES, WIRE_VERSION,
};
use http_body_util::BodyExt as _;
use prost::Message as _;
use tower::ServiceExt as _;

/// Sent inside every failing statement, and stored in the value too large to answer with.
const MARKER: &str = "Sent-7f3a";

/// Words of the engine's own refusals. No public message holds one.
const ENGINE_WORDS: [&str; 6] = [
    "rocksdb", "mutation", "nesting", "panicked", "Error(", "max_",
];

/// More than one engine batch of 1,024 rows, so the last row fails after rows have gone out.
const ROWS: i64 = 1_100;

#[derive(Clone, Copy)]
struct Expected {
    code: WireErrorCode,
    detail_code: proto::ErrorCode,
    message: &'static str,
    http: StatusCode,
    grpc: tonic::Code,
}

const WRITE_TOO_LARGE: Expected = Expected {
    code: WireErrorCode::WriteTooLarge,
    detail_code: proto::ErrorCode::WriteTooLarge,
    message: "The write exceeds the configured transaction limits.",
    http: StatusCode::PAYLOAD_TOO_LARGE,
    grpc: tonic::Code::ResourceExhausted,
};
const REQUEST_TOO_LARGE: Expected = Expected {
    code: WireErrorCode::RequestTooLarge,
    detail_code: proto::ErrorCode::RequestTooLarge,
    message: "The request exceeds the configured size limit.",
    http: StatusCode::PAYLOAD_TOO_LARGE,
    grpc: tonic::Code::ResourceExhausted,
};
const RESOURCE_LIMIT: Expected = Expected {
    code: WireErrorCode::ResourceLimit,
    detail_code: proto::ErrorCode::ResourceLimit,
    message: "The operation exceeded a configured resource limit.",
    http: StatusCode::SERVICE_UNAVAILABLE,
    grpc: tonic::Code::ResourceExhausted,
};
const BUSY: Expected = Expected {
    code: WireErrorCode::Busy,
    detail_code: proto::ErrorCode::Busy,
    message: "The database is busy; try again later.",
    http: StatusCode::TOO_MANY_REQUESTS,
    grpc: tonic::Code::ResourceExhausted,
};
const OVERFLOW: Expected = Expected {
    code: WireErrorCode::ResponseBufferOverflow,
    detail_code: proto::ErrorCode::ResponseBufferOverflow,
    message: "The response exceeded the maximum buffered size.",
    http: StatusCode::INTERNAL_SERVER_ERROR,
    grpc: tonic::Code::ResourceExhausted,
};

/// The shapes of a failed HTTP answer. A terminal carries the handle of its request.
#[derive(Clone, Copy)]
enum Shape<'a> {
    /// The error document: a request turned away, or an answer that could not be encoded.
    Document,
    /// The terminal of an admitted statement, as a JSON answer.
    Terminal(&'a WireQueryHandle),
    /// The same terminal as the only record of a stream.
    Record(&'a WireQueryHandle),
}

/// The shape of an admitted statement's failure under `framing`.
fn admitted(framing: WireFramingPreference, handle: &WireQueryHandle) -> Shape<'_> {
    match framing {
        WireFramingPreference::Json => Shape::Terminal(handle),
        WireFramingPreference::Ndjson => Shape::Record(handle),
    }
}

struct Served {
    /// Set until the store is closed, as `app` is.
    service: Option<Arc<ExecutionService>>,
    app: Option<axum::Router>,
    database: Option<OwnedTemporaryDatabase<Database>>,
    directory: String,
    _authority: TemporaryCleanupAuthority,
}

impl Drop for Served {
    fn drop(&mut self) {
        // A read's producer holds its share of the database until just before it ends.
        let deadline = Instant::now() + Duration::from_secs(60);
        while self.service().active_reads() > 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.app = None;
        self.service = None;
        if let Some(database) = self.database.take() {
            let closed = database.close();
            if !std::thread::panicking() {
                closed.expect("close temporary database");
            }
        }
    }
}

impl Served {
    /// A served store of `nodes` `Item` nodes, each with `v` = 0, and after them one more whose
    /// `v` is `last`, where one is given.
    fn start(
        label: &str,
        limits: WriteLimits,
        config: ServerConfig,
        nodes: i64,
        last: Option<Value>,
    ) -> Served {
        let authority =
            TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(label).unwrap());
        let directory = authority.path().unwrap().to_string_lossy().into_owned();
        let database = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_limits(path, limits)
        })
        .expect("create database");
        let storage = database.handle().storage();
        let write = storage.begin_write().unwrap();
        let item = write.intern_label("Item").unwrap();
        let v = write.intern_propkey("v").unwrap();
        write.commit().unwrap();
        let write = storage.begin_write().unwrap();
        for value in (0..nodes).map(|_| Value::Int(0)).chain(last) {
            let mut props = PropMap::new();
            props.insert(v, value);
            write.create_node(vec![item], props).unwrap();
        }
        write.commit().unwrap();
        let service = ExecutionService::start(database.handle().clone(), config).unwrap();
        let app = router(Arc::clone(&service), 16 * 1024 * 1024);
        Served {
            service: Some(service),
            app: Some(app),
            database: Some(database),
            directory,
            _authority: authority,
        }
    }

    fn service(&self) -> &Arc<ExecutionService> {
        self.service.as_ref().unwrap()
    }

    fn nodes(&self) -> u64 {
        let database = self.database.as_ref().unwrap().handle();
        database.storage().node_count().unwrap()
    }

    /// The status, what the body delivered, and whether it was cut off before its end.
    async fn post(&self, body: String) -> (StatusCode, String, bool) {
        let request = Request::builder()
            .method("POST")
            .uri("/query")
            .header(header::HOST, "localhost")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .unwrap();
        let app = self.app.clone().unwrap();
        let response = app.oneshot(request).await.unwrap();
        let status = response.status();
        let mut body = response.into_body();
        let mut bytes = Vec::new();
        let mut cut = false;
        while let Some(frame) = body.frame().await {
            match frame {
                Ok(frame) => bytes.extend_from_slice(&frame.into_data().expect("a data frame")),
                Err(_) => cut = true,
            }
        }
        (status, String::from_utf8(bytes).unwrap(), cut)
    }

    async fn http(
        &self,
        statement: &str,
        framing: WireFramingPreference,
    ) -> (StatusCode, String, WireQueryHandle) {
        let handle = handle();
        let request = request(statement, handle.clone(), framing);
        let (status, body, cut) = self.post(request).await;
        assert!(!cut, "{statement}: the body was cut off: {body}");
        (status, body, handle)
    }

    /// A streamed answer that may be cut off.
    async fn stream(&self, statement: &str) -> (StatusCode, String, WireQueryHandle, bool) {
        let handle = handle();
        let request = request(statement, handle.clone(), WireFramingPreference::Ndjson);
        let (status, body, cut) = self.post(request).await;
        (status, body, handle, cut)
    }

    async fn grpc_with(
        &self,
        statement: &str,
        handle: &WireQueryHandle,
        config: GrpcConfig,
    ) -> grpc::GrpcOutcome {
        self.grpc_run(statement, handle, config, None).await
    }

    /// As `grpc_with`, with `$p` where one is given.
    async fn grpc_run(
        &self,
        statement: &str,
        handle: &WireQueryHandle,
        config: GrpcConfig,
        p: Option<proto::Value>,
    ) -> grpc::GrpcOutcome {
        let parameters = p.map(|value| proto::Parameter {
            name: "p".to_owned(),
            value: Some(value),
        });
        let request = proto::RunRequest {
            parameters: parameters.into_iter().collect(),
            format_version: WIRE_VERSION.0,
            statement: statement.to_owned(),
            mode: proto::ExecutionMode::Auto as i32,
            query_handle: Some(proto::wire_query_handle_to_proto(handle)),
            ..Default::default()
        };
        let adapter = GrpcAdapter::new(Arc::clone(self.service()), config);
        grpc::call_message_with_header(adapter, "Run", &request, "host", "localhost").await
    }

    async fn grpc(&self, statement: &str) -> grpc::GrpcOutcome {
        self.grpc_with(statement, &handle(), GrpcConfig::default())
            .await
    }

    fn assert_redacted(&self, what: &str, answer: &[u8]) {
        let answer = String::from_utf8_lossy(answer);
        for secret in
            ENGINE_WORDS
                .into_iter()
                .chain([MARKER, self.directory.as_str(), "CREATE", "MATCH"])
        {
            assert!(!answer.contains(secret), "{what}: {secret} in {answer}");
        }
    }

    /// The whole of a failed HTTP answer that delivered no row, in the one shape expected of it.
    fn assert_http(
        &self,
        what: &str,
        status: StatusCode,
        body: &str,
        expected: Expected,
        shape: Shape<'_>,
    ) {
        assert_eq!(status, expected.http, "{what}: {body}");
        self.assert_redacted(what, body.as_bytes());
        let (handle, terminal) = match shape {
            Shape::Document => {
                let whole = WireErrorResponse {
                    format_version: WIRE_VERSION,
                    code: expected.code,
                    message: expected.message.to_owned(),
                    partial_plan: None,
                };
                let error = decode_error_response(body.as_bytes());
                assert_eq!(error, Ok(whole), "{what}: {body}");
                return;
            }
            Shape::Terminal(handle) => (handle, decode_terminal_envelope(body.as_bytes())),
            Shape::Record(handle) => {
                let record = body.strip_suffix('\n').expect("a whole record");
                match from_json(record) {
                    Ok(WireNdjsonRecord::Terminal(terminal)) => (handle, Ok(terminal)),
                    other => panic!("{what}: not one terminal record: {other:?}: {body}"),
                }
            }
        };
        let terminal = terminal.unwrap_or_else(|e| panic!("{what}: {e:?}: {body}"));
        assert_eq!(terminal.format_version, WIRE_VERSION, "{what}");
        assert_eq!(terminal.handle.as_ref(), Some(handle), "{what}");
        assert_eq!(
            terminal.body,
            WireTerminalBody::Error {
                code: expected.code,
                message: expected.message.to_owned(),
            },
            "{what}"
        );
    }

    /// A gRPC failure carried by the status.
    fn assert_grpc(&self, what: &str, outcome: &grpc::GrpcOutcome, expected: Expected) {
        assert_eq!(outcome.status, expected.grpc, "{what}");
        assert_eq!(
            outcome.grpc_message.as_deref(),
            Some(expected.message),
            "{what}"
        );
        let details = outcome.details.clone().expect("details");
        self.assert_redacted(what, &details);
        assert_eq!(
            proto::ErrorDetail::decode(details).unwrap(),
            proto::ErrorDetail {
                format_version: WIRE_VERSION.0,
                code: expected.detail_code as i32,
                message: expected.message.to_owned(),
                partial_plan: None,
            },
            "{what}"
        );
        assert!(outcome.request_id.is_some(), "{what}");
    }

    async fn assert_still_serves(&self) {
        let statement = "MATCH (i:Item) RETURN i.v LIMIT 1";
        let (status, body, _) = self.http(statement, WireFramingPreference::Json).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let outcome = self.grpc(statement).await;
        assert_eq!(
            outcome.status,
            tonic::Code::Ok,
            "{:?}",
            outcome.grpc_message
        );
    }
}

fn handle() -> WireQueryHandle {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let mut bytes = [0; 16];
    bytes[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    WireQueryHandle::from_bytes(bytes)
}

fn request(statement: &str, handle: WireQueryHandle, framing: WireFramingPreference) -> String {
    to_json(&WireRequest {
        query_handle: handle,
        requested_deadline: None,
        statement: statement.to_owned(),
        params: BTreeMap::new(),
        mode: WireExecutionMode::Auto,
        framing,
        format_version: WIRE_VERSION,
    })
    .unwrap()
}

/// `count` nodes made by one statement, each holding the marker.
fn create(count: usize) -> String {
    let node = format!("(:Item {{v: '{MARKER}'}})");
    format!("CREATE {}", vec![node; count].join(", "))
}

#[tokio::test(flavor = "current_thread")]
async fn a_write_over_the_limit_is_refused_and_writes_nothing() {
    let limits = WriteLimits {
        max_write_mutations: 4,
        ..WriteLimits::default()
    };
    let served = Served::start("limit-write", limits, ServerConfig::default(), 1, None);
    let before = served.nodes();

    for framing in [WireFramingPreference::Json, WireFramingPreference::Ndjson] {
        let (status, body, handle) = served.http(&create(8), framing).await;
        let shape = admitted(framing, &handle);
        served.assert_http("HTTP write", status, &body, WRITE_TOO_LARGE, shape);
        assert_eq!(served.nodes(), before);
    }
    let outcome = served.grpc(&create(8)).await;
    served.assert_grpc("gRPC write", &outcome, WRITE_TOO_LARGE);
    assert!(outcome.messages.is_empty());
    assert_eq!(served.nodes(), before);

    served.assert_still_serves().await;
    let (status, body, _) = served.http(&create(1), WireFramingPreference::Json).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(served.nodes(), before + 1);
}

#[tokio::test(flavor = "current_thread")]
async fn a_request_over_the_size_cap_is_refused_and_writes_nothing() {
    let served = Served::start(
        "limit-request",
        WriteLimits::default(),
        Default::default(),
        1,
        None,
    );
    let before = served.nodes();

    // Over the HTTP cap of 4 MiB, and over the small cap given to gRPC.
    let padding = " ".repeat(4 * 1024 * 1024);
    let (status, body, _) = served
        .http(
            &format!("{}{padding}", create(1)),
            WireFramingPreference::Json,
        )
        .await;
    served.assert_http("HTTP", status, &body, REQUEST_TOO_LARGE, Shape::Document);
    let small = GrpcConfig {
        max_request_bytes: 1024,
        ..GrpcConfig::default()
    };
    let outcome = served.grpc_with(&create(100), &handle(), small).await;
    served.assert_grpc("gRPC", &outcome, REQUEST_TOO_LARGE);

    assert_eq!(served.nodes(), before);
    served.assert_still_serves().await;
}

fn poll_once<F: Future>(future: &mut Pin<Box<F>>) -> bool {
    let mut context = Context::from_waker(Waker::noop());
    future.as_mut().poll(&mut context).is_pending()
}

#[tokio::test(flavor = "current_thread")]
async fn a_read_beyond_the_admission_cap_is_busy() {
    let config = ServerConfig {
        max_inflight_reads: 1,
        ..ServerConfig::default()
    };
    let served = Served::start("limit-busy-read", WriteLimits::default(), config, 3, None);
    let statement = format!("MATCH (i:Item) WHERE '{MARKER}' <> '' RETURN i.v");

    // An undrained read holds the only admission slot.
    let mut held = served
        .service()
        .execute_read("MATCH (i:Item) RETURN i.v".into(), HashMap::new())
        .await
        .expect("the first read is admitted");
    for framing in [WireFramingPreference::Json, WireFramingPreference::Ndjson] {
        let (status, body, handle) = served.http(&statement, framing).await;
        let shape = admitted(framing, &handle);
        served.assert_http("HTTP read", status, &body, BUSY, shape);
    }
    let outcome = served.grpc(&statement).await;
    served.assert_grpc("gRPC read", &outcome, BUSY);
    assert!(outcome.messages.is_empty());

    while held.next_batch().await.expect("drain").is_some() {}
    served.assert_still_serves().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_write_beyond_the_full_queue_is_busy_and_writes_nothing() {
    let config = ServerConfig {
        max_write_queue_depth: 1,
        max_write_batch_size: 1,
        ..ServerConfig::default()
    };
    let served = Served::start("limit-busy-write", WriteLimits::default(), config, 1, None);
    let before = served.nodes();
    let database = served.database.as_ref().unwrap().handle();

    // The writer takes the first write and waits for the held lane; the second fills the queue.
    let lane = database.storage().begin_write().unwrap();
    let write = || {
        served
            .service()
            .execute_write("CREATE (:Item {v: 1})".into(), HashMap::new())
    };
    let mut first = Box::pin(write());
    assert!(poll_once(&mut first));
    let deadline = Instant::now() + Duration::from_secs(60);
    while served.service().active_writes() == 0 {
        assert!(
            Instant::now() < deadline,
            "the writer takes the first write"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let mut second = Box::pin(write());
    assert!(poll_once(&mut second));

    for framing in [WireFramingPreference::Json, WireFramingPreference::Ndjson] {
        let (status, body, handle) = served.http(&create(1), framing).await;
        let shape = admitted(framing, &handle);
        served.assert_http("HTTP write", status, &body, BUSY, shape);
    }
    let outcome = served.grpc(&create(1)).await;
    served.assert_grpc("gRPC write", &outcome, BUSY);
    assert!(outcome.messages.is_empty());

    drop(lane);
    first.await.expect("the first write commits");
    second.await.expect("the second write commits");
    assert_eq!(served.nodes(), before + 2, "no refused write was applied");
    served.assert_still_serves().await;
}

/// Gives `served` an online index on `Item.v`.
fn index_v(served: &Served) {
    let database = served.database.as_ref().unwrap().handle();
    let storage = database.storage();
    let job = storage.create_index_named("Item", "v").unwrap().job_id;
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        database.wake();
        let read = database.index_job(job.0).unwrap();
        if read.value().as_ref().map(|job| job.state) == Some(IndexJobState::Online) {
            return;
        }
        assert!(Instant::now() < deadline, "the index does not come online");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A read whose first cursor is refused has sent only its columns: the stream is a header and an
/// error terminal, the same for an index seek as for a label scan.
#[tokio::test(flavor = "current_thread")]
async fn a_stream_refused_at_its_first_cursor_is_a_header_and_an_error_over_both_transports() {
    const SLOTS: usize = 256;
    let config = ServerConfig {
        min_per_query_budget: 1,
        batch_channel_capacity: SLOTS,
        ..ServerConfig::default()
    };
    let served = Served::start("limit-cursor", WriteLimits::default(), config, 3, None);
    index_v(&served);
    let database = served.database.as_ref().unwrap().handle();
    let scan = "MATCH (i:Item) RETURN i.v";
    let seek = "MATCH (i:Item) WHERE i.v >= 0 RETURN i.v";
    let outcome = served.grpc(&format!("EXPLAIN {seek}")).await;
    let shown = format!("{:?}", outcome.decode_one::<proto::RowBatch>());
    assert!(shown.contains("IndexSeekScan"), "{shown}");

    // Room to receive a request, which over gRPC takes tonic's buffer of 16 KiB beside the bound on
    // decoding it: the queue's slots make that much. Charged once the request is decoded, they then
    // leave too little for any cursor.
    let governor = database.governor();
    let taken = governor.cap() - governor.in_use() - (SLOTS * read_queue_slot_bytes() + 3 * 1024);
    let held = governor.try_reserve(MemoryOwner::Query, taken).unwrap();

    for statement in [scan, seek] {
        let (status, body, handle, cut) = served.stream(statement).await;
        assert_eq!((status, cut), (RESOURCE_LIMIT.http, false), "{body}");
        served.assert_redacted(statement, body.as_bytes());
        let records = stream_records(statement, &body);
        let [_, WireNdjsonRecord::Terminal(terminal)] = records.as_slice() else {
            panic!("{statement}: not a header and a terminal: {body}");
        };
        assert_eq!(terminal.handle, Some(handle), "{statement}");
        assert_eq!(
            terminal.body,
            WireTerminalBody::Error {
                code: RESOURCE_LIMIT.code,
                message: RESOURCE_LIMIT.message.to_owned(),
            },
            "{statement}"
        );

        let outcome = served.grpc(statement).await;
        assert_eq!(outcome.status, tonic::Code::Ok, "{statement}");
        let messages: Vec<proto::RowBatch> = outcome.decode_all();
        assert!(
            matches!(
                messages.as_slice(),
                [
                    proto::RowBatch {
                        body: Some(proto::row_batch::Body::Header(_)),
                        ..
                    },
                    proto::RowBatch {
                        body: Some(proto::row_batch::Body::Terminal(_)),
                        ..
                    },
                ]
            ),
            "{statement}: {messages:?}"
        );
        let failed = consume_proto_run(&messages).expect("a whole stream");
        let ReadOutcome::Failure { failure, .. } = failed else {
            panic!("{statement}: {failed:?}");
        };
        assert_eq!(failure.code, RESOURCE_LIMIT.code, "{statement}");
        assert_eq!(failure.message, RESOURCE_LIMIT.message, "{statement}");
    }

    drop(held);
    served.assert_still_serves().await;
}

/// A served store whose last row, reached after a first batch of rows, fails a scan of `v`.
fn failing(label: &str, last: Value, max_batch_bytes: usize) -> (Served, String) {
    let config = ServerConfig {
        max_batch_bytes,
        ..ServerConfig::default()
    };
    let served = Served::start(label, WriteLimits::default(), config, ROWS, Some(last));
    let statement = format!("MATCH (i:Item) WHERE '{MARKER}' <> '' RETURN i.v AS x");
    (served, statement)
}

fn too_deep() -> Value {
    (0..MAX_NESTING_DEPTH + 5).fold(Value::Int(1), |inner, _| Value::List(vec![inner]))
}

/// The engine refuses the last value: it is nested deeper than a result may be.
fn deep_row(label: &str) -> (Served, String) {
    failing(label, too_deep(), 1024 * 1024)
}

/// The last value cannot be sent: it is larger than a response message may be.
fn large_row(label: &str) -> (Served, String) {
    failing(label, Value::Str(MARKER.repeat(1_000)), 4096)
}

#[tokio::test(flavor = "current_thread")]
async fn a_buffered_read_that_fails_late_answers_only_the_error_over_http() {
    let (served, statement) = deep_row("limit-deep");
    let (status, body, handle) = served.http(&statement, WireFramingPreference::Json).await;
    let shape = Shape::Terminal(&handle);
    served.assert_http("engine", status, &body, RESOURCE_LIMIT, shape);
    served.assert_still_serves().await;

    let (served, statement) = large_row("limit-large");
    let (status, body, _) = served.http(&statement, WireFramingPreference::Json).await;
    served.assert_http("cap", status, &body, OVERFLOW, Shape::Document);
    served.assert_still_serves().await;
}

/// The header and the rows of a stream, and its terminal if it has one.
fn stream_records(what: &str, body: &str) -> Vec<WireNdjsonRecord> {
    let records: Vec<WireNdjsonRecord> = body
        .lines()
        .map(|line| from_json(line).unwrap_or_else(|e| panic!("{what}: {e:?}")))
        .collect();
    assert!(matches!(records[0], WireNdjsonRecord::Header(_)), "{what}");
    records
}

#[tokio::test(flavor = "current_thread")]
async fn a_stream_that_fails_in_the_engine_after_rows_ends_in_an_error_record_over_http() {
    let (what, expected) = ("engine", RESOURCE_LIMIT);
    let (served, statement) = deep_row("limit-ndjson");
    let (status, body, handle, cut) = served.stream(&statement).await;
    assert_eq!((status, cut), (StatusCode::OK, false), "{what}");
    served.assert_redacted(what, body.as_bytes());
    let mut records = stream_records(what, &body);
    let Some(WireNdjsonRecord::Terminal(terminal)) = records.pop() else {
        panic!("{what}: the stream has no terminal");
    };
    let rows = &records[1..];
    assert!(!rows.is_empty() && rows.len() < ROWS as usize, "{what}");
    assert!(rows
        .iter()
        .all(|record| matches!(record, WireNdjsonRecord::Row(_))));
    assert_eq!(terminal.format_version, WIRE_VERSION, "{what}");
    assert_eq!(terminal.handle, Some(handle), "{what}");
    assert_eq!(
        terminal.body,
        WireTerminalBody::Error {
            code: expected.code,
            message: expected.message.to_owned(),
        },
        "{what}"
    );
    served.assert_still_serves().await;
}

/// A row that cannot be sent cuts a started stream off: no code reaches the client, and no
/// terminal record says the result is whole.
#[tokio::test(flavor = "current_thread")]
async fn a_stream_with_a_row_over_the_cap_is_cut_off_over_http() {
    let what = "cap";
    let (served, statement) = large_row("limit-ndjson-cap");
    let (status, body, _, cut) = served.stream(&statement).await;
    assert_eq!((status, cut), (StatusCode::OK, true), "{what}");
    served.assert_redacted(what, body.as_bytes());
    assert!(body.ends_with('\n'), "{what}: a partial record");
    let records = stream_records(what, &body);
    let rows = &records[1..];
    assert_eq!(rows.len(), ROWS as usize, "{what}");
    assert!(rows
        .iter()
        .all(|record| matches!(record, WireNdjsonRecord::Row(_))));
    served.assert_still_serves().await;
}

/// An engine failure after rows is a terminal message under an OK status; a row that cannot be
/// sent is a failing status after the rows before it.
#[tokio::test(flavor = "current_thread")]
async fn a_stream_that_fails_after_rows_says_so_over_grpc() {
    for ((served, statement), expected) in [
        (deep_row("limit-grpc-deep"), RESOURCE_LIMIT),
        (large_row("limit-grpc-large"), OVERFLOW),
    ] {
        let what = expected.message;
        let handle = handle();
        let outcome = served
            .grpc_with(&statement, &handle, GrpcConfig::default())
            .await;
        let mut batches = outcome.decode_all::<proto::RowBatch>();
        for message in &outcome.messages {
            served.assert_redacted(what, message);
        }
        assert!(outcome.request_id.is_some(), "{what}");
        if expected.code == WireErrorCode::ResponseBufferOverflow {
            served.assert_grpc(what, &outcome, expected);
        } else {
            assert_eq!(
                (outcome.status, outcome.status_source),
                (tonic::Code::Ok, grpc::StatusSource::Trailers),
                "{what}"
            );
            let Some(proto::row_batch::Body::Terminal(terminal)) = batches.pop().unwrap().body
            else {
                panic!("{what}: the stream has no terminal");
            };
            assert_eq!(terminal.format_version, WIRE_VERSION.0, "{what}");
            let sent = proto::wire_query_handle_to_proto(&handle);
            assert_eq!(terminal.handle, Some(sent), "{what}");
            let Some(proto::terminal_envelope::Body::Error(error)) = terminal.body else {
                panic!("{what}: not an error terminal");
            };
            assert_eq!(
                (error.code, error.message.as_str()),
                (expected.detail_code as i32, expected.message),
                "{what}"
            );
        }
        assert!(
            matches!(batches[0].body, Some(proto::row_batch::Body::Header(_))),
            "{what}"
        );
        let rows: usize = batches[1..]
            .iter()
            .map(|batch| match &batch.body {
                Some(proto::row_batch::Body::Rows(rows)) => rows.rows.len(),
                other => panic!("{what}: unexpected message: {other:?}"),
            })
            .sum();
        // The engine fails the batch that holds the last row; a row over the cap stops at itself.
        let most = match expected.code {
            WireErrorCode::ResponseBufferOverflow => ROWS as usize,
            _ => ROWS as usize - 1,
        };
        assert!(rows > 0 && rows <= most, "{what}: {rows}");
        served.assert_still_serves().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_write_that_meets_a_resource_limit_writes_nothing() {
    let served = Served::start(
        "limit-write-resource",
        WriteLimits::default(),
        ServerConfig::default(),
        2,
        Some(too_deep()),
    );
    let before = served.nodes();
    let statement = format!("MATCH (i:Item) CREATE (:Copy {{m: '{MARKER}'}}) RETURN i.v");

    for framing in [WireFramingPreference::Json, WireFramingPreference::Ndjson] {
        let (status, body, handle) = served.http(&statement, framing).await;
        let shape = admitted(framing, &handle);
        served.assert_http("HTTP write", status, &body, RESOURCE_LIMIT, shape);
        assert_eq!(served.nodes(), before);
    }
    let outcome = served.grpc(&statement).await;
    served.assert_grpc("gRPC write", &outcome, RESOURCE_LIMIT);
    assert_eq!(served.nodes(), before);
    served.assert_still_serves().await;
}

/// A request cap above the parameter limit, so that the parameter limit is the one met.
const RAISED_CAP: usize = 32 << 20;

/// A statement sent with `$p`.
fn with_p(statement: &str, p: Option<WireCell>) -> String {
    let plain = request(statement, handle(), WireFramingPreference::Json);
    let mut request: WireRequest = from_json(&plain).unwrap();
    request.params.extend(p.map(|p| ("p".to_owned(), p)));
    to_json(&request).unwrap()
}

/// The rows of a statement that must succeed.
async fn rows(served: &Served, statement: &str, p: Option<WireCell>) -> Vec<Vec<WireCell>> {
    let (status, body, _) = served.post(with_p(statement, p)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    match decode_response(body.as_bytes()).unwrap().body {
        WireResponseBody::Rows { rows, .. } => rows,
        _ => Vec::new(),
    }
}

/// A JSON string of `len` bytes, its quotes included.
fn json_text(len: usize) -> String {
    format!("\"{}\"", "x".repeat(len - 2))
}

/// A JSON list of `len` bytes made of texts that are each within their own limit.
fn json_list(len: usize) -> String {
    const ITEM: usize = 1_000_000;
    let full = (len - 2) / (ITEM + 1);
    let mut items = vec![json_text(ITEM); full];
    items.push(json_text(len - 2 - full * (ITEM + 1)));
    let span = format!("[{}]", items.join(","));
    assert_eq!(span.len(), len);
    span
}

/// A protobuf text that encodes to `len` bytes, near the value limit.
fn proto_text(len: usize) -> proto::Value {
    proto::wire_cell_to_value(&WireCell::Str("x".repeat(len - 4)))
}

fn proto_list(values: Vec<proto::Value>) -> proto::Value {
    proto::Value {
        kind: Some(proto::value::Kind::ListValue(proto::ListValue { values })),
    }
}

/// A protobuf list of `len` bytes, near the parameter limit.
fn proto_list_of(len: usize) -> proto::Value {
    let mut items = vec![proto_text(1_000_000); 16];
    items.push(proto_text(len - 5 - 16 * 1_000_004 - 4));
    let made = proto_list(items);
    assert_eq!(made.encoded_len(), len);
    made
}

#[tokio::test(flavor = "current_thread")]
async fn a_parameter_is_taken_at_each_limit_and_refused_one_byte_over() {
    const COUNT: &str = "UNWIND $p AS x RETURN count(x)";
    let mut served = Served::start(
        "limit-param",
        WriteLimits::default(),
        Default::default(),
        1,
        None,
    );
    let adapter = HttpAdapter::new(Arc::clone(served.service()), 16 << 20, RAISED_CAP);
    served.app = Some(adapter.into_router());
    let config = GrpcConfig {
        max_request_bytes: RAISED_CAP,
        ..GrpcConfig::default()
    };
    let (value, parameter) = (MAX_VALUE_BYTES, MAX_PARAMETER_BYTES);
    // The statement, the parameter in each form, and whether it is within the limits.
    let mut cases = vec![
        (COUNT, json_list(parameter), proto_list_of(parameter), true),
        (
            COUNT,
            json_list(parameter + 1),
            proto_list_of(parameter + 1),
            false,
        ),
    ];
    for (len, within) in [(value, true), (value + 1, false)] {
        cases.push(("RETURN 1", json_text(len), proto_text(len), within));
        let inside = format!("[{}]", json_text(len));
        cases.push((
            "RETURN 1",
            inside,
            proto_list(vec![proto_text(len)]),
            within,
        ));
    }
    for (statement, span, value, within) in cases {
        let plain = with_p(statement, None);
        let body = plain.replace("\"params\":{}", &format!("\"params\":{{\"p\":{span}}}"));
        let (status, body, _) = served.post(body).await;
        let outcome = served
            .grpc_run(statement, &handle(), config, Some(value))
            .await;
        if within {
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(
                outcome.status,
                tonic::Code::Ok,
                "{:?}",
                outcome.grpc_message
            );
        } else {
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
            let error = decode_error_response(body.as_bytes()).unwrap();
            assert_eq!(error.code, WireErrorCode::InvalidArgument);
            assert_eq!(outcome.status, tonic::Code::InvalidArgument);
        }
    }
}

fn people(count: i64) -> WireCell {
    let person = |i: i64| {
        let text = |t: String| WireCell::Str(t);
        WireCell::Map(BTreeMap::from([
            ("id".to_owned(), WireCell::Int(i)),
            ("name".to_owned(), text(format!("Person number {i:05}"))),
            (
                "email".to_owned(),
                text(format!("person{i:05}@example.org")),
            ),
            (
                "address".to_owned(),
                text(format!("{i} Example Street, Springfield")),
            ),
        ]))
    };
    WireCell::List((0..count).map(person).collect())
}

#[tokio::test(flavor = "current_thread")]
async fn ten_thousand_rows_are_written_through_unwind_under_the_default_cap() {
    const CREATE: &str =
        "UNWIND $p AS r CREATE (:Person {id: r.id, name: r.name, email: r.email, address: r.address})";
    const PEOPLE: i64 = 10_000;
    let served = Served::start(
        "limit-rows",
        WriteLimits::default(),
        Default::default(),
        1,
        None,
    );
    let people = people(PEOPLE);
    // Larger than one value may be in an answer.
    let value = proto::wire_cell_to_value(&people);
    assert!(value.encoded_len() > MAX_VALUE_BYTES);
    rows(&served, CREATE, Some(people)).await;
    let outcome = served
        .grpc_run(CREATE, &handle(), GrpcConfig::default(), Some(value))
        .await;
    assert_eq!(
        outcome.status,
        tonic::Code::Ok,
        "{:?}",
        outcome.grpc_message
    );
    let totals = rows(&served, "MATCH (p:Person) RETURN count(p), sum(p.id)", None).await;
    let expected = [2 * PEOPLE, PEOPLE * (PEOPLE - 1)].map(WireCell::Int);
    assert_eq!(totals, vec![expected.to_vec()]);
}

#[tokio::test(flavor = "current_thread")]
async fn a_stored_list_too_large_to_return_is_read_element_by_element() {
    const UNWOUND: &str = "MATCH (n:Big) WITH n.l AS l UNWIND l AS x RETURN x";
    let served = Served::start(
        "limit-stored",
        WriteLimits::default(),
        Default::default(),
        1,
        None,
    );
    let items: Vec<WireCell> = (0..2_000)
        .map(|i| WireCell::Str(format!("{i:04}{}", "x".repeat(1_000))))
        .collect();
    let list = Some(WireCell::List(items.clone()));
    rows(&served, "CREATE (:Big {l: $p})", list).await;

    for statement in ["MATCH (n:Big) RETURN n.l", "MATCH (n:Big) RETURN n"] {
        let (status, body, _) = served.http(statement, WireFramingPreference::Json).await;
        served.assert_http(statement, status, &body, OVERFLOW, Shape::Document);
        served.assert_grpc(statement, &served.grpc(statement).await, OVERFLOW);
    }
    served.assert_still_serves().await;

    let back = rows(&served, UNWOUND, None).await;
    assert_eq!(
        back,
        items.iter().map(|x| vec![x.clone()]).collect::<Vec<_>>()
    );
    let outcome = served.grpc(UNWOUND).await;
    assert_eq!(
        outcome.status,
        tonic::Code::Ok,
        "{:?}",
        outcome.grpc_message
    );
    let mut column = Vec::new();
    for message in &outcome.messages {
        let batch = proto::RowBatch::decode(message.clone()).unwrap();
        if let Some(proto::row_batch::Body::Rows(batch)) = batch.body {
            column.extend(batch.rows.into_iter().flat_map(|row| row.values));
        }
    }
    let sent: Vec<_> = items.iter().map(proto::wire_cell_to_value).collect();
    assert_eq!(column, sent);
}

/// The column names of a stream's header over gRPC.
fn grpc_columns(outcome: &grpc::GrpcOutcome) -> Vec<String> {
    let first = outcome.decode_all::<proto::RowBatch>().remove(0);
    match first.body {
        Some(proto::row_batch::Body::Header(header)) => header.columns,
        other => panic!("not a header: {other:?}"),
    }
}

/// An item without an alias is named by its text, which is cut, and whose blanks are one: a long
/// item does not make a header over the cap. Enough long names still do.
#[tokio::test(flavor = "current_thread")]
async fn column_names_from_source_text_keep_a_header_under_the_cap() {
    let config = ServerConfig {
        max_batch_bytes: 4096,
        ..ServerConfig::default()
    };
    let served = Served::start("column-names", WriteLimits::default(), config, 1, None);
    let long = format!("size(['{}'])", "a".repeat(5_000));
    let cut = format!("{}...", &long[..1021]);
    let spaced = format!("1 +{}1", " ".repeat((1 << 20) + 1));
    for (item, name) in [(&long, cut.as_str()), (&spaced, "1 + 1")] {
        let statement = format!("RETURN {item}");
        for framing in [WireFramingPreference::Json, WireFramingPreference::Ndjson] {
            let (status, body, _) = served.http(&statement, framing).await;
            assert_eq!(status, StatusCode::OK, "{name}");
            assert!(body.contains(&format!("[\"{name}\"]")), "{body}");
        }
        let outcome = served.grpc(&statement).await;
        assert_eq!(outcome.status, tonic::Code::Ok, "{name}");
        assert_eq!(grpc_columns(&outcome), [name]);
    }

    let statement = format!("RETURN {}", [long.as_str(); 5].join(", "));
    let (status, body, _) = served.http(&statement, WireFramingPreference::Ndjson).await;
    served.assert_http("header", status, &body, OVERFLOW, Shape::Document);
    let outcome = served.grpc(&statement).await;
    served.assert_grpc("header", &outcome, OVERFLOW);
    served.assert_still_serves().await;
}
