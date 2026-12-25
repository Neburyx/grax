//! What an open server read sees while writes commit through the same service, and what ending one
//! read does to the others, over the public HTTP and gRPC surfaces.
//!
//! A read here is held open in mid-stream: its producer is stopped on a full one-batch channel, with
//! the rows the writes change still far ahead of it when the commit lands.

mod support;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use prost::Message as _;
use tower::ServiceExt as _;

use grax::{Database, SchedulerConfig};
use grax_core::{PropMap, Value};
use grax_server::{router, ExecutionService, GrpcAdapter, GrpcConfig, ServerConfig};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    from_json, proto, to_json, WireCancelRequest, WireCell, WireExecutionMode,
    WireFramingPreference, WireNdjsonRecord, WireQueryHandle, WireRequest, WireTerminalBody,
    WireTerminalReason, WIRE_VERSION,
};
use support::grpc;

/// About twenty engine batches of 1,024 rows. A stopped stream has read a few of them at most (the
/// gRPC encoder takes several ahead of what its client has read), so the last rows are still unread.
const ROWS: i64 = 20_000;
const SCAN: &str = "MATCH (p:Person) RETURN p.seq AS seq, p.v AS v";

/// Far above any body these scans produce.
const MAX_RESPONSE_BYTES: usize = 100_000_000;

/// `seq` to `v` for every `Person`.
type Model = BTreeMap<i64, i64>;

struct Store {
    database: Option<OwnedTemporaryDatabase<Database>>,
    /// Counted read transactions before any service or read.
    idle: u64,
}

impl Store {
    fn seeded(tag: &str) -> Self {
        let authority = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("held-reads-{tag}")).unwrap(),
        );
        // No repeat scheduler ticks, so the read transaction counts below are the reads' own.
        let quiet = SchedulerConfig {
            poll_interval: Duration::from_secs(3600),
            ..SchedulerConfig::default()
        };
        let database = OwnedTemporaryDatabase::create(&authority, |path| {
            Database::create_with_scheduler_config(path, quiet)
        })
        .expect("create database");
        let db = database.handle();
        wait_until("the scheduler parks", || db.scheduler_idle_waits() >= 1);
        let write = db.storage().begin_write().unwrap();
        let person = write.intern_label("Person").unwrap();
        let seq = write.intern_propkey("seq").unwrap();
        let v = write.intern_propkey("v").unwrap();
        for i in 0..ROWS {
            let mut props = PropMap::new();
            props.insert(seq, Value::Int(i));
            props.insert(v, Value::Int(0));
            write.create_node(vec![person], props).unwrap();
        }
        write.commit().unwrap();
        let idle = db.storage().open_read_txn_count();
        Self {
            database: Some(database),
            idle,
        }
    }

    fn db(&self) -> &Database {
        self.database.as_ref().unwrap().handle()
    }

    fn service(&self, reads: usize) -> Arc<ExecutionService> {
        let config = ServerConfig {
            max_read_concurrency: reads,
            max_inflight_reads: reads + 1,
            batch_channel_capacity: 1,
            // A held stream must not be reclaimed as a slow client while the test writes.
            slow_client_timeout: Duration::from_secs(600),
            // Nor ended by its deadline: the longest the default policy allows.
            default_query_deadline: Duration::from_secs(300),
            ..ServerConfig::default()
        };
        ExecutionService::start(self.db().clone(), config).expect("start service")
    }

    /// Exactly `held` reads are executing, each with its own read transaction.
    fn assert_held(&self, service: &ExecutionService, held: usize) {
        wait_until("the held reads and no other", || {
            service.active_reads() == held
                && self.db().storage().open_read_txn_count() == self.idle + held as u64
        });
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        if let Some(database) = self.database.take() {
            let closed = database.close();
            if !std::thread::panicking() {
                closed.expect("close temporary database");
            }
        }
    }
}

fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn initial_model() -> Model {
    (0..ROWS).map(|seq| (seq, 0)).collect()
}

fn next_handle() -> WireQueryHandle {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let mut bytes = [0; 16];
    bytes[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    WireQueryHandle::from_bytes(bytes)
}

/// One committed change to rows that a stopped stream has not reached: an update, a delete and a
/// create. `model` follows it.
async fn change(service: &ExecutionService, model: &mut Model, round: i64) {
    let updated = ROWS - 1;
    let deleted = ROWS - 1 - round;
    let created = ROWS + round;
    for statement in [
        format!("MATCH (p:Person) WHERE p.seq = {updated} SET p.v = {round}"),
        format!("MATCH (p:Person) WHERE p.seq = {deleted} DELETE p"),
        format!("CREATE (:Person {{seq: {created}, v: {round}}})"),
    ] {
        service
            .execute_write(statement, HashMap::new())
            .await
            .expect("a write commits while reads are open");
    }
    model.insert(updated, round);
    model.remove(&deleted);
    model.insert(created, round);
}

// ---- HTTP -------------------------------------------------------------------------------------

async fn post(app: &Router, path: &str, body: String) -> Response {
    let request = Request::builder()
        .header("host", "localhost")
        .method("POST")
        .uri(path)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .unwrap();
    app.clone().oneshot(request).await.expect("router responds")
}

/// Start a streaming scan. The returned body has not been read.
async fn open_http(app: &Router) -> (WireQueryHandle, Response) {
    let handle = next_handle();
    let request = WireRequest {
        query_handle: handle.clone(),
        requested_deadline: None,
        statement: SCAN.to_owned(),
        params: BTreeMap::new(),
        mode: WireExecutionMode::Read,
        framing: WireFramingPreference::Ndjson,
        format_version: WIRE_VERSION,
    };
    let response = post(app, "/query", to_json(&request).unwrap()).await;
    assert_eq!(response.status(), StatusCode::OK);
    (handle, response)
}

/// Read a whole NDJSON body: its rows and how it ended.
async fn drain_http(response: Response) -> (Model, usize, WireTerminalBody) {
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("collect the stream");
    let mut records = std::str::from_utf8(&bytes)
        .unwrap()
        .lines()
        .map(|line| from_json::<WireNdjsonRecord>(line).expect("an NDJSON record"));
    assert!(matches!(records.next(), Some(WireNdjsonRecord::Header(_))));
    let (mut rows, mut count) = (Model::new(), 0);
    for record in records {
        match record {
            WireNdjsonRecord::Row(row) => match row.values.as_slice() {
                [WireCell::Int(seq), WireCell::Int(v)] => {
                    rows.insert(*seq, *v);
                    count += 1;
                }
                other => panic!("unexpected row: {other:?}"),
            },
            WireNdjsonRecord::Terminal(envelope) => return (rows, count, envelope.body),
            WireNdjsonRecord::Header(_) => panic!("a second header"),
        }
    }
    panic!("the stream ended without a terminal");
}

/// The stream ended cleanly holding exactly `expected`, each row once.
async fn assert_http_view(response: Response, expected: &Model, who: &str) {
    let (rows, count, end) = drain_http(response).await;
    assert!(
        matches!(end, WireTerminalBody::Clean { .. }),
        "{who}: {end:?}"
    );
    assert_eq!(count, expected.len(), "{who}: a row count");
    assert_same_rows(&rows, expected, who);
}

/// Compare without printing thousands of rows on a failure.
fn assert_same_rows(rows: &Model, expected: &Model, who: &str) {
    let missing: Vec<_> = expected
        .iter()
        .filter(|(seq, v)| rows.get(*seq) != Some(*v))
        .take(5)
        .collect();
    let extra: Vec<_> = rows
        .keys()
        .filter(|seq| !expected.contains_key(*seq))
        .take(5)
        .collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "{who}: expected but not read {missing:?}, read but not expected {extra:?}"
    );
}

// ---- gRPC -------------------------------------------------------------------------------------

/// A `Run` stream and the rows read from it so far.
struct GrpcStream {
    call: grpc::GrpcCall,
    rows: Model,
}

/// Start a streaming scan and read its header and first rows.
async fn open_grpc(adapter: &GrpcAdapter) -> (WireQueryHandle, GrpcStream) {
    let handle = next_handle();
    let request = proto::RunRequest {
        format_version: WIRE_VERSION.0,
        statement: SCAN.to_owned(),
        mode: proto::ExecutionMode::Read as i32,
        query_handle: Some(proto::wire_query_handle_to_proto(&handle)),
        ..Default::default()
    };
    let mut call = grpc::call(
        adapter.clone(),
        "Run",
        grpc::frame(&request.encode_to_vec()),
    )
    .await;
    // Once rows have arrived the producer is running and holds its view.
    let header = next_batch(&mut call).await.expect("a header");
    assert!(matches!(
        header.body,
        Some(proto::row_batch::Body::Header(_))
    ));
    let mut rows = Model::new();
    match next_batch(&mut call).await.expect("first rows").body {
        Some(proto::row_batch::Body::Rows(batch)) => add_rows(&mut rows, batch),
        other => panic!("unexpected message: {other:?}"),
    }
    assert!(!rows.is_empty());
    (handle, GrpcStream { call, rows })
}

async fn next_batch(call: &mut grpc::GrpcCall) -> Option<proto::RowBatch> {
    let message = call.next_message().await?;
    Some(proto::RowBatch::decode(message).expect("a row batch"))
}

fn add_rows(rows: &mut Model, batch: proto::Rows) {
    for row in batch.rows {
        let values: Vec<i64> = row
            .values
            .iter()
            .map(|value| match value.kind {
                Some(proto::value::Kind::IntValue(int)) => int,
                ref other => panic!("unexpected value: {other:?}"),
            })
            .collect();
        match values[..] {
            [seq, v] => assert!(rows.insert(seq, v).is_none(), "a row arrived twice"),
            _ => panic!("unexpected row: {values:?}"),
        }
    }
}

/// Read a stream to its end: every row it delivered and how it ended.
async fn drain_grpc(mut stream: GrpcStream) -> (Model, WireTerminalBody) {
    while let Some(batch) = next_batch(&mut stream.call).await {
        match batch.body {
            Some(proto::row_batch::Body::Rows(batch)) => add_rows(&mut stream.rows, batch),
            Some(proto::row_batch::Body::Terminal(terminal)) => {
                let envelope = proto::proto_to_terminal_envelope(&terminal).unwrap();
                return (stream.rows, envelope.body);
            }
            other => panic!("unexpected message: {other:?}"),
        }
    }
    panic!("the stream ended without a terminal");
}

/// The stream ended cleanly holding exactly `expected`.
async fn assert_grpc_view(stream: GrpcStream, expected: &Model, who: &str) {
    let (rows, end) = drain_grpc(stream).await;
    assert!(
        matches!(end, WireTerminalBody::Clean { .. }),
        "{who}: {end:?}"
    );
    assert_same_rows(&rows, expected, who);
}

// ---- tests ------------------------------------------------------------------------------------

#[tokio::test]
async fn http_streams_each_keep_the_state_they_opened_on() {
    let store = Store::seeded("http-views");
    let service = store.service(4);
    let app = router(service.clone(), MAX_RESPONSE_BYTES);
    let mut model = initial_model();

    let first_state = model.clone();
    let (_, first) = open_http(&app).await;
    change(&service, &mut model, 1).await;
    store.assert_held(&service, 1);

    let second_state = model.clone();
    let (_, second) = open_http(&app).await;
    change(&service, &mut model, 2).await;
    store.assert_held(&service, 2);

    let (_, third) = open_http(&app).await;
    store.assert_held(&service, 3);

    // Out of opening order, so no stream's end is what lets another read its own state.
    assert_http_view(second, &second_state, "the second stream").await;
    store.assert_held(&service, 2);
    assert_http_view(first, &first_state, "the first stream").await;
    store.assert_held(&service, 1);
    assert_http_view(third, &model, "a stream opened after both writes").await;
    store.assert_held(&service, 0);
}

#[tokio::test]
async fn grpc_streams_each_keep_the_state_they_opened_on() {
    let store = Store::seeded("grpc-views");
    let service = store.service(4);
    let adapter = GrpcAdapter::new(service.clone(), GrpcConfig::default());
    let mut model = initial_model();

    let first_state = model.clone();
    let (_, first) = open_grpc(&adapter).await;
    change(&service, &mut model, 1).await;
    store.assert_held(&service, 1);

    let (_, second) = open_grpc(&adapter).await;
    store.assert_held(&service, 2);

    assert_grpc_view(first, &first_state, "the stream opened before the write").await;
    assert_grpc_view(second, &model, "the stream opened after the write").await;
    store.assert_held(&service, 0);
}

#[tokio::test]
async fn cancelling_one_http_stream_leaves_the_others_view_whole() {
    let store = Store::seeded("http-cancel");
    let service = store.service(4);
    let app = router(service.clone(), MAX_RESPONSE_BYTES);
    let mut model = initial_model();

    let (handle, cancelled) = open_http(&app).await;
    let kept_state = model.clone();
    let (_, kept) = open_http(&app).await;
    change(&service, &mut model, 1).await;
    store.assert_held(&service, 2);

    let cancel = WireCancelRequest {
        format_version: WIRE_VERSION,
        handle,
        control: Default::default(),
    };
    let response = post(&app, "/query/cancel", to_json(&cancel).unwrap()).await;
    assert_eq!(response.status(), StatusCode::OK);
    // The cancelled read gives up its view before anyone reads its body.
    store.assert_held(&service, 1);

    let (_, count, end) = drain_http(cancelled).await;
    assert!(
        matches!(
            end,
            WireTerminalBody::Reason {
                reason: WireTerminalReason::Cancelled,
                ..
            }
        ),
        "a cancelled stream says so and is not a clean end: {end:?}"
    );
    assert!(count < ROWS as usize, "only part of the rows: {count}");
    assert_http_view(kept, &kept_state, "the stream that was not cancelled").await;
    store.assert_held(&service, 0);
}

#[tokio::test]
async fn cancelling_one_grpc_stream_leaves_the_others_view_whole() {
    let store = Store::seeded("grpc-cancel");
    let service = store.service(4);
    let adapter = GrpcAdapter::new(service.clone(), GrpcConfig::default());
    let mut model = initial_model();

    let (handle, cancelled) = open_grpc(&adapter).await;
    let kept_state = model.clone();
    let (_, kept) = open_grpc(&adapter).await;
    change(&service, &mut model, 1).await;
    store.assert_held(&service, 2);

    let cancel = proto::CancelRequest {
        format_version: WIRE_VERSION.0,
        handle: Some(proto::wire_query_handle_to_proto(&handle)),
        control: None,
    };
    let outcome = grpc::call_message(adapter.clone(), "Cancel", &cancel).await;
    assert_eq!(outcome.status, tonic::Code::Ok);
    store.assert_held(&service, 1);

    let (rows, end) = drain_grpc(cancelled).await;
    assert!(
        matches!(
            end,
            WireTerminalBody::Reason {
                reason: WireTerminalReason::Cancelled,
                ..
            }
        ),
        "a cancelled stream says so and is not a clean end: {end:?}"
    );
    assert!(rows.len() < ROWS as usize, "only part of the rows");
    assert_grpc_view(kept, &kept_state, "the stream that was not cancelled").await;
    store.assert_held(&service, 0);
}

#[tokio::test]
async fn abandoning_one_stream_releases_its_view_and_no_other() {
    let store = Store::seeded("abandon");
    let service = store.service(4);
    let app = router(service.clone(), MAX_RESPONSE_BYTES);
    let adapter = GrpcAdapter::new(service.clone(), GrpcConfig::default());
    let mut model = initial_model();

    let kept_state = model.clone();
    let (_, http_dropped) = open_http(&app).await;
    let (_, http_kept) = open_http(&app).await;
    let (_, grpc_dropped) = open_grpc(&adapter).await;
    let (_, grpc_kept) = open_grpc(&adapter).await;
    change(&service, &mut model, 1).await;
    store.assert_held(&service, 4);

    drop(http_dropped);
    store.assert_held(&service, 3);
    drop(grpc_dropped);
    store.assert_held(&service, 2);

    assert_http_view(http_kept, &kept_state, "the HTTP stream still open").await;
    assert_grpc_view(grpc_kept, &kept_state, "the gRPC stream still open").await;
    store.assert_held(&service, 0);

    let (_, later) = open_http(&app).await;
    assert_http_view(later, &model, "a stream opened afterwards").await;
    store.assert_held(&service, 0);
}

#[tokio::test]
async fn a_queued_read_sees_the_state_at_the_time_it_runs() {
    let store = Store::seeded("queued");
    // One read executes at a time and one more may wait.
    let service = store.service(1);
    let app = router(service.clone(), MAX_RESPONSE_BYTES);
    let mut model = initial_model();

    let (_, running) = open_http(&app).await;
    store.assert_held(&service, 1);
    let waiting = tokio::spawn({
        let app = app.clone();
        async move { open_http(&app).await.1 }
    });
    let deadline = Instant::now() + Duration::from_secs(20);
    while service.read_queue_depth() != 1 {
        assert!(Instant::now() < deadline, "the second read queues");
        tokio::task::yield_now().await;
    }
    // Waiting, it holds no view.
    store.assert_held(&service, 1);

    change(&service, &mut model, 1).await;
    assert_eq!(service.read_queue_depth(), 1, "still waiting at the commit");
    assert!(!waiting.is_finished());

    drop(running);
    let response = waiting.await.expect("the queued read starts");
    assert_http_view(response, &model, "the read that waited through the write").await;
    store.assert_held(&service, 0);
}
