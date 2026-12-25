//! A client that stops taking a streamed read's response: the read's slot, memory and snapshot come
//! back within a bound whether or not it ever reads again, and what it reads afterwards does not
//! pass for a complete result. A client that reads slowly gets the whole result, however long its
//! rows stay in the row channel.
//!
//! The clients are plain sockets against real listeners.

#[path = "support/stalled_clients.rs"]
mod clients;

use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use grax::{Database, SchedulerConfig};
use grax_server::{ExecutionService, GrpcConfig, HttpConfig, Listener, ServerConfig};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{proto, WireErrorCode, WireFramingPreference, WireTerminalBody};
use prost::Message as _;

use clients::*;

/// The limit under test, and how long past it the test waits before calling the read held.
const LIMIT: Duration = Duration::from_secs(1);
const BOUND: Duration = Duration::from_secs(10);
/// Long enough for the buffers to fill first, so that the deadline passes on a stalled stream.
const DEADLINE: Duration = Duration::from_secs(8);

#[derive(Clone, Copy)]
enum Limit {
    SlowClient,
    Deadline,
}

#[derive(Clone, Copy)]
enum Transport {
    Http,
    Grpc,
}

#[tokio::test]
async fn http_stalled_reader_is_released_by_the_slow_client_limit() {
    stalled_reader(Transport::Http, Limit::SlowClient).await;
}

#[tokio::test]
async fn http_stalled_reader_is_released_by_the_query_deadline() {
    stalled_reader(Transport::Http, Limit::Deadline).await;
}

#[tokio::test]
async fn grpc_stalled_reader_is_released_by_the_slow_client_limit() {
    stalled_reader(Transport::Grpc, Limit::SlowClient).await;
}

#[tokio::test]
async fn grpc_stalled_reader_is_released_by_the_query_deadline() {
    stalled_reader(Transport::Grpc, Limit::Deadline).await;
}

/// A database of `rows` blobs, with no repeat scheduler ticks, so that a count of open read
/// transactions above the one taken here is a read's own.
struct Store {
    database: OwnedTemporaryDatabase<Database>,
    idle_reads: u64,
}

impl Store {
    async fn seeded(rows: i64) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("stalled-reader").expect("reserve"),
        );
        let quiet = SchedulerConfig {
            poll_interval: Duration::from_secs(3600),
            ..SchedulerConfig::default()
        };
        let database = OwnedTemporaryDatabase::create(&cleanup, |path| {
            Database::create_with_scheduler_config(path, quiet)
        })
        .expect("create database");
        let db = database.handle();
        assert!(wait_until(PATIENT, || db.scheduler_idle_waits() >= 1).await);
        seed(db, rows);
        let idle_reads = db.storage().open_read_txn_count();
        Self {
            database,
            idle_reads,
        }
    }

    fn db(&self) -> &Database {
        self.database.handle()
    }

    fn close(self) {
        self.database.close().expect("close database");
    }
}

/// One read at a time, so a second shows whether the first still holds its place.
fn one_read() -> ServerConfig {
    ServerConfig {
        max_read_concurrency: 1,
        max_inflight_reads: 1,
        ..ServerConfig::default()
    }
}

async fn open(service: &Arc<ExecutionService>, transport: Transport) -> (Listener, TcpStream) {
    match transport {
        Transport::Http => {
            let listener = Listener::bind_http(service.clone(), HttpConfig::default())
                .await
                .expect("HTTP binds");
            let client = send_http(listener.bound_addr(), WireFramingPreference::Ndjson);
            (listener, client)
        }
        Transport::Grpc => {
            let listener = Listener::bind_grpc(service.clone(), GrpcConfig::default())
                .await
                .expect("gRPC binds");
            let client = send_grpc(listener.bound_addr());
            (listener, client)
        }
    }
}

async fn next_read_is_admitted(service: &ExecutionService) -> bool {
    let next = service
        .execute_read(
            "MATCH (p:Person) RETURN p.seq LIMIT 1".to_owned(),
            Default::default(),
        )
        .await;
    next.is_ok()
}

async fn finish(service: Arc<ExecutionService>, listener: Listener, store: Store) {
    grax_server::shutdown(service).await.expect("shutdown");
    let _ = listener.join_until(Instant::now() + PATIENT).await;
    store.close();
}

async fn stalled_reader(transport: Transport, limit: Limit) {
    let store = Store::seeded(ROWS).await;
    // One batch in the channel, so the producer is still reading the store when the client stops.
    let mut config = ServerConfig {
        batch_channel_capacity: 1,
        slow_client_timeout: Duration::from_secs(600),
        default_query_deadline: Duration::from_secs(300),
        ..one_read()
    };
    match limit {
        Limit::SlowClient => config.slow_client_timeout = LIMIT,
        Limit::Deadline => config.default_query_deadline = DEADLINE,
    }
    let floor = config.min_per_query_budget;
    let service = ExecutionService::start(store.db().clone(), config).expect("start");
    let idle = service.reserved_bytes();

    let (listener, mut client) = open(&service, transport).await;

    // The client reads nothing from here on.
    let admitted = wait_until(PATIENT, || service.reserved_bytes() >= idle + floor).await;
    assert!(admitted, "the read was never admitted");
    let released = wait_until(DEADLINE + BOUND, || service.reserved_bytes() < idle + floor).await;
    assert!(
        released,
        "the stalled read still holds {} bytes",
        service.reserved_bytes() - idle
    );
    assert!(
        next_read_is_admitted(&service).await,
        "the only read slot is still taken"
    );
    let db = store.db().clone();
    let idle_reads = store.idle_reads;
    assert!(
        wait_until(BOUND, || db.storage().open_read_txn_count() == idle_reads).await,
        "the read's snapshot is still open"
    );
    drop(db);

    // The client starts reading again.
    tokio::task::spawn_blocking(move || match (transport, limit) {
        (Transport::Http, _) => assert_http_end(&mut client),
        // The message it was not taking goes too, with the connection.
        (Transport::Grpc, Limit::SlowClient) => assert_closed(&mut client),
        (Transport::Grpc, Limit::Deadline) => assert_grpc_end(&mut client),
    })
    .await
    .expect("the client's end");

    finish(service, listener, store).await;
}

/// Slow for several times the limit, then as fast as it comes.
const SLOW_LIMIT: Duration = Duration::from_secs(2);
const SLOW: Pace = Some((256 * 1024, Duration::from_secs(12)));

#[tokio::test]
async fn a_slow_http_client_keeps_a_read_that_waits_on_it() {
    slow_reader(Transport::Http).await;
}

#[tokio::test]
async fn a_slow_grpc_client_keeps_a_read_that_waits_on_it() {
    slow_reader(Transport::Grpc).await;
}

async fn slow_reader(transport: Transport) {
    let store = Store::seeded(ROWS).await;
    // One batch in the channel, so the producer waits on this client for as long as it can.
    let config = ServerConfig {
        batch_channel_capacity: 1,
        slow_client_timeout: SLOW_LIMIT,
        ..one_read()
    };
    let service = ExecutionService::start(store.db().clone(), config).expect("start");
    let (listener, mut client) = open(&service, transport).await;

    let rows = tokio::task::spawn_blocking(move || match transport {
        Transport::Http => read_http_rows(&mut client, SLOW),
        Transport::Grpc => read_grpc_rows(&mut client, SLOW),
    })
    .await
    .expect("the slow client");
    assert_eq!(rows, Some(ROWS as u64), "the slow client was cut");

    finish(service, listener, store).await;
}

/// One record far larger than the client takes in a limit's time.
#[tokio::test]
async fn a_slow_http2_client_gets_the_whole_of_a_large_row() {
    const ROWS: i64 = 100;
    // Each column is one value, under the cap on a value's size.
    const COLUMNS: [&str; 5] = ["a", "b", "c", "d", "e"];
    let store = Store::seeded(ROWS).await;
    let config = ServerConfig {
        max_batch_bytes: 8 << 20,
        slow_client_timeout: SLOW_LIMIT,
        ..one_read()
    };
    let service = ExecutionService::start(store.db().clone(), config).expect("start");
    let listener = Listener::bind_http(service.clone(), HttpConfig::default())
        .await
        .expect("HTTP binds");
    let address = listener.bound_addr();

    let body = tokio::task::spawn_blocking(move || {
        let columns = COLUMNS.map(|name| format!("collect(p.blob) AS {name}"));
        let statement = format!("MATCH (p:Person) RETURN {}", columns.join(", "));
        read_h2_body(&mut send_h2_stream(address, &statement), SLOW)
    })
    .await
    .expect("the slow client")
    .expect("the slow client was cut");
    let records = std::str::from_utf8(&body).expect("UTF-8");
    assert!(
        records.len() > COLUMNS.len() * ROWS as usize * BLOB,
        "the row is missing"
    );
    let last = records.lines().last().expect("a terminal record");
    assert!(last.contains(r#""kind":"clean""#), "got {last}");

    finish(service, listener, store).await;
}

#[tokio::test]
async fn a_stalled_http2_stream_is_released_and_its_connection_kept() {
    let store = Store::seeded(ROWS).await;
    let config = ServerConfig {
        batch_channel_capacity: 1,
        slow_client_timeout: LIMIT,
        ..one_read()
    };
    let floor = config.min_per_query_budget;
    let service = ExecutionService::start(store.db().clone(), config).expect("start");
    let idle = service.reserved_bytes();
    let listener = Listener::bind_http(service.clone(), HttpConfig::default())
        .await
        .expect("HTTP binds");
    let address = listener.bound_addr();

    // It takes no more than the first window, while the server waits for another call's body.
    let mut client = tokio::task::spawn_blocking(move || {
        let mut client = send_h2_stream(address, SCAN);
        send_unfinished_h2_request(&mut client);
        read_to_h2_headers(&mut client);
        client
    })
    .await
    .expect("the client");

    let released = wait_until(BOUND, || service.reserved_bytes() < idle + floor).await;
    assert!(released, "the stalled stream still holds its memory");
    assert!(
        next_read_is_admitted(&service).await,
        "the only read slot is still taken"
    );

    let body = tokio::task::spawn_blocking(move || {
        grant(&mut client, 1 << 30);
        read_h2_body(&mut client, None)
    })
    .await
    .expect("the client's end")
    .expect("the connection was closed");
    let records = std::str::from_utf8(&body).expect("UTF-8");
    let last = records.lines().last().expect("a terminal record");
    assert!(
        last.contains(r#""kind":"reason""#) && last.contains(r#""reason":"cancelled""#),
        "got {last}"
    );

    finish(service, listener, store).await;
}

/// A `Run` call over `connection`, whose request is still to be sent.
async fn open_run(
    connection: h2::client::SendRequest<Bytes>,
) -> (
    h2::client::SendRequest<Bytes>,
    h2::client::ResponseFuture,
    h2::SendStream<Bytes>,
) {
    let request = axum::http::Request::post("http://localhost/grax.v1.Grax/Run")
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(())
        .expect("a request");
    let mut connection = connection.ready().await.expect("the connection");
    let (response, sent) = connection.send_request(request, false).expect("a call");
    (connection, response, sent)
}

/// The whole of a response body, taken as it comes, and its trailing `grpc-status`.
async fn take(mut body: h2::RecvStream) -> (Vec<u8>, String) {
    let mut data = Vec::new();
    while let Some(piece) = body.data().await {
        let piece = piece.expect("the stream was reset");
        body.flow_control()
            .release_capacity(piece.len())
            .expect("capacity");
        data.extend_from_slice(&piece);
    }
    let trailers = body.trailers().await.expect("trailers").expect("a status");
    let status = trailers["grpc-status"]
        .to_str()
        .expect("a number")
        .to_owned();
    (data, status)
}

/// The messages of a gRPC body, and whether it ends inside one.
fn messages(mut data: &[u8]) -> (Vec<&[u8]>, bool) {
    let mut whole = Vec::new();
    while let [_, a, b, c, d, after @ ..] = data {
        let length = u32::from_be_bytes([*a, *b, *c, *d]) as usize;
        if after.len() < length {
            return (whole, true);
        }
        whole.push(&after[..length]);
        data = &after[length..];
    }
    (whole, !data.is_empty())
}

#[tokio::test]
async fn a_stalled_grpc_stream_is_released_and_its_connection_kept() {
    let store = Store::seeded(ROWS).await;
    let config = ServerConfig {
        batch_channel_capacity: 1,
        slow_client_timeout: LIMIT,
        ..one_read()
    };
    let floor = config.min_per_query_budget;
    let service = ExecutionService::start(store.db().clone(), config).expect("start");
    let idle = service.reserved_bytes();
    let listener = Listener::bind_grpc(service.clone(), GrpcConfig::default())
        .await
        .expect("gRPC binds");

    let socket = tokio::net::TcpStream::connect(listener.bound_addr())
        .await
        .expect("connect");
    let (connection, driven) = h2::client::Builder::new()
        // Room on the connection for the other call, whatever the stalled one holds.
        .initial_connection_window_size(1 << 30)
        .handshake::<_, Bytes>(socket)
        .await
        .expect("a connection");
    let driven = tokio::spawn(driven);
    // The first call's response is not taken; the second's request has not all arrived.
    let (connection, response, mut sent) = open_run(connection).await;
    sent.send_data(run_message(SCAN).into(), true)
        .expect("the request");
    let stalled = response.await.expect("a response").into_body();
    let (_connection, other, mut sent) = open_run(connection).await;
    let message = run_message("MATCH (p:Person) RETURN p.blob AS blob LIMIT 100");
    let (first, rest) = message.split_at(message.len() - 4);
    sent.send_data(Bytes::copy_from_slice(first), false)
        .expect("part of a request");

    let released = wait_until(BOUND, || service.reserved_bytes() < idle + floor).await;
    assert!(released, "the stalled stream still holds its memory");
    assert!(
        next_read_is_admitted(&service).await,
        "the only read slot is still taken"
    );
    let db = store.db().clone();
    let idle_reads = store.idle_reads;
    assert!(
        wait_until(BOUND, || db.storage().open_read_txn_count() == idle_reads).await,
        "the read's snapshot is still open"
    );
    drop(db);

    sent.send_data(Bytes::copy_from_slice(rest), true)
        .expect("the rest of the request");
    let (data, status) = take(other.await.expect("the other call").into_body()).await;
    assert_eq!(status, "0");
    let (other_messages, cut) = messages(&data);
    assert!(!cut);
    let last =
        proto::RowBatch::decode(*other_messages.last().expect("a message")).expect("a batch");
    let Some(proto::row_batch::Body::Terminal(terminal)) = last.body else {
        panic!("the other call has no terminal message");
    };
    let end = proto::proto_to_terminal_envelope(&terminal).expect("a terminal");
    assert!(
        matches!(&end.body, WireTerminalBody::Clean { stats } if stats.rows_returned == 100),
        "the other call did not finish whole: {:?}",
        end.body
    );

    // Given room, the released stream ends as cancelled, inside the message it was sending.
    let (data, status) = take(stalled).await;
    assert_eq!(status, "1", "not CANCELLED");
    assert!(messages(&data).1, "the message was not cut");

    driven.abort();
    finish(service, listener, store).await;
}

/// Lines written by the server, for the access line of one call.
#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Lines {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("lines").extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Lines {
    fn access(&self) -> Option<String> {
        let written = String::from_utf8_lossy(&self.0.lock().expect("lines")).into_owned();
        written
            .lines()
            .find(|line| line.contains("grax_server::access"))
            .map(str::to_owned)
    }
}

#[tokio::test]
async fn a_failed_grpc_read_keeps_its_code_when_the_response_is_cut() {
    let lines = Lines::default();
    let writer = lines.clone();
    let _logged = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish(),
    );
    let store = Store::seeded(ROWS).await;
    let config = ServerConfig {
        // Room for the reading to reach the failure with its earlier rows still to be sent.
        batch_channel_capacity: 64,
        slow_client_timeout: Duration::from_secs(120),
        ..one_read()
    };
    let service = ExecutionService::start(store.db().clone(), config).expect("start");
    let listener = Listener::bind_grpc(service.clone(), GrpcConfig::default())
        .await
        .expect("gRPC binds");
    let socket = tokio::net::TcpStream::connect(listener.bound_addr())
        .await
        .expect("connect");
    let (connection, driven) = h2::client::handshake(socket).await.expect("a connection");
    let driven = tokio::spawn(driven);
    let (_connection, response, mut sent) = open_run(connection).await;
    // The sum overflows from the 1002nd row.
    let statement = "MATCH (p:Person) RETURN p.blob AS blob, p.seq + 9223372036854774807 AS n";
    sent.send_data(run_message(statement).into(), true)
        .expect("the request");
    let mut body = response.await.expect("a response").into_body();

    // The client takes nothing for well over the second a read that has already failed is allowed.
    tokio::time::sleep(Duration::from_secs(4)).await;

    while let Some(piece) = body.data().await {
        let piece = piece.expect("the stream was reset");
        body.flow_control()
            .release_capacity(piece.len())
            .expect("capacity");
    }
    let trailers = body.trailers().await.expect("trailers").expect("a status");
    let status = tonic::Status::from_header_map(&trailers).expect("a status");
    let detail = proto::ErrorDetail::decode(status.details()).expect("a detail");
    assert_eq!(
        detail.code,
        proto::wire_error_code_to_proto(WireErrorCode::ArithmeticOverflow) as i32,
        "{status:?}"
    );
    assert!(wait_until(BOUND, || lines.access().is_some()).await);
    let line = lines.access().expect("the access line");
    assert!(
        line.contains("code=Some(ArithmeticOverflow)")
            && line.contains(&format!("status={}", status.code() as i32)),
        "{line}"
    );

    driven.abort();
    finish(service, listener, store).await;
}

#[tokio::test]
async fn a_grpc_read_with_no_window_is_released_while_the_listener_serves() {
    let store = Store::seeded(ROWS).await;
    let config = ServerConfig {
        batch_channel_capacity: 1,
        slow_client_timeout: LIMIT,
        ..one_read()
    };
    let floor = config.min_per_query_budget;
    let service = ExecutionService::start(store.db().clone(), config).expect("start");
    let idle = service.reserved_bytes();
    let listener = Listener::bind_grpc(service.clone(), GrpcConfig::default())
        .await
        .expect("gRPC binds");
    let address = listener.bound_addr();

    let mut client = tokio::task::spawn_blocking(move || send_grpc_without_window(address))
        .await
        .expect("the client");

    let released = wait_until(BOUND, || service.reserved_bytes() < idle + floor).await;
    assert!(released, "the read still holds its memory");
    assert!(
        next_read_is_admitted(&service).await,
        "the only read slot is still taken"
    );
    let db = store.db().clone();
    let idle_reads = store.idle_reads;
    assert!(
        wait_until(BOUND, || db.storage().open_read_txn_count() == idle_reads).await,
        "the read's snapshot is still open"
    );
    drop(db);
    assert!(
        wait_for_close(&mut client, BOUND).await,
        "the connection was left open"
    );

    finish(service, listener, store).await;
}

/// Either the body is cut short, or its last record says the result is not complete.
fn assert_http_end(stream: &mut TcpStream) {
    let end = read_http(stream, None);
    assert!(
        !matches!(end, Some(WireTerminalBody::Clean { .. })),
        "a stalled read ended as a complete result"
    );
}

/// The server closes the connection, although it is granted nothing.
fn assert_closed(stream: &mut TcpStream) {
    let began = Instant::now();
    while read_frame(stream).is_some() {
        assert!(began.elapsed() < BOUND, "the connection was left open");
    }
}

/// Either the stream is reset or cut short, or its last message says the result is not complete.
fn assert_grpc_end(stream: &mut TcpStream) {
    grant(stream, 1 << 30);
    let end = read_grpc(stream, None);
    assert!(
        !matches!(end, Some(WireTerminalBody::Clean { .. })),
        "a stalled read ended as a complete result"
    );
}
