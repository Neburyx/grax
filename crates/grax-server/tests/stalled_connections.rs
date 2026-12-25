//! A connection whose client takes nothing is closed within a bound, so that it cannot keep what the
//! server holds for it, or a shutdown, for ever. A client that reads slowly gets the whole result.
//!
//! The clients are plain sockets against real listeners.

#[path = "support/stalled_clients.rs"]
mod clients;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::{Duration, Instant};

use grax::Database;
use grax_server::{
    shutdown_hosted, ExecutionService, GrpcConfig, HostedOptions, HttpConfig, Listener,
    ListenerOutcome, ServerConfig, ShutdownDeadlines,
};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::WireFramingPreference;

use clients::*;

/// The limit under test, and how long past it a test waits.
const LIMIT: Duration = Duration::from_secs(1);
const BOUND: Duration = Duration::from_secs(10);
/// Above `ANSWER` bytes of JSON, and under the response cap.
const BUFFERED_ROWS: i64 = 1_100;
const ANSWER: usize = BUFFERED_ROWS as usize * BLOB;
/// The slow client's limit and its rate.
const SLOW_LIMIT: Duration = Duration::from_secs(2);
/// Slow for several times the limit, then as fast as it comes. The server's socket accepts more only
/// in the steps in which the client's kernel reopens its window, up to 1.6 MB on macOS loopback, so
/// there the rate is raised to bring a step well inside the limit. At that rate these tests do not
/// catch progress counted per gRPC message, or the loss of the direct send; only the lower rate,
/// used everywhere else, does.
const SLOW: Pace = Some((
    if cfg!(target_os = "macos") {
        1024 * 1024
    } else {
        256 * 1024
    },
    Duration::from_secs(12),
));
/// Windows wider than the whole result, so that the socket is what holds the server back.
const WIDE_WINDOW: u32 = 64 * 1024 * 1024;

#[derive(Clone, Copy)]
enum Transport {
    Http,
    Grpc,
}

struct Server {
    cleanup: TemporaryCleanupAuthority,
    service: Arc<ExecutionService>,
    listener: Listener,
    transport: Transport,
}

impl Server {
    async fn start(transport: Transport, rows: i64, limit: Duration) -> Self {
        Self::start_with(transport, rows, limit, ServerConfig::default()).await
    }

    async fn start_with(
        transport: Transport,
        rows: i64,
        limit: Duration,
        config: ServerConfig,
    ) -> Self {
        Self::start_joining(transport, rows, limit, config, BOUND).await
    }

    /// As [`Server::start_with`], with `join` the time a shutdown waits for the listener.
    async fn start_joining(
        transport: Transport,
        rows: i64,
        limit: Duration,
        config: ServerConfig,
        join: Duration,
    ) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve("stalled-connection").expect("reserve"),
        );
        let db = Database::create(cleanup.path().expect("reserved path")).expect("create");
        seed(&db, rows);
        let config = ServerConfig {
            slow_client_timeout: limit,
            ..config
        };
        let mut options = HostedOptions::default();
        options.deadlines = ShutdownDeadlines::default();
        options.deadlines.transport_join = join;
        let service = ExecutionService::start_hosted(db, config, options).expect("hosted start");
        let listener = match transport {
            Transport::Http => Listener::bind_http(service.clone(), HttpConfig::default())
                .await
                .expect("HTTP binds"),
            Transport::Grpc => Listener::bind_grpc(service.clone(), GrpcConfig::default())
                .await
                .expect("gRPC binds"),
        };
        Self {
            cleanup,
            service,
            listener,
            transport,
        }
    }

    /// A server with one batch in the row channel, so that a read is still running when its client
    /// stops, and is held until its response is dropped with the connection.
    async fn start_stallable(transport: Transport) -> (Self, usize) {
        let config = ServerConfig {
            batch_channel_capacity: 1,
            ..ServerConfig::default()
        };
        let server = Self::start_with(transport, ROWS, LIMIT, config).await;
        let idle = server.service.reserved_bytes();
        (server, idle)
    }

    async fn next_read_is_admitted(&self) -> bool {
        let next = self
            .service
            .execute_read(
                "MATCH (p:Person) RETURN p.seq LIMIT 1".to_owned(),
                Default::default(),
            )
            .await;
        next.is_ok()
    }

    async fn wait_for_the_reservation_to_return(&self, idle: usize) {
        assert!(
            wait_until(BOUND, || self.service.reserved_bytes() == idle).await,
            "the answer is still held"
        );
    }

    async fn wait_for_the_connection_to_end(&self, idle: usize) {
        assert!(
            wait_until(BOUND, || self.service.reserved_bytes() == idle).await,
            "the connection was kept"
        );
    }

    /// Shut down, which waits for every connection of the listener to have ended.
    async fn stop(self) {
        let (http, grpc) = match self.transport {
            Transport::Http => (Some(self.listener), None),
            Transport::Grpc => (None, Some(self.listener)),
        };
        let outcome = shutdown_hosted(&self.service, http, grpc)
            .await
            .expect("shutdown runs");
        let ended = match self.transport {
            Transport::Http => outcome.http,
            Transport::Grpc => outcome.grpc,
        };
        assert_eq!(ended, Some(ListenerOutcome::Stopped), "{outcome:?}");
        drop(self.service);
        self.cleanup.checked_cleanup().expect("clean up");
    }
}

/// Read the start of the response, which shows the server is sending it.
fn read_status_line(mut client: TcpStream) -> TcpStream {
    let mut start = [0; 15];
    client.read_exact(&mut start).expect("a response");
    client
}

#[tokio::test]
async fn an_http_client_that_takes_nothing_is_disconnected() {
    let (server, idle) = Server::start_stallable(Transport::Http).await;
    let client = send_http(server.listener.bound_addr(), WireFramingPreference::Ndjson);
    let mut client = tokio::task::spawn_blocking(move || read_status_line(client))
        .await
        .expect("the client");

    server.wait_for_the_connection_to_end(idle).await;
    tokio::task::spawn_blocking(move || {
        let rest = read_to_close(&mut client, None);
        assert!(
            !rest.ends_with(b"\r\n0\r\n\r\n"),
            "the whole response was still sent"
        );
    })
    .await
    .expect("the client's end");

    server.stop().await;
}

/// A server that runs one read at a time, with a client that has been sent the start of a buffered
/// answer and takes no more of it.
async fn with_an_unread_buffered_answer(limit: Duration) -> (Server, usize, TcpStream) {
    let config = ServerConfig {
        max_read_concurrency: 1,
        max_inflight_reads: 1,
        ..ServerConfig::default()
    };
    let server = Server::start_with(Transport::Http, BUFFERED_ROWS, limit, config).await;
    let idle = server.service.reserved_bytes();
    let client = send_http(server.listener.bound_addr(), WireFramingPreference::Json);
    // The status line says the answer is built.
    let client = tokio::task::spawn_blocking(move || read_status_line(client))
        .await
        .expect("the client");
    (server, idle, client)
}

/// The limit is far longer than the test: only the client's going releases the read.
#[tokio::test]
async fn an_unread_buffered_answer_stays_accounted_until_its_client_goes() {
    let (server, idle, client) = with_an_unread_buffered_answer(BOUND * 3).await;
    assert!(
        server.service.reserved_bytes() >= idle + ANSWER,
        "an unsent answer is held and not accounted"
    );
    assert!(
        !server.next_read_is_admitted().await,
        "an unsent answer gave back its in-flight slot"
    );

    drop(client);
    server.wait_for_the_reservation_to_return(idle).await;
    assert!(server.next_read_is_admitted().await);

    server.stop().await;
}

#[tokio::test]
async fn an_unread_buffered_answer_is_given_up_with_its_connection() {
    let (server, idle, mut client) = with_an_unread_buffered_answer(LIMIT).await;
    server.wait_for_the_reservation_to_return(idle).await;
    assert!(server.next_read_is_admitted().await);

    tokio::task::spawn_blocking(move || {
        assert!(
            read_to_close(&mut client, None).len() < ANSWER,
            "the whole answer was still sent"
        );
    })
    .await
    .expect("the client's end");

    server.stop().await;
}

#[tokio::test]
async fn a_grpc_client_that_takes_nothing_is_disconnected() {
    let (server, idle) = Server::start_stallable(Transport::Grpc).await;
    let mut client = send_grpc(server.listener.bound_addr());
    widen(&mut client, WIDE_WINDOW);
    let mut client = tokio::task::spawn_blocking(move || {
        read_first_grpc_data(&mut client);
        client
    })
    .await
    .expect("the client");

    server.wait_for_the_connection_to_end(idle).await;
    tokio::task::spawn_blocking(move || {
        let rest = read_to_close(&mut client, None);
        assert!(
            rest.len() < ROWS as usize * BLOB,
            "the whole result was still sent"
        );
    })
    .await
    .expect("the client's end");

    server.stop().await;
}

/// A shutdown with `client` still connected. The client limit is longer than the shutdown waits for
/// the listener, so only the bound of a stopping listener can end the connection in time.
async fn assert_shutdown_completes(
    transport: Transport,
    client: impl FnOnce(SocketAddr) -> TcpStream + Send + 'static,
) {
    let server = Server::start(transport, ROWS, BOUND * 3).await;
    let address = server.listener.bound_addr();
    let client = tokio::task::spawn_blocking(move || client(address))
        .await
        .expect("the client");

    let began = Instant::now();
    server.stop().await;
    assert!(began.elapsed() < BOUND, "{:?}", began.elapsed());
    drop(client);
}

#[tokio::test]
async fn a_shutdown_completes_with_a_stalled_http_reader() {
    assert_shutdown_completes(Transport::Http, |address| {
        read_status_line(send_http(address, WireFramingPreference::Ndjson))
    })
    .await;
}

#[tokio::test]
async fn a_shutdown_completes_with_a_stalled_grpc_reader() {
    assert_shutdown_completes(Transport::Grpc, |address| {
        let mut client = send_grpc(address);
        read_first_grpc_data(&mut client);
        client
    })
    .await;
}

#[tokio::test]
async fn a_shutdown_completes_with_a_blocked_grpc_write() {
    assert_shutdown_completes(Transport::Grpc, |address| {
        let mut client = send_grpc(address);
        widen(&mut client, WIDE_WINDOW);
        read_first_grpc_data(&mut client);
        client
    })
    .await;
}

#[tokio::test]
async fn a_shutdown_completes_with_a_grpc_client_that_grants_no_window() {
    assert_shutdown_completes(Transport::Grpc, send_grpc_without_window).await;
}

/// How long the shutdown below waits for the listener, a quarter of which a blocked write then gets.
const STOPPING_JOIN: Duration = Duration::from_secs(16);

/// Fast enough for the largest step in which a client's TCP reopens its window, 1.6 MB, to fall far
/// inside that quarter, and slow enough for the result to take twice as long as it.
const WHILE_STOPPING: Pace = Some((4 * 1024 * 1024, Duration::from_secs(60)));

/// A client still reading, at a fair rate, when the listener stops gets everything.
async fn assert_a_reader_outlives_the_stop(
    transport: Transport,
    client: impl FnOnce(SocketAddr) -> TcpStream + Send + 'static,
    rows: fn(&mut TcpStream) -> Option<u64>,
) {
    // Room for the whole result, so that the read is done producing and only sending is left.
    let config = ServerConfig {
        batch_channel_capacity: 64,
        ..ServerConfig::default()
    };
    let server = Server::start_joining(transport, ROWS, BOUND * 3, config, STOPPING_JOIN).await;
    let address = server.listener.bound_addr();
    let mut client = tokio::task::spawn_blocking(move || {
        let client = client(address);
        // The response is on its way: more has arrived than anything sent ahead of it.
        let mut arrived = [0; 4096];
        while client.peek(&mut arrived).expect("a response") < arrived.len() {}
        client
    })
    .await
    .expect("the client");

    // A shutdown cancels a read that is still running; this one has only its answer left to send.
    assert!(
        wait_until(BOUND, || server.service.active_reads() == 0).await,
        "the read never finished"
    );
    let reading = tokio::task::spawn_blocking(move || rows(&mut client));
    server.stop().await;
    assert_eq!(
        reading.await.expect("the client"),
        Some(ROWS as u64),
        "a client that was reading was cut"
    );
}

#[tokio::test]
async fn a_shutdown_lets_an_http_reader_finish() {
    assert_a_reader_outlives_the_stop(
        Transport::Http,
        |address| send_http(address, WireFramingPreference::Ndjson),
        |client| read_http_rows(client, WHILE_STOPPING),
    )
    .await;
}

#[tokio::test]
async fn a_shutdown_lets_a_grpc_reader_finish() {
    assert_a_reader_outlives_the_stop(Transport::Grpc, send_grpc, |client| {
        read_grpc_rows(client, WHILE_STOPPING)
    })
    .await;
}

/// An HTTP/2 connection closes gracefully only once its client answers the server.
#[tokio::test]
async fn a_shutdown_completes_with_a_silent_grpc_connection() {
    assert_shutdown_completes(Transport::Grpc, |address| {
        let mut client = send_grpc_preface(address);
        // The server's settings: the connection is being served.
        client.read_exact(&mut [0; 9]).expect("the settings");
        client
    })
    .await;
}

/// Answered after the connections opened before it have been accepted.
fn another_is_answered(address: SocketAddr) {
    let mut other = connect(address);
    let request = "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    other.write_all(request.as_bytes()).expect("a request");
    assert!(read_to_close(&mut other, None).starts_with(b"HTTP/1.1 200"));
}

#[tokio::test]
async fn a_shutdown_completes_with_a_silent_http_connection() {
    assert_shutdown_completes(Transport::Http, |address| {
        let client = connect(address);
        another_is_answered(address);
        client
    })
    .await;
}

#[tokio::test]
async fn a_shutdown_completes_with_part_of_an_http_request_head() {
    assert_shutdown_completes(Transport::Http, |address| {
        let mut client = connect(address);
        client
            .write_all(b"POST /query HTTP/1.1\r\nHost: localhost\r\n")
            .expect("part of a head");
        another_is_answered(address);
        client
    })
    .await;
}

#[tokio::test]
async fn a_shutdown_completes_with_a_silent_http2_connection_on_the_http_port() {
    assert_shutdown_completes(Transport::Http, |address| {
        let mut client = send_grpc_preface(address);
        // The server's settings: the connection is being served.
        client.read_exact(&mut [0; 9]).expect("the settings");
        client
    })
    .await;
}

/// Outlast the client limit: a buffered answer asked for now and never taken has been given back.
async fn outlive_the_limit(server: &Server) {
    let idle = server.service.reserved_bytes();
    let address = server.listener.bound_addr();
    let witness = tokio::task::spawn_blocking(move || {
        let (mut client, _) = send_h2_query(address, Some(0), 0);
        read_to_h2_headers(&mut client);
        client
    })
    .await
    .expect("the witness");
    server.wait_for_the_reservation_to_return(idle).await;
    drop(witness);
}

async fn an_untaken_h2_answer_is_given_back(window: Option<u32>) {
    let config = ServerConfig {
        max_read_concurrency: 1,
        max_inflight_reads: 1,
        ..ServerConfig::default()
    };
    let server = Server::start_with(Transport::Http, BUFFERED_ROWS, LIMIT, config).await;
    let idle = server.service.reserved_bytes();
    let address = server.listener.bound_addr();
    let mut client = tokio::task::spawn_blocking(move || {
        let (mut client, _) = send_h2_query(address, window, 0);
        read_to_h2_headers(&mut client);
        client
    })
    .await
    .expect("the client");

    server.wait_for_the_reservation_to_return(idle).await;
    assert!(server.next_read_is_admitted().await);
    tokio::task::spawn_blocking(move || while read_frame(&mut client).is_some() {})
        .await
        .expect("the connection's end");
    server.stop().await;
}

#[tokio::test]
async fn an_h2_client_that_grants_no_window_gives_its_answer_back() {
    an_untaken_h2_answer_is_given_back(Some(0)).await;
}

#[tokio::test]
async fn an_h2_client_that_stops_granting_gives_its_answer_back() {
    an_untaken_h2_answer_is_given_back(None).await;
}

#[tokio::test]
async fn an_h2_connection_with_no_call_is_kept() {
    let server = Server::start(Transport::Http, BUFFERED_ROWS, LIMIT).await;
    let address = server.listener.bound_addr();
    let mut idle = tokio::task::spawn_blocking(move || {
        let mut client = send_grpc_preface(address);
        read_frame(&mut client).expect("the settings");
        client
    })
    .await
    .expect("the client");

    outlive_the_limit(&server).await;

    // A ping is answered: the connection is still there.
    idle.write_all(&frame(PING, 0, 0, &[0; 8])).expect("a ping");
    tokio::task::spawn_blocking(move || {
        while !matches!(
            read_frame(&mut idle).expect("the connection was closed"),
            (PING, 1, 0, _)
        ) {}
    })
    .await
    .expect("the answer");
    server.stop().await;
}

#[tokio::test]
async fn an_h2_request_still_arriving_is_kept() {
    let server = Server::start(Transport::Http, BUFFERED_ROWS, LIMIT).await;
    let address = server.listener.bound_addr();
    let (mut client, rest) = tokio::task::spawn_blocking(move || send_h2_query(address, None, 8))
        .await
        .expect("the client");

    outlive_the_limit(&server).await;

    client
        .write_all(&frame(DATA, END_STREAM, 1, &rest))
        .expect("the rest of the request");
    let length = tokio::task::spawn_blocking(move || read_h2_body(&mut client, None))
        .await
        .expect("the client");
    assert!(length.is_some_and(|length| length >= ANSWER), "{length:?}");
    server.stop().await;
}

#[tokio::test]
async fn a_slow_h2_client_gets_the_whole_buffered_answer() {
    let server = Server::start(Transport::Http, BUFFERED_ROWS, SLOW_LIMIT).await;
    let address = server.listener.bound_addr();
    let length = tokio::task::spawn_blocking(move || {
        let (mut client, _) = send_h2_query(address, None, 0);
        read_h2_body(&mut client, SLOW)
    })
    .await
    .expect("the slow client");
    assert!(
        length.is_some_and(|length| length >= ANSWER),
        "the slow client was cut: {length:?}"
    );
    server.stop().await;
}

#[tokio::test]
async fn a_slow_http_client_gets_the_whole_result() {
    let server = Server::start(Transport::Http, ROWS, SLOW_LIMIT).await;
    let mut client = send_http(server.listener.bound_addr(), WireFramingPreference::Ndjson);
    let rows = tokio::task::spawn_blocking(move || read_http_rows(&mut client, SLOW))
        .await
        .expect("the slow client");
    assert_eq!(rows, Some(ROWS as u64), "the slow client was cut");
    server.stop().await;
}

#[tokio::test]
async fn a_slow_grpc_client_with_a_wide_window_gets_the_whole_result() {
    let server = Server::start(Transport::Grpc, ROWS, SLOW_LIMIT).await;
    let mut client = send_grpc(server.listener.bound_addr());
    widen(&mut client, WIDE_WINDOW);
    let rows = tokio::task::spawn_blocking(move || read_grpc_rows(&mut client, SLOW))
        .await
        .expect("the slow client");
    assert_eq!(rows, Some(ROWS as u64), "the slow client was cut");
    server.stop().await;
}

#[tokio::test]
async fn a_slow_client_gets_the_whole_buffered_answer() {
    let server = Server::start(Transport::Http, BUFFERED_ROWS, SLOW_LIMIT).await;
    let mut client = send_http(server.listener.bound_addr(), WireFramingPreference::Json);

    tokio::task::spawn_blocking(move || {
        let response = read_to_close(&mut client, SLOW);
        assert!(response.starts_with(b"HTTP/1.1 200"));
        let head = response
            .windows(4)
            .position(|four| four == b"\r\n\r\n")
            .expect("a head");
        let length: usize = String::from_utf8_lossy(&response[..head])
            .to_ascii_lowercase()
            .lines()
            .find_map(|line| line.strip_prefix("content-length:").map(str::to_owned))
            .expect("a length")
            .trim()
            .parse()
            .expect("a number");
        assert!(length > ANSWER);
        assert_eq!(response.len() - head - 4, length, "the slow client was cut");
    })
    .await
    .expect("the slow client");

    server.stop().await;
}
