//! A connection whose client takes nothing is closed within a bound, so that it cannot keep what the
//! server holds for it, or a shutdown, for ever. A client that reads slowly gets the whole result.
//!
//! The clients are plain sockets against real listeners.

#[path = "support/stalled_clients.rs"]
mod clients;

use std::io::Read;
use std::net::TcpStream;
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
        options.deadlines.transport_join = BOUND;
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

#[tokio::test]
async fn a_shutdown_completes_with_a_stalled_http_reader() {
    let server = Server::start(Transport::Http, ROWS, LIMIT).await;
    let client = send_http(server.listener.bound_addr(), WireFramingPreference::Ndjson);
    let client = tokio::task::spawn_blocking(move || read_status_line(client))
        .await
        .expect("the client");

    let began = Instant::now();
    server.stop().await;
    assert!(began.elapsed() < BOUND, "{:?}", began.elapsed());
    drop(client);
}

/// An HTTP/2 connection closes gracefully only once its client answers the server.
#[tokio::test]
async fn a_shutdown_completes_with_a_silent_grpc_connection() {
    // The client limit is as long as the shutdown waits for the listener, as by default.
    let server = Server::start(Transport::Grpc, 0, BOUND).await;
    let client = send_grpc_preface(server.listener.bound_addr());
    // The server's settings: the connection is being served.
    let client = tokio::task::spawn_blocking(move || {
        let mut client = client;
        let mut settings = [0; 9];
        client.read_exact(&mut settings).expect("the settings");
        client
    })
    .await
    .expect("the client");

    let began = Instant::now();
    server.stop().await;
    assert!(began.elapsed() < BOUND, "{:?}", began.elapsed());
    drop(client);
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
