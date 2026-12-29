use std::cell::Cell;
use std::future::{pending, poll_fn, Future};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::{mpsc, Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use axum::extract::{ConnectInfo, Request};
use axum::routing::any;
use bytes::Bytes;
use grax::Database;
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    proto, to_json, WireExecutionMode, WireFramingPreference, WireQueryHandle, WireRequest,
    WIRE_VERSION,
};
use http_body_util::BodyExt as _;
use prost::Message as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_stream::StreamExt as _;
use tower::ServiceExt as _;

use super::*;
use crate::connection_clock::Limits;

#[path = "body_time_tests.rs"]
mod body_time;
#[path = "early_release_tests.rs"]
mod early_release;
#[path = "server_tests.rs"]
mod server;
use crate::grpc::{GrpcAdapter, GrpcConfig};
use crate::lifecycle::Lifecycle;
use crate::listener::HttpConfig;
use crate::read_executor::{CapLatch, TestHook};
use crate::write_limit::{count_call, ConnectionHandle, WriteLimitedListener};
use crate::writer::WriterHook;
use crate::{ExecutionService, Listener, ListenerOutcome, ServerConfig};

struct TemporaryDatabase(Option<OwnedTemporaryDatabase<Database>>);

impl TemporaryDatabase {
    fn create(tag: &str) -> Self {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("connections-{tag}")).expect("reserve"),
        );
        Self(Some(
            OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
                .expect("create db"),
        ))
    }

    fn handle(&self) -> Database {
        self.0.as_ref().expect("open").handle().clone()
    }
}

impl Drop for TemporaryDatabase {
    fn drop(&mut self) {
        if let Some(owned) = self.0.take() {
            let closed = owned.close();
            if !std::thread::panicking() {
                closed.expect("close temporary database");
            }
        }
    }
}

/// Wait for `condition`, which the server reaches on its own tasks.
async fn until(what: &str, condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("never: {what}"));
}

/// Opens the latch when dropped, so that a failing test does not leave a read parked.
struct Held(Arc<CapLatch>, mpsc::Receiver<()>);

impl Drop for Held {
    fn drop(&mut self) {
        self.0.open();
    }
}

impl Held {
    /// Wait until `count` more reads are parked.
    async fn arrivals(&self, count: usize) {
        let arrived = Cell::new(0);
        until("a read is parked", || {
            arrived.set(arrived.get() + self.1.try_iter().count());
            arrived.get() >= count
        })
        .await;
    }
}

/// A service over `db` whose reads are parked until the latch is opened.
fn holding_service(db: &TemporaryDatabase) -> (Arc<ExecutionService>, Held) {
    let (arrived, arrivals) = mpsc::channel();
    let latch = Arc::new(CapLatch::new(arrived));
    let mut hook = TestHook::default();
    hook.latch = Some(Arc::clone(&latch));
    let service = ExecutionService::start_with_test_hooks_and_lifecycle(
        db.handle(),
        ServerConfig::default(),
        hook,
        WriterHook::default(),
        Lifecycle::new(),
    )
    .expect("service starts");
    (service, Held(latch, arrivals))
}

fn loopback() -> SocketAddr {
    "127.0.0.1:0".parse().expect("address")
}

async fn both(
    service: &Arc<ExecutionService>,
    connections: &Arc<Connections>,
) -> (Listener, Listener) {
    service.adopt_connections(Arc::clone(connections));
    let config = HttpConfig {
        bind_addr: loopback(),
        ..HttpConfig::default()
    };
    let http = Listener::bind_http(Arc::clone(service), config)
        .await
        .expect("HTTP binds");
    let config = GrpcConfig {
        bind_addr: loopback(),
        ..GrpcConfig::default()
    };
    let grpc = Listener::bind_grpc(Arc::clone(service), config)
        .await
        .expect("gRPC binds");
    (http, grpc)
}

/// Stop the listeners and the service, so that the database can be closed.
async fn stop(service: Arc<ExecutionService>, listeners: (Listener, Listener)) {
    service.listener_control().signal_stop().expect("stops");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let stopped = ListenerOutcome::Stopped;
    assert_eq!(listeners.0.join_until(deadline).await, stopped);
    assert_eq!(listeners.1.join_until(deadline).await, stopped);
    bounded(tokio::task::spawn_blocking(move || service.shutdown()))
        .await
        .expect("shut down");
}

/// What the server or the client is sure to finish, given up on after a while.
async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), future)
        .await
        .expect("it never finished")
}

fn query() -> String {
    to_json(&WireRequest {
        query_handle: WireQueryHandle::from_bytes([1; 16]),
        requested_deadline: None,
        statement: "RETURN 1 AS n".to_owned(),
        params: Default::default(),
        mode: WireExecutionMode::Read,
        framing: WireFramingPreference::Json,
        format_version: WIRE_VERSION,
    })
    .expect("encode request")
}

fn run_of(statement: &str, mode: proto::ExecutionMode) -> Vec<u8> {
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
    framed
}

/// An HTTP/2 client with one request sent. Dropping it closes its connection.
struct Client {
    response: h2::client::ResponseFuture,
    connection: tokio::task::JoinHandle<()>,
}

impl Client {
    /// The HTTP status of the answer and, once its body has been read, the gRPC one, with the
    /// request id and what the body says.
    async fn answer(&mut self) -> (u16, Option<String>, Option<String>, String) {
        let response = bounded(&mut self.response).await.expect("an answer");
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let mut body = response.into_body();
        let mut read = Vec::new();
        while let Some(data) = bounded(body.data()).await {
            let data = data.expect("the answer whole");
            let _ = body.flow_control().release_capacity(data.len());
            read.extend_from_slice(&data);
        }
        let trailers = bounded(body.trailers()).await.expect("the trailers");
        let header = |name: &str| {
            let value = trailers.as_ref().and_then(|map| map.get(name));
            let value = value.or_else(|| headers.get(name));
            value.map(|value| value.to_str().expect("text").to_owned())
        };
        let read = String::from_utf8_lossy(&read).into_owned();
        (status, header("grpc-status"), header("x-request-id"), read)
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.connection.abort();
    }
}

async fn send(addr: SocketAddr, path: &str, content_type: &str, body: Vec<u8>) -> Client {
    send_with(addr, path, content_type, body, None).await
}

/// [`send`], by a client that takes `room` bytes of each answer before it gives more.
async fn send_with(
    addr: SocketAddr,
    path: &str,
    content_type: &str,
    body: Vec<u8>,
    room: Option<u32>,
) -> Client {
    let socket = bounded(TcpStream::connect(addr)).await.expect("connect");
    let mut builder = h2::client::Builder::new();
    if let Some(room) = room {
        builder.initial_window_size(room);
    }
    let handshake = builder.handshake::<_, Bytes>(socket);
    let (sender, connection) = bounded(handshake).await.expect("h2");
    let connection = tokio::spawn(async move {
        let _ = connection.await;
    });
    let request = axum::http::Request::post(format!("http://localhost{path}"))
        .header("content-type", content_type)
        .header("te", "trailers")
        .body(())
        .expect("a request");
    let mut sender = bounded(sender.ready()).await.expect("the connection");
    let (response, mut sent) = sender.send_request(request, false).expect("a request");
    sent.send_data(Bytes::from(body), true).expect("the body");
    Client {
        response,
        connection,
    }
}

async fn send_query(http: &Listener) -> Client {
    send(
        http.bound_addr(),
        "/query",
        "application/json",
        query().into_bytes(),
    )
    .await
}

async fn send_run(grpc: &Listener) -> Client {
    send(
        grpc.bound_addr(),
        "/grax.v1.Grax/Run",
        "application/grpc",
        run_of("RETURN 1 AS n", proto::ExecutionMode::Read),
    )
    .await
}

/// A request's task ends with its connection, though the read it asked for goes on.
#[tokio::test]
async fn a_client_that_leaves_during_a_read_gives_its_slot_back_on_either_port() {
    let db = TemporaryDatabase::create("leaves");
    let (service, held) = holding_service(&db);
    let connections = Connections::new(4);
    let (http, grpc) = both(&service, &connections).await;

    let over_http = send_query(&http).await;
    let over_grpc = send_run(&grpc).await;
    held.arrivals(2).await;
    assert_eq!(connections.open(), 2);

    drop(over_http);
    drop(over_grpc);
    until("both slots are given back", || connections.open() == 0).await;
    held.0.open();
    stop(service, (http, grpc)).await;
}

/// Records, when dropped, the slots taken.
struct Ended(Arc<Connections>, Option<oneshot::Sender<usize>>);

impl Drop for Ended {
    fn drop(&mut self) {
        if let Some(told) = self.1.take() {
            let _ = told.send(self.0.open());
        }
    }
}

/// The listener as the server serves it, over `routes`.
async fn serve_routes(connections: &Arc<Connections>, routes: axum::Router) -> SocketAddr {
    serve_until(connections, routes, pending()).await.0
}

/// As [`serve_routes`], until `stop` resolves; the task ends once every connection has.
async fn serve_until(
    connections: &Arc<Connections>,
    routes: axum::Router,
    stop: impl Future<Output = ()> + Send + 'static,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind(loopback()).await.expect("bind");
    let addr = listener.local_addr().expect("address");
    let control = crate::listener_control::StopListeners::new();
    let listener = WriteLimitedListener {
        listener,
        limit: Duration::from_secs(30),
        listeners: control.clone(),
        stopping_limit: Duration::from_secs(30),
        connections: Arc::clone(connections),
    };
    let routes = routes.layer(axum::middleware::from_fn(count_call));
    let served = tokio::spawn(async move {
        let _control = control;
        crate::http_server::serve(listener, routes, stop).await
    });
    (addr, served)
}

/// What has a request outlives the connection here: the slot waits for it, and no longer.
#[tokio::test]
async fn a_slot_is_kept_while_anything_still_has_the_request() {
    let connections = Connections::new(4);
    let (arrived, arrival) = oneshot::channel();
    let (ended, at_end) = oneshot::channel();
    let (release, released) = oneshot::channel::<()>();
    let parts = Arc::new(Mutex::new(Some((arrived, ended, released))));
    let count = Arc::clone(&connections);
    let routes = axum::Router::new().route(
        "/held",
        any(move |request: Request| {
            let (arrived, ended, released) = parts.lock().unwrap().take().expect("one call");
            let ended = Ended(Arc::clone(&count), Some(ended));
            let connection = request.extensions().get::<ConnectInfo<ConnectionHandle>>();
            let connection = connection.expect("a connection").0.clone();
            tokio::spawn(async move {
                let _request = request;
                let _ = released.await;
            });
            arrived.send(connection).ok().expect("awaited");
            async move {
                let _ended = ended;
                pending::<()>().await;
            }
        }),
    );
    let addr = serve_routes(&connections, routes).await;

    let client = send(addr, "/held", "text/plain", Vec::new()).await;
    let connection = bounded(arrival).await.expect("the request arrives");
    drop(client);
    assert_eq!(bounded(at_end).await.expect("the handler ends"), 1);
    // The socket and the service's copy go. Left are this handle, and the request's two: what it
    // knows of the connection, and its call's turn.
    until("the connection's task ends", || connection.holders() == 3).await;
    assert_eq!(connections.open(), 1, "the request is still held");
    drop(connection);
    release.send(()).expect("still held");
    until("the slot is given back", || connections.open() == 0).await;
}

/// Whether the connection may be used, asked once.
async fn ask(admitted: &mut Admitted) -> Poll<io::Result<()>> {
    poll_fn(|cx| Poll::Ready(admitted.poll(cx))).await
}

async fn usable(admitted: &mut Admitted) -> bool {
    matches!(ask(admitted).await, Poll::Ready(Ok(())))
}

/// A millisecond later, on the paused clock.
async fn later() {
    tokio::time::advance(Duration::from_millis(1)).await;
}

#[tokio::test(start_paused = true)]
async fn the_connection_longest_without_a_request_makes_room() {
    let connections = Connections::new(2);
    let (_first, mut first) = connections.admit().expect("room");
    later().await;
    let (_second, second) = connections.admit().expect("room");
    later().await;
    // The first was accepted earlier and has had a request since.
    assert!(first.gate().enter());
    first.gate().leave();
    let (_third, third) = connections.admit().expect("one is idle");
    assert!(third.waits());
    assert!(second.gate().closed_at().is_some());
    assert!(usable(&mut first).await);
}

#[tokio::test(start_paused = true)]
async fn a_connection_with_a_request_is_never_closed_for_another() {
    let connections = Connections::new(2);
    let (_first, mut first) = connections.admit().expect("room");
    later().await;
    let (_second, second) = connections.admit().expect("room");
    assert!(first.gate().enter());
    let (_third, third) = connections.admit().expect("one is idle");
    assert!(second.gate().closed_at().is_some());
    // The other has a request and the third waits for its place.
    assert!(third.gate().enter());
    assert!(connections.admit().is_none());
    assert!(usable(&mut first).await);
    assert_eq!(connections.open(), 3, "the closed one has not ended");
}

#[tokio::test(start_paused = true)]
async fn a_request_that_reaches_a_closing_connection_is_not_counted() {
    let connections = Connections::new(1);
    let (_first, first) = connections.admit().expect("room");
    let _newcomer = connections.admit().expect("the first is idle");
    assert!(!first.gate().enter());
    assert_eq!(first.gate().calls(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_newcomer_waits_for_its_own_slot_and_not_for_ever() {
    let connections = Connections::new(2);
    let (first_slot, _first) = connections.admit().expect("room");
    later().await;
    let (second_slot, _second) = connections.admit().expect("room");
    later().await;
    let (_third, mut third) = connections.admit().expect("the first is idle");
    let (_fourth, mut fourth) = connections.admit().expect("the second is idle");
    assert!(connections.admit().is_none(), "nothing left to close");
    assert!(ask(&mut third).await.is_pending());
    assert!(ask(&mut fourth).await.is_pending());

    drop(second_slot);
    assert!(usable(&mut fourth).await);
    assert!(ask(&mut third).await.is_pending());

    tokio::time::advance(ADMISSION_WAIT).await;
    let Poll::Ready(Err(error)) = ask(&mut third).await else {
        panic!("the wait has not ended");
    };
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    drop(first_slot);
}

#[tokio::test(start_paused = true)]
async fn only_a_few_newcomers_wait_though_more_connections_are_idle() {
    let connections = Connections::new(MOST_WAITING + 4);
    let idle: Vec<_> = (0..MOST_WAITING + 4)
        .map(|_| connections.admit().expect("room"))
        .collect();
    let mut waiting: Vec<_> = (0..MOST_WAITING)
        .map(|_| connections.admit().expect("one is idle"))
        .collect();
    assert!(connections.admit().is_none());
    assert!(idle
        .iter()
        .any(|(_, admitted)| admitted.gate().calls() == 0));
    assert_eq!(connections.open(), 2 * MOST_WAITING + 4);

    waiting.pop();
    assert!(connections.admit().is_some(), "one fewer waits");
}

#[tokio::test(start_paused = true)]
async fn a_closing_connection_that_is_no_longer_waited_for_is_waited_for_again() {
    let connections = Connections::new(1);
    let (closing_slot, _closing) = connections.admit().expect("room");
    let waiter = connections.admit().expect("the first is idle");
    assert!(connections.admit().is_none(), "it is claimed");
    drop(waiter);
    let (_slot, mut next) = connections.admit().expect("it is claimed no more");
    assert!(ask(&mut next).await.is_pending());
    drop(closing_slot);
    assert!(usable(&mut next).await);
}

#[test]
fn connections_may_use_half_of_the_open_files() {
    // With those that may wait, half.
    assert_eq!(within(1024, Some(256)), (112, 16));
    assert_eq!(within(1024, Some(100_000)), (1024, 16));
    assert_eq!(within(1024, None), (1024, 16));
    assert_eq!(within(1024, Some(32)), (12, 4));
    assert_eq!(within(1024, Some(1)), (1, 1));
}

#[tokio::test(start_paused = true)]
async fn a_wait_ends_at_its_deadline_however_late_it_is_first_asked() {
    for freed_at_expiry in [false, true] {
        let connections = Connections::new(1);
        let (slot, _idle) = connections.admit().expect("room");
        let (_newcomer, mut newcomer) = connections.admit().expect("the first is idle");
        tokio::time::advance(ADMISSION_WAIT).await;
        if freed_at_expiry {
            drop(slot);
        }
        for _ in 0..2 {
            let Poll::Ready(Err(error)) = ask(&mut newcomer).await else {
                panic!("the wait has not ended");
            };
            assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_request_since_the_look_keeps_a_connection_from_being_closed() {
    let connections = Connections::new(2);
    let (_first, first) = connections.admit().expect("room");
    let looked = first.gate().idle_since();
    later().await;
    assert!(first.gate().enter());
    first.gate().leave();
    assert!(!first.gate().close(looked));
    assert!(first.gate().close(first.gate().idle_since()));
}

#[tokio::test(start_paused = true)]
async fn a_connection_with_a_write_waiting_is_closed_after_those_without() {
    let connections = Connections::new(2);
    let (_first, first) = connections.admit().expect("room");
    later().await;
    let (_second, second) = connections.admit().expect("room");
    first.gate().set_write_stalled(true);
    let _third = connections.admit().expect("one is idle");
    assert!(second.gate().closed_at().is_some());
    assert!(first.gate().closed_at().is_none());
}

#[test]
fn lines_of_one_kind_are_a_minute_apart() {
    let mut lines = Lines::default();
    let start = Instant::now();
    assert_eq!(lines.count(start), Some(1));
    assert_eq!(lines.count(start + LINE_INTERVAL / 2), None);
    assert_eq!(lines.count(start + LINE_INTERVAL), Some(2));
}

#[tokio::test(start_paused = true)]
async fn an_accept_error_that_would_come_again_is_waited_out() {
    let started = Instant::now();
    pause_after(&io::ErrorKind::ConnectionReset.into()).await;
    assert_eq!(started.elapsed(), Duration::ZERO);
    pause_after(&io::Error::other("no file left")).await;
    assert_eq!(started.elapsed(), Duration::from_secs(1));
}

/// Whether the server has closed `socket` having sent nothing on it.
async fn ends(socket: &mut TcpStream) -> bool {
    let mut byte = [0; 1];
    let read = tokio::time::timeout(Duration::from_secs(20), socket.read(&mut byte)).await;
    matches!(read.expect("the server closes it"), Ok(0) | Err(_))
}

async fn connect(listener: &Listener) -> TcpStream {
    bounded(TcpStream::connect(listener.bound_addr()))
        .await
        .expect("connect")
}

/// The status line of the answer to a health check on `socket`.
async fn health(socket: &mut TcpStream) -> String {
    bounded(socket.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"))
        .await
        .expect("send");
    let mut answer = [0; 15];
    bounded(socket.read_exact(&mut answer))
        .await
        .expect("an answer");
    String::from_utf8_lossy(&answer).into_owned()
}

#[tokio::test]
async fn at_the_cap_an_idle_connection_is_closed_and_the_new_one_served() {
    let db = TemporaryDatabase::create("evicts");
    let (service, held) = holding_service(&db);
    held.0.open();
    let connections = Connections::new(2);
    let (http, grpc) = both(&service, &connections).await;

    let mut first = connect(&http).await;
    until("the first is taken", || connections.open() == 1).await;
    let mut second = connect(&http).await;
    until("the second is taken", || connections.open() == 2).await;
    let mut third = connect(&http).await;

    assert!(ends(&mut first).await);
    assert_eq!(health(&mut third).await, "HTTP/1.1 200 OK");
    assert_eq!(health(&mut second).await, "HTTP/1.1 200 OK");
    assert_eq!(connections.open(), 2);

    drop((second, third));
    until("the slots are given back", || connections.open() == 0).await;
    stop(service, (http, grpc)).await;
}

#[tokio::test]
async fn one_count_covers_both_ports() {
    let db = TemporaryDatabase::create("one-count");
    let (service, held) = holding_service(&db);
    held.0.open();
    let connections = Connections::new(1);
    let (http, grpc) = both(&service, &connections).await;

    let mut idle = connect(&http).await;
    until("it is taken", || connections.open() == 1).await;
    let mut client = send_run(&grpc).await;

    assert!(ends(&mut idle).await);
    let (status, grpc_status, ..) = client.answer().await;
    assert_eq!((status, grpc_status.as_deref()), (200, Some("0")));
    drop(client);
    stop(service, (http, grpc)).await;
}

#[tokio::test]
async fn at_the_cap_with_every_connection_busy_the_new_one_is_closed() {
    let db = TemporaryDatabase::create("all-busy");
    let (service, held) = holding_service(&db);
    let connections = Connections::new(2);
    let (http, grpc) = both(&service, &connections).await;

    let mut over_http = send_query(&http).await;
    let mut over_grpc = send_run(&grpc).await;
    held.arrivals(2).await;

    for listener in [&http, &grpc] {
        let mut refused = connect(listener).await;
        assert!(ends(&mut refused).await);
    }
    assert_eq!(connections.open(), 2);

    held.0.open();
    let (status, ..) = over_http.answer().await;
    assert_eq!(status, 200);
    let (status, grpc_status, ..) = over_grpc.answer().await;
    assert_eq!((status, grpc_status.as_deref()), (200, Some("0")));
    drop((over_http, over_grpc));
    stop(service, (http, grpc)).await;
}

#[tokio::test]
async fn a_stop_ends_both_listeners_while_every_slot_is_taken() {
    let db = TemporaryDatabase::create("stop-full");
    let (service, held) = holding_service(&db);
    let connections = Connections::new(2);
    let (http, grpc) = both(&service, &connections).await;
    let over_http = send_query(&http).await;
    let over_grpc = send_run(&grpc).await;
    held.arrivals(2).await;

    service.listener_control().signal_stop().expect("stops");
    held.0.open();
    stop(service, (http, grpc)).await;
    drop((over_http, over_grpc));
}

/// The one is answered before the codec, the other has its body dropped by the router.
#[tokio::test]
async fn an_early_answer_keeps_its_call_until_its_head_is_dropped() {
    let db = TemporaryDatabase::create("early-answer");
    let (service, _held) = holding_service(&db);
    let (grpc, http) = (ConnectionHandle::default(), ConnectionHandle::default());

    let over_the_limit = Bytes::from_static(&[0, 0xff, 0xff, 0xff, 0xff]);
    let mut request = axum::http::Request::new(http_body_util::Full::new(over_the_limit));
    request.extensions_mut().insert(grpc.clone());
    let adapter = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default());
    let early = bounded(adapter.into_service().oneshot(request)).await;
    let early = early.expect("answered");

    let router = axum::Router::new()
        .route("/", any(|| async { "text" }))
        .layer(axum::middleware::from_fn(count_call));
    let mut request = Request::new(axum::body::Body::empty());
    *request.method_mut() = axum::http::Method::HEAD;
    *request.version_mut() = axum::http::Version::HTTP_2;
    request.extensions_mut().insert(ConnectInfo(http.clone()));
    let head = bounded(router.oneshot(request)).await.expect("answered");

    for (connection, response) in [(grpc, early.map(drop)), (http, head.map(drop))] {
        assert_eq!(connection.calls(), 1);
        assert!(!connection.close_for_test(), "it was taken for idle");
        drop(response);
        assert_eq!(connection.calls(), 0);
    }
    bounded(tokio::task::spawn_blocking(move || service.shutdown()))
        .await
        .expect("shut down");
}

/// What a client reads until the server ends the connection.
async fn read_to_the_end(socket: &mut TcpStream) -> String {
    let mut read = Vec::new();
    let _ = bounded(socket.read_to_end(&mut read)).await;
    String::from_utf8_lossy(&read).into_owned()
}

/// One whole HTTP/1 answer that says how long its body is.
async fn whole_answer(socket: &mut TcpStream) -> String {
    let mut read = Vec::new();
    loop {
        let text = String::from_utf8_lossy(&read).into_owned();
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let mut lines = head.lines();
            let length = lines.find_map(|line| line.strip_prefix("content-length: "));
            if body.len() >= length.expect("a length").parse().expect("a number") {
                return text;
            }
        }
        let mut more = [0; 1024];
        let count = bounded(socket.read(&mut more)).await.expect("read");
        assert_ne!(count, 0, "closed in the middle of an answer: {text}");
        read.extend_from_slice(&more[..count]);
    }
}

/// Each limit, on a listener, with the others too long to be the one that closes.
#[tokio::test]
async fn a_listener_closes_a_connection_at_each_of_its_limits() {
    let short = Duration::from_millis(200);
    let long = Duration::from_secs(3600);
    let health = "GET /health HTTP/1.1\r\nhost: localhost\r\n\r\n";
    let cases = [
        (short, long, long, ""),
        (long, short, long, health),
        (long, long, short, "GET /health HTTP/1.1\r\n"),
    ];
    for (first_request, idle, head, then) in cases {
        let db = TemporaryDatabase::create("limits");
        let (service, held) = holding_service(&db);
        held.0.open();
        let limits = Limits {
            first_request,
            idle,
            head,
            ..Limits::default()
        };
        let connections = Connections::with_limits(4, limits);
        let (http, grpc) = both(&service, &connections).await;
        let mut socket = connect(&http).await;
        let head_alone = head == short;
        if head_alone {
            socket.write_all(health.as_bytes()).await.expect("sent");
            let first = whole_answer(&mut socket).await;
            assert!(first.starts_with("HTTP/1.1 200"), "{first}");
        }
        socket.write_all(then.as_bytes()).await.expect("sent");
        let read = read_to_the_end(&mut socket).await;
        assert_eq!(read.starts_with("HTTP/1.1 200"), idle == short, "{read}");
        if first_request == short {
            read_to_the_end(&mut connect(&grpc).await).await;
        }
        if idle == short {
            let mut client = send_run(&grpc).await;
            // Closed only after a request here. The answer may be lost to a slow reader.
            bounded(&mut client.connection).await.expect("closed");
        }
        until("every slot is given back", || connections.open() == 0).await;
        stop(service, (http, grpc)).await;
    }
}

#[tokio::test]
async fn a_stop_is_not_held_up_by_a_closing_connection() {
    let db = TemporaryDatabase::create("stop-closing");
    let config = ServerConfig {
        // What a stopping listener gives, far less than the pause of a closing connection.
        slow_client_timeout: Duration::from_millis(5),
        ..ServerConfig::default()
    };
    let service = ExecutionService::start(db.handle(), config).expect("service starts");
    let connections = Connections::new(1);
    service.adopt_connections(Arc::clone(&connections));
    let config = GrpcConfig {
        bind_addr: loopback(),
        ..GrpcConfig::default()
    };
    let grpc = Listener::bind_grpc(Arc::clone(&service), config)
        .await
        .expect("gRPC binds");
    let _silent = connect(&grpc).await;
    until("it is taken", || connections.open() == 1).await;

    let _newcomer = connections.admit().expect("the first is idle");
    service.listener_control().signal_stop().expect("stops");
    let deadline = std::time::Instant::now() + CLOSE_PAUSE * 4 / 5;
    assert_eq!(grpc.join_until(deadline).await, ListenerOutcome::Stopped);
    bounded(tokio::task::spawn_blocking(move || service.shutdown()))
        .await
        .expect("shut down");
}

/// A connection is closed the moment its request is over: a gRPC answer still has its trailers to
/// be written, and an HTTP/1 answer with no body has all of it.
#[tokio::test]
async fn an_answer_that_is_over_when_its_connection_is_closed_arrives_whole() {
    // Once with the connection driven at once, and once not until its pause is over.
    for hold in [0, THEN_HOLD] {
        let db = TemporaryDatabase::create("whole");
        let (service, held) = holding_service(&db);
        held.0.open();
        let connections = Connections::new(4);
        connections
            .at_call
            .store(CLOSE_AFTER_THE_CALL | hold, Ordering::SeqCst);
        let (http, grpc) = both(&service, &connections).await;

        let mut client = send_run(&grpc).await;
        let (status, grpc_status, ..) = client.answer().await;
        assert_eq!((status, grpc_status.as_deref()), (200, Some("0")));

        let routes = axum::Router::new().route("/empty", any(|| async {}));
        let empty = serve_routes(&connections, routes).await;
        let mut socket = bounded(TcpStream::connect(empty)).await.expect("connect");
        bounded(socket.write_all(b"GET /empty HTTP/1.1\r\nHost: localhost\r\n\r\n"))
            .await
            .expect("send");
        let mut answer = String::new();
        bounded(socket.read_to_string(&mut answer))
            .await
            .expect("the answer and the end");
        assert!(answer.starts_with("HTTP/1.1 200 OK"), "{answer}");
        assert!(answer.contains("content-length: 0\r\n"), "{answer}");
        assert!(answer.ends_with("\r\n\r\n"), "{answer}");
        until("the slots are given back", || connections.open() == 0).await;
        drop(client);
        stop(service, (http, grpc)).await;
    }
}

/// The request has been read when its connection is closed, so it is refused and says so.
#[tokio::test]
async fn a_request_refused_on_a_closing_connection_is_told_on_either_port() {
    // Once with the connection driven at once, and once not until its pause is over.
    for hold in [0, THEN_HOLD] {
        let db = TemporaryDatabase::create("told");
        let (service, held) = holding_service(&db);
        held.0.open();
        let connections = Connections::new(4);
        connections
            .at_call
            .store(REFUSE_THE_CALL | hold, Ordering::SeqCst);
        let (http, grpc) = both(&service, &connections).await;

        let mut socket = connect(&http).await;
        bounded(socket.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"))
            .await
            .expect("send");
        let mut answer = String::new();
        bounded(socket.read_to_string(&mut answer))
            .await
            .expect("the answer and the end");
        assert!(answer.starts_with("HTTP/1.1 503 "), "{answer}");
        assert!(answer.contains("\r\nx-request-id: "), "{answer}");
        assert!(answer.contains("\"code\":\"RESOURCE_LIMIT\""), "{answer}");

        let mut client = send_run(&grpc).await;
        let (_, grpc_status, request_id, _) = client.answer().await;
        assert_eq!(grpc_status.as_deref(), Some("14"));
        assert!(request_id.is_some());
        drop(client);
        stop(service, (http, grpc)).await;
    }
}

#[tokio::test]
async fn a_handler_that_panics_gives_its_slot_back() {
    let connections = Connections::new(4);
    let (arrived, arrival) = oneshot::channel();
    let parts = Arc::new(Mutex::new(Some(arrived)));
    let routes = axum::Router::new().route(
        "/panics",
        any(
            move |ConnectInfo(connection): ConnectInfo<ConnectionHandle>| async move {
                let arrived = parts.lock().unwrap().take().expect("one call");
                arrived.send(connection).ok().expect("awaited");
                if true {
                    panic!("a test panic");
                }
            },
        ),
    );
    let addr = serve_routes(&connections, routes).await;
    let mut socket = bounded(TcpStream::connect(addr)).await.expect("connect");
    bounded(socket.write_all(b"GET /panics HTTP/1.1\r\nHost: localhost\r\n\r\n"))
        .await
        .expect("send");
    let connection = bounded(arrival).await.expect("the request arrives");
    assert!(ends(&mut socket).await);
    assert_eq!(connection.calls(), 0, "the request is counted out");
    drop(connection);
    until("the slot is given back", || connections.open() == 0).await;
}

#[tokio::test]
async fn an_http_request_on_a_closing_connection_is_not_run() {
    let run = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let ran = Arc::clone(&run);
    let routes = axum::Router::new()
        .route(
            "/counts",
            any(move || {
                ran.fetch_add(1, Ordering::SeqCst);
                async {}
            }),
        )
        .layer(axum::middleware::from_fn(count_call));
    let connection = ConnectionHandle::default();
    let request = || {
        let mut request = Request::new(axum::body::Body::empty());
        *request.uri_mut() = "/counts".parse().expect("a path");
        request
            .extensions_mut()
            .insert(ConnectInfo(connection.clone()));
        request
    };

    let open = bounded(routes.clone().oneshot(request()))
        .await
        .expect("an answer");
    assert_eq!(open.status(), 200);
    drop(open);
    assert!(connection.close_for_test());
    let closing = bounded(routes.oneshot(request())).await.expect("an answer");
    assert_eq!(closing.status(), 503);
    assert_eq!(run.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_grpc_call_on_a_closing_connection_is_not_run() {
    let db = TemporaryDatabase::create("closing-grpc");
    let service = ExecutionService::start_with_test_hooks_and_lifecycle(
        db.handle(),
        ServerConfig::default(),
        TestHook::default(),
        WriterHook::default(),
        Lifecycle::new(),
    )
    .expect("service starts");
    let adapter = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default()).into_service();
    let connection = ConnectionHandle::default();
    let call = || {
        let message = run_of("CREATE (:Made)", proto::ExecutionMode::Write);
        let mut request = Request::new(axum::body::Body::from(message));
        *request.method_mut() = axum::http::Method::POST;
        *request.version_mut() = axum::http::Version::HTTP_2;
        *request.uri_mut() = "/grax.v1.Grax/Run".parse().expect("a path");
        request.headers_mut().insert(
            "content-type",
            "application/grpc".parse().expect("a header"),
        );
        request.extensions_mut().insert(connection.clone());
        request
    };
    let nodes = || db.handle().storage().node_count().expect("a count");

    let open = bounded(adapter.clone().oneshot(call()))
        .await
        .expect("an answer");
    let mut body = open.into_body();
    while bounded(body.frame()).await.is_some() {}
    assert_eq!(nodes(), 1, "the same call is run on an open connection");

    drop(body);
    assert!(connection.close_for_test());
    let closing = bounded(adapter.oneshot(call())).await.expect("an answer");
    let status = closing.headers().get("grpc-status").expect("a status");
    assert_eq!(status, "14");
    assert_eq!(nodes(), 1);
}

/// The transport drops a waiting request of a client that has left, on either protocol, so a
/// handler that does not touch its socket does not keep the slot.
#[tokio::test]
async fn a_client_that_leaves_ends_a_handler_that_waits_for_something_else() {
    for multiplexed in [false, true] {
        let connections = Connections::new(4);
        let (arrived, arrival) = oneshot::channel();
        let (ended, at_end) = oneshot::channel();
        let parts = Arc::new(Mutex::new(Some((arrived, ended))));
        let count = Arc::clone(&connections);
        let routes = axum::Router::new().route(
            "/held",
            any(move || {
                let (arrived, ended) = parts.lock().unwrap().take().expect("one call");
                let ended = Ended(Arc::clone(&count), Some(ended));
                arrived.send(()).expect("awaited");
                async move {
                    let _ended = ended;
                    pending::<()>().await;
                }
            }),
        );
        let addr = serve_routes(&connections, routes).await;

        let (over_h2, over_h1) = if multiplexed {
            (
                Some(send(addr, "/held", "text/plain", Vec::new()).await),
                None,
            )
        } else {
            let mut socket = bounded(TcpStream::connect(addr)).await.expect("connect");
            bounded(socket.write_all(b"GET /held HTTP/1.1\r\nHost: localhost\r\n\r\n"))
                .await
                .expect("send");
            (None, Some(socket))
        };
        bounded(arrival).await.expect("the request arrives");
        drop((over_h2, over_h1));
        assert_eq!(bounded(at_end).await.expect("the handler ends"), 1);
        until("the slot is given back", || connections.open() == 0).await;
    }
}

/// Once a handler has answered, the answer's body holds the slot, and the transport drops it too.
#[tokio::test]
async fn a_client_that_leaves_ends_an_answer_still_being_sent() {
    for multiplexed in [false, true] {
        let connections = Connections::new(4);
        let routes = axum::Router::new().route(
            "/streams",
            any(|| async {
                let first = tokio_stream::once(Ok::<_, io::Error>(Bytes::from_static(b"a")));
                axum::body::Body::from_stream(first.chain(tokio_stream::pending()))
            }),
        );
        let addr = serve_routes(&connections, routes).await;

        let (over_h2, over_h1) = if multiplexed {
            let mut client = send(addr, "/streams", "text/plain", Vec::new()).await;
            let response = bounded(&mut client.response).await.expect("an answer");
            (Some((client, response)), None)
        } else {
            let mut socket = bounded(TcpStream::connect(addr)).await.expect("connect");
            bounded(socket.write_all(b"GET /streams HTTP/1.1\r\nHost: localhost\r\n\r\n"))
                .await
                .expect("send");
            let mut begun = [0; 15];
            bounded(socket.read_exact(&mut begun))
                .await
                .expect("an answer");
            (None, Some(socket))
        };
        assert_eq!(connections.open(), 1);
        drop((over_h2, over_h1));
        until("the slot is given back", || connections.open() == 0).await;
    }
}
