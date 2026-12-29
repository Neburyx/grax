//! What the server of the HTTP port does with a connection and with a request head.

use axum::http::Request as Head;
use axum::Router;
use tokio::sync::{mpsc, Notify};

use super::*;

/// `/now` answers at once, `/held` when `release` is told, and `/panic` not at all. Each arrival at
/// `/held` is told, and so is the end of its handler.
fn routes(release: &Arc<Notify>) -> (Router, mpsc::UnboundedReceiver<&'static str>) {
    struct Gone(mpsc::UnboundedSender<&'static str>);
    impl Drop for Gone {
        fn drop(&mut self) {
            let _ = self.0.send("gone");
        }
    }
    let (told, events) = mpsc::unbounded_channel();
    let release = Arc::clone(release);
    let held = move || {
        let (told, release) = (told.clone(), Arc::clone(&release));
        async move {
            let _ = told.send("arrived");
            let _gone = Gone(told);
            release.notified().await;
            "held"
        }
    };
    let panics = || async {
        assert!(std::hint::black_box(false), "a handler that panics");
    };
    let routes = Router::new()
        .route("/now", any(|| async { "now" }))
        .route("/held", any(held))
        .route("/panic", any(panics));
    (routes, events)
}

async fn open(addr: SocketAddr, head: &str) -> TcpStream {
    let mut socket = TcpStream::connect(addr).await.expect("connect");
    socket.write_all(head.as_bytes()).await.expect("sent");
    socket
}

fn get(path: &str, fields: &str) -> String {
    format!("GET {path} HTTP/1.1\r\nhost: localhost\r\n{fields}\r\n")
}

#[tokio::test]
async fn a_stop_answers_what_is_being_worked_on_and_closes_the_rest() {
    let release = Arc::new(Notify::new());
    let (routes, mut events) = routes(&release);
    let (stop, stopped) = oneshot::channel::<()>();
    let stopped = async {
        let _ = stopped.await;
    };
    let (addr, served) = serve_until(&Connections::new(8), routes, stopped).await;
    let mut silent = open(addr, "").await;
    let mut idle = open(addr, &get("/now", "")).await;
    assert!(whole_answer(&mut idle).await.ends_with("now"));
    let mut held = open(addr, &get("/held", "")).await;
    assert_eq!(bounded(events.recv()).await, Some("arrived"));

    stop.send(()).expect("serving");
    assert!(ends(&mut silent).await);
    assert!(ends(&mut idle).await);
    assert!(!served.is_finished(), "a request is being worked on");
    release.notify_one();
    let answer = read_to_the_end(&mut held).await;
    assert!(answer.contains("connection: close\r\n"), "{answer}");
    assert!(answer.ends_with("held"), "{answer}");
    bounded(served).await.expect("served");
    assert!(TcpStream::connect(addr).await.is_err());
}

#[tokio::test]
async fn a_client_that_closes_its_write_side_ends_the_request_being_worked_on() {
    let release = Arc::new(Notify::new());
    let (routes, mut events) = routes(&release);
    let addr = serve_routes(&Connections::new(4), routes).await;
    let mut socket = open(addr, &get("/held", "")).await;
    assert_eq!(bounded(events.recv()).await, Some("arrived"));
    socket.shutdown().await.expect("closed for writing");
    assert_eq!(bounded(events.recv()).await, Some("gone"));
    assert_eq!(read_to_the_end(&mut socket).await, "");
}

#[tokio::test]
async fn a_request_to_upgrade_is_answered_as_any_other() {
    let (routes, _events) = routes(&Arc::default());
    let addr = serve_routes(&Connections::new(4), routes).await;
    let upgrade = "connection: upgrade\r\nupgrade: websocket\r\n";
    let mut socket = open(addr, &get("/now", upgrade)).await;
    let answer = whole_answer(&mut socket).await;
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
}

/// The status of a request with these fields, and its `grpc-status` if it has one.
async fn h2_status(
    sender: &h2::client::SendRequest<Bytes>,
    path: &str,
    fields: &[(String, String)],
) -> Result<(u16, Option<String>), h2::Error> {
    let mut request = Head::post(format!("http://localhost{path}"));
    for (name, value) in fields {
        request = request.header(name, value);
    }
    let mut sender = bounded(sender.clone().ready()).await?;
    let (response, _) = sender.send_request(request.body(()).expect("a request"), true)?;
    let response = bounded(response).await?;
    let grpc = response.headers().get("grpc-status");
    let grpc = grpc.map(|value| value.to_str().expect("text").to_owned());
    Ok((response.status().as_u16(), grpc))
}

async fn h2_client(addr: SocketAddr) -> h2::client::SendRequest<Bytes> {
    let socket = TcpStream::connect(addr).await.expect("connect");
    let (sender, connection) = bounded(h2::client::handshake(socket)).await.expect("h2");
    tokio::spawn(connection);
    sender
}

fn fields(count: usize, length: usize) -> Vec<(String, String)> {
    let field = |i| (format!("x-{i}"), "v".repeat(length));
    (0..count).map(field).collect()
}

#[tokio::test]
async fn a_handler_that_panics_ends_its_connection_or_its_stream_only() {
    let (routes, _events) = routes(&Arc::default());
    let addr = serve_routes(&Connections::new(4), routes).await;
    let mut socket = open(addr, &get("/panic", "")).await;
    assert_eq!(read_to_the_end(&mut socket).await, "");

    let sender = h2_client(addr).await;
    let reset = h2_status(&sender, "/panic", &[]).await.expect_err("reset");
    assert!(reset.is_reset(), "{reset}");
    let after = h2_status(&sender, "/now", &[]).await.expect("answered");
    assert_eq!(after.0, 200);
}

#[tokio::test]
async fn a_head_of_too_many_fields_or_bytes_is_answered_431() {
    let (routes, _events) = routes(&Arc::default());
    let addr = serve_routes(&Connections::new(8), routes).await;
    // `host` is a field too. The last is past what hyper itself takes.
    let lines = |of: Vec<(String, String)>| -> String {
        of.iter().map(|(n, v)| format!("{n}: {v}\r\n")).collect()
    };
    let cases = [
        (fields(63, 1), "200"),
        (fields(64, 1), "431"),
        (fields(1, 16 * 1024), "431"),
        (fields(120, 1), "431"),
    ];
    for (of, status) in cases {
        let mut socket = open(addr, &get("/now", &lines(of))).await;
        let answer = whole_answer(&mut socket).await;
        assert!(
            answer.starts_with(&format!("HTTP/1.1 {status}")),
            "{answer}"
        );
    }

    // The scheme of an absolute target is part of the request line: 16 KiB here, and a byte more.
    for (length, status) in [(16_333, "200"), (16_334, "431")] {
        let head = get("http://a/now", &lines(fields(1, length)));
        let mut socket = open(addr, &head).await;
        let answer = whole_answer(&mut socket).await;
        let expected = format!("HTTP/1.1 {status}");
        assert!(answer.starts_with(&expected), "{answer}");
    }

    let sender = h2_client(addr).await;
    for (of, status) in [(fields(64, 1), 200), (fields(65, 1), 431)] {
        let answer = h2_status(&sender, "/now", &of).await.expect("answered");
        assert_eq!(answer.0, status);
    }
    let long = fields(1, 17 * 1024);
    let answer = h2_status(&sender, "/now", &long).await.expect("answered");
    assert_eq!(answer.0, 431);
}

#[tokio::test]
async fn a_grpc_call_with_too_large_a_head_is_refused() {
    let db = TemporaryDatabase::create("head");
    let (service, _held) = holding_service(&db);
    let (http, grpc) = both(&service, &Connections::new(4)).await;
    let sender = h2_client(grpc.bound_addr()).await;
    let path = "/grax.v1.Grax/Run";
    let many = h2_status(&sender, path, &fields(65, 1))
        .await
        .expect("answered");
    // RESOURCE_EXHAUSTED
    assert_eq!(many, (200, Some("8".to_owned())));
    let long = fields(1, 17 * 1024);
    let long = h2_status(&sender, path, &long).await.expect("answered");
    assert_eq!(long.0, 431);
    stop(service, (http, grpc)).await;
}
