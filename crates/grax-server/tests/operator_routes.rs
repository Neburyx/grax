//! The operator's request to compact, over a socket and on a router of the caller's own.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use axum::body::{to_bytes, Body};
use axum::http::Request;
use grax::Database;
use grax_server::{router, ExecutionService, HostedOptions, HttpConfig, Listener, ServerConfig};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{decode_compaction_report, WireCompactionEnd};
use tower::ServiceExt as _;

const PATIENT: Duration = Duration::from_secs(30);
const REQUEST: &str = r#"{"format_version":3}"#;

/// Run `client` against a hosted service over a new database, then shut it down.
fn against_a_service<F>(tag: &str, client: impl FnOnce(Arc<ExecutionService>) -> F)
where
    F: std::future::Future<Output = ()>,
{
    let cleanup =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve(tag).expect("reserve"));
    let db = OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
        .expect("create database");
    let service = ExecutionService::start_hosted(
        db.handle().clone(),
        ServerConfig::default(),
        HostedOptions::default(),
    )
    .expect("hosted start");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        client(Arc::clone(&service)).await;
        grax_server::shutdown(service).await.expect("shutdown runs");
    });
}

/// The whole answer of one request to a listener opened with `config`.
async fn over_a_socket(service: Arc<ExecutionService>, config: HttpConfig) -> String {
    let listener = Listener::bind_http(service, config)
        .await
        .expect("HTTP binds");
    let address = listener.bound_addr();
    tokio::task::spawn_blocking(move || post(address))
        .await
        .expect("client")
}

fn post(address: SocketAddr) -> String {
    let mut stream = TcpStream::connect_timeout(&address, PATIENT).expect("connect");
    stream.set_read_timeout(Some(PATIENT)).expect("timeout");
    let request = format!(
        "POST /admin/compaction HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{REQUEST}",
        REQUEST.len()
    );
    stream.write_all(request.as_bytes()).expect("write");
    let mut answer = String::new();
    stream.read_to_string(&mut answer).expect("read");
    answer
}

#[test]
fn a_loopback_listener_compacts_and_answers_with_the_report() {
    against_a_service("operator-compaction", |service| async move {
        let answer = over_a_socket(service, HttpConfig::default()).await;

        assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
        assert!(answer.contains("\r\nx-request-id: "), "{answer}");
        let (_, body) = answer.split_once("\r\n\r\n").expect("a whole head");
        let report = decode_compaction_report(body.as_bytes()).expect("a report");
        assert!(matches!(
            report.run_end,
            WireCompactionEnd::Completed { .. }
        ));
    });
}

#[test]
fn a_listener_that_accepts_remote_connections_refuses() {
    against_a_service("operator-remote", |service| async move {
        // Bound to loopback all the same: the acknowledgement alone closes the route.
        let config = HttpConfig {
            allow_insecure_remote: true,
            ..HttpConfig::default()
        };

        let answer = over_a_socket(service, config).await;

        assert!(answer.starts_with("HTTP/1.1 403 "), "{answer}");
        assert!(answer.contains("\"code\":\"NOT_PERMITTED\""), "{answer}");
    });
}

#[test]
fn a_router_of_the_callers_own_refuses() {
    against_a_service("operator-router", |service| async move {
        // Longer than any request may be: refused before the body is read.
        for body in [REQUEST.to_owned(), " ".repeat(5 << 20)] {
            let request = Request::builder()
                .method("POST")
                .uri("/admin/compaction")
                .header("host", "localhost")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .expect("request");

            let answer = router(Arc::clone(&service), 1 << 20)
                .oneshot(request)
                .await
                .expect("answer");

            assert_eq!(answer.status(), 403);
            let body = to_bytes(answer.into_body(), usize::MAX)
                .await
                .expect("body");
            let body = String::from_utf8_lossy(&body);
            assert!(body.contains("\"code\":\"NOT_PERMITTED\""), "{body}");
        }
    });
}
