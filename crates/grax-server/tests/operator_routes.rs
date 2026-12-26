//! The operator's requests to compact and to back up, over a socket and on a router of the
//! caller's own.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::{to_bytes, Body};
use axum::http::Request;
use grax::Database;
use grax_server::{router, ExecutionService, HostedOptions, HttpConfig, Listener, ServerConfig};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    decode_backup_report, decode_compaction_report, decode_operation_refusal, WireCompactionEnd,
    WireOperationRefusal,
};
use tower::ServiceExt as _;
use tracing::field::{Field, Visit};

const PATIENT: Duration = Duration::from_secs(30);
const REQUEST: &str = r#"{"format_version":3}"#;
/// Both operator routes, each with a request it accepts.
const ROUTES: [(&str, &str); 2] = [
    ("/admin/compaction", REQUEST),
    ("/admin/backup", r#"{"format_version":3,"label":"nightly"}"#),
];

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

/// The whole answers of `requests`, each a path and a body, to a listener opened with `config`.
async fn over_a_socket(
    service: Arc<ExecutionService>,
    config: HttpConfig,
    requests: &'static [(&str, &str)],
) -> Vec<String> {
    let listener = Listener::bind_http(service, config)
        .await
        .expect("HTTP binds");
    let address = listener.bound_addr();
    tokio::task::spawn_blocking(move || {
        requests
            .iter()
            .map(|(path, body)| post(address, path, body))
            .collect()
    })
    .await
    .expect("client")
}

fn post(address: SocketAddr, path: &str, body: &str) -> String {
    let mut stream = TcpStream::connect_timeout(&address, PATIENT).expect("connect");
    stream.set_read_timeout(Some(PATIENT)).expect("timeout");
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).expect("write");
    let mut answer = String::new();
    stream.read_to_string(&mut answer).expect("read");
    answer
}

#[test]
fn a_loopback_listener_compacts_and_answers_with_the_report() {
    against_a_service("operator-compaction", |service| async move {
        let answers = over_a_socket(service, HttpConfig::default(), &ROUTES[..1]).await;
        let answer = &answers[0];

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
        // Bound to loopback all the same: the acknowledgement alone closes the routes.
        let config = HttpConfig {
            allow_insecure_remote: true,
            ..HttpConfig::default()
        };

        for answer in over_a_socket(service, config, &ROUTES).await {
            assert!(answer.starts_with("HTTP/1.1 403 "), "{answer}");
            assert!(answer.contains("\"code\":\"NOT_PERMITTED\""), "{answer}");
        }
    });
}

#[test]
fn a_router_of_the_callers_own_refuses() {
    against_a_service("operator-router", |service| async move {
        for (path, valid) in ROUTES {
            // Longer than any request may be: refused before the body is read.
            for body in [valid.to_owned(), " ".repeat(5 << 20)] {
                let request = Request::builder()
                    .method("POST")
                    .uri(path)
                    .header("host", "localhost")
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .expect("request");

                let answer = router(Arc::clone(&service), 1 << 20)
                    .oneshot(request)
                    .await
                    .expect("answer");

                assert_eq!(answer.status(), 403, "{path}");
                let body = to_bytes(answer.into_body(), usize::MAX)
                    .await
                    .expect("body");
                let body = String::from_utf8_lossy(&body);
                assert!(body.contains("\"code\":\"NOT_PERMITTED\""), "{body}");
            }
        }
    });
}

/// Every event of the process, from every target, its fields written out.
struct Log(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for Log {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Line(String);
        impl Visit for Line {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                self.0 += &format!(" {}={value:?}", field.name());
            }
        }
        let mut line = Line(event.metadata().target().to_owned());
        event.record(&mut line);
        self.0.lock().expect("log").push(line.0);
    }
}

/// The name of a directory for backups, which nothing else in an answer or a line holds.
const ROOT: &str = "grax-operator-secret-root";

/// Removes what is at the path, a directory or a file, on drop.
struct Removed(PathBuf);

impl Drop for Removed {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.0));
        drop(std::fs::remove_file(&self.0));
    }
}

/// The status line and body of an answer to a backup under `label`.
async fn back_up(address: SocketAddr, label: &str) -> (String, Vec<u8>) {
    let body = format!(r#"{{"format_version":3,"label":"{label}"}}"#);
    let answer = tokio::task::spawn_blocking(move || post(address, "/admin/backup", &body))
        .await
        .expect("client");
    assert!(!answer.contains(ROOT), "{answer}");
    let (head, body) = answer.split_once("\r\n\r\n").expect("a whole head");
    let status = head.lines().next().expect("a status line").to_owned();
    (status, body.as_bytes().to_vec())
}

#[test]
fn a_backup_is_made_under_the_root_and_neither_answer_nor_log_names_it() {
    let lines = Arc::new(Mutex::new(Vec::new()));
    tracing::subscriber::set_global_default(Log(Arc::clone(&lines))).expect("the only subscriber");
    let base = std::env::temp_dir().canonicalize().expect("temporary");
    let root = base.join(format!("{ROOT}-{}", std::process::id()));
    std::fs::create_dir(&root).expect("create the root");
    let _removed = Removed(root.clone());
    let kept: PathBuf = root.clone();

    against_a_service("operator-backup", |service| async move {
        service
            .adopt_backup_root(kept.clone())
            .expect("adopt the root");
        let listener = Listener::bind_http(service, HttpConfig::default())
            .await
            .expect("HTTP binds");
        let address = listener.bound_addr();

        let (status, body) = back_up(address, "nightly").await;
        assert!(status.contains(" 200 "), "{status}");
        decode_backup_report(&body).expect("a report");
        drop(Database::open(kept.join("nightly")).expect("the backup opens"));

        for (label, expected, refusal) in [
            ("nightly", " 409 ", WireOperationRefusal::DestinationExists),
            ("..", " 400 ", WireOperationRefusal::InvalidLabel),
        ] {
            let (status, body) = back_up(address, label).await;
            assert!(status.contains(expected), "{label}: {status}");
            assert_eq!(decode_operation_refusal(&body).expect("a refusal"), refusal);
        }
        assert_eq!(std::fs::read_dir(&kept).expect("root").count(), 1);

        // A file where the root was: permissions would not stop a test run as root.
        std::fs::remove_dir_all(&kept).expect("remove the root");
        std::fs::write(&kept, b"").expect("a file in its place");
        let (status, body) = back_up(address, "later").await;
        assert!(status.contains(" 500 "), "{status}");
        let refusal = decode_operation_refusal(&body).expect("a refusal");
        assert!(
            matches!(refusal, WireOperationRefusal::Failed { .. }),
            "{refusal:?}"
        );
    });

    let lines = lines.lock().expect("log");
    for line in lines.iter() {
        assert!(!line.contains(ROOT), "{line}");
    }
    for (target, field) in [
        ("grax_server::access", "op=\"POST /admin/backup\""),
        ("grax_server::operation", "operation=\"backup\""),
    ] {
        let said = |line: &String| line.starts_with(target) && line.contains(field);
        assert!(lines.iter().any(said), "{target} {field}: {lines:?}");
    }
}
