//! A running service: `GET /metrics` says what `GET /health` says at the same generation, and each
//! logged change of readiness names its generation and the engine. The only test of its binary, as
//! it takes the process's log.

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use grax::Database;
use grax_server::{router, ExecutionService, ServerConfig};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn get(app: &axum::Router, path: &str) -> String {
    let request = Request::get(path)
        .header("host", "localhost")
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

/// `/health` and `/metrics` answered at one generation.
async fn both(app: &axum::Router) -> (Value, String) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let health: Value = serde_json::from_str(&get(app, "/health").await).unwrap();
        let metrics = get(app, "/metrics").await;
        let same = format!("store_readiness_generation {}", health["generation"]);
        if metrics.lines().any(|line| line == same) {
            return (health, metrics);
        }
        assert!(Instant::now() < deadline, "{health} {metrics}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn agree(health: &Value, metrics: &str) {
    let text = |value: &Value| value.as_str().unwrap().to_owned();
    let mut wanted = vec![
        format!(
            "store_readiness{{state=\"{}\"}} 1",
            text(&health["readiness"])
        ),
        format!(
            "store_service_state{{state=\"{}\"}} 1",
            text(&health["state"])
        ),
        format!(
            "store_memory_pressure{{state=\"{}\"}} 1",
            text(&health["memory_pressure"])
        ),
    ];
    for reason in health["reasons"].as_array().unwrap() {
        wanted.push(format!(
            "store_readiness_reason{{reason=\"{}\"}} 1",
            text(reason)
        ));
    }
    let observed = &health["storage_health"]["observed_state"];
    if observed.is_string() {
        wanted.push(format!(
            "store_observed_storage_health{{state=\"{}\"}} 1",
            text(observed)
        ));
    }
    for series in wanted {
        assert!(
            metrics.lines().any(|line| line == series),
            "{series} {metrics}"
        );
    }
    let set = metrics
        .lines()
        .filter(|line| line.starts_with("store_readiness_reason{") && line.ends_with(" 1"))
        .count();
    assert_eq!(
        set,
        health["reasons"].as_array().unwrap().len(),
        "{metrics}"
    );
}

fn generation(line: &str) -> u64 {
    let (_, rest) = line.split_once(" generation=").unwrap();
    rest.split(' ').next().unwrap().parse().unwrap()
}

#[tokio::test]
async fn metrics_and_health_agree_and_each_logged_change_names_its_generation() {
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("metrics-readiness").unwrap(),
    );
    let database =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let service =
        ExecutionService::start(database.handle().clone(), ServerConfig::default()).unwrap();
    let app = router(service.clone(), grax_wire::MIN_RESPONSE_BYTES);

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (health, metrics) = both(&app).await;
        agree(&health, &metrics);
        if health["readiness"] == "ready" {
            break;
        }
        assert!(Instant::now() < deadline, "{health}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    grax_server::shutdown(service).await.unwrap();
    let (health, metrics) = both(&app).await;
    assert_eq!(health["state"], "stopped");
    agree(&health, &metrics);

    let logged = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    let changes: Vec<_> = logged
        .lines()
        .filter(|line| line.contains("readiness changed"))
        .collect();
    assert!(changes.len() > 1, "{logged}");
    for line in &changes {
        assert!(line.contains("engine_identity=\"rocksdb\""), "{line}");
    }
    let generations: Vec<_> = changes.iter().map(|line| generation(line)).collect();
    assert!(
        generations.windows(2).all(|pair| pair[0] < pair[1]),
        "{logged}"
    );
    let last = health["generation"].as_u64().unwrap();
    assert!(generations.iter().all(|logged| *logged <= last), "{logged}");
}
