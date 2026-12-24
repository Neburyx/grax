//! `GET /metrics` over a started service, driven through the router.

use std::io::Write;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{Request, Response, StatusCode};
use grax::Database;
use grax_server::{router, ExecutionService, ServerConfig};
use grax_testkit::{OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use http_body_util::BodyExt;
use tower::ServiceExt;

/// What the log writes, kept for the test to read.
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

async fn scrape(app: axum::Router) -> (Response<()>, String) {
    let request = Request::get("/metrics").body(Body::empty()).unwrap();
    let (parts, body) = app.oneshot(request).await.unwrap().into_parts();
    let bytes = body.collect().await.unwrap().to_bytes();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    (Response::from_parts(parts, ()), text)
}

#[tokio::test]
async fn a_scrape_answers_while_serving_and_after_the_database_is_released() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("metrics-route").unwrap());
    let database =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let service =
        ExecutionService::start(database.handle().clone(), ServerConfig::default()).unwrap();
    // Smaller than the body, which the response cap does not apply to.
    let app = router(service.clone(), grax_wire::MIN_RESPONSE_BYTES);

    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    // The handler runs on this thread, the only one the subscriber is set for.
    let guard = tracing::subscriber::set_default(subscriber);
    let (response, text) = scrape(app.clone()).await;
    drop(guard);
    let logged = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    let access: Vec<_> = logged
        .lines()
        .filter(|line| line.contains("grax_server::access"))
        .collect();
    let id = response.headers()["x-request-id"].to_str().unwrap();
    assert_eq!(access.len(), 1, "{logged}");
    assert!(access[0].contains("op=\"GET /metrics\""), "{logged}");
    assert!(access[0].contains(id), "{logged}");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/plain; version=0.0.4; charset=utf-8"
    );
    assert!(response.headers().contains_key("x-request-id"));
    assert!(text.len() > grax_wire::MIN_RESPONSE_BYTES, "{}", text.len());
    assert!(text.contains("store_engine_info{engine=\"rocksdb\"} 1\n"));
    assert!(text.contains(
        "store_metric_unavailable{metric=\"store_wal_bytes\",series=\"\",reason=\"not_sampled\"} 1\n"
    ));

    grax_server::shutdown(service).await.unwrap();
    let (response, after) = scrape(app).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(after, text);
}
