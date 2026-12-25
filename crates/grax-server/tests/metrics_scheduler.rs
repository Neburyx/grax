//! A running service whose index build is refused: `GET /metrics` counts it, and the log names the
//! job once, however many ticks fail. The only test of its binary, as it takes the process's log.

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use grax::{Database, SchedulerConfig, WriteLimits};
use grax_core::{LabelId, PropKeyId, PropMap, Value};
use grax_server::{router, ExecutionService, ServerConfig};
use grax_storage::Database as StorageDatabase;
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use http_body_util::BodyExt;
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

async fn scrape(app: &axum::Router) -> String {
    let request = Request::get("/metrics")
        .header("host", "localhost")
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

/// Scrapes until the failure count is at least `count`, and returns the answer and its count.
async fn after_failures(app: &axum::Router, count: u64) -> (String, u64) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let text = scrape(app).await;
        let failures = text
            .lines()
            .find_map(|line| line.strip_prefix("store_scheduler_consecutive_failures "))
            .map(|value| value.parse::<u64>().unwrap());
        if let Some(failures) = failures.filter(|failures| *failures >= count) {
            return (text, failures);
        }
        assert!(Instant::now() < deadline, "{text}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn a_refused_index_build_is_counted_and_named_once() {
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("metrics-scheduler").unwrap(),
    );
    let path = &authority.path().unwrap();
    let storage = StorageDatabase::create(path).unwrap();
    let label = LabelId(1);
    for _ in 0..8 {
        let props = PropMap::from([(PropKeyId(1), Value::Int(1))]);
        storage.create_node(vec![label], props).unwrap();
    }
    let job = storage.create_index(label, PropKeyId(1)).unwrap();
    storage.close().unwrap();
    // Too few mutations for one segment of the build.
    let limits = WriteLimits {
        max_write_mutations: 1,
        ..WriteLimits::default()
    };
    let storage = StorageDatabase::open_with_limits(path, limits).unwrap();
    let database = Database::from_storage(storage, SchedulerConfig::default()).unwrap();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();
    let app = router(service.clone(), grax_wire::MIN_RESPONSE_BYTES);

    let (text, failures) = after_failures(&app, 1).await;
    let counted = "store_scheduler_failing_subjects{code=\"WRITE_TOO_LARGE\",kind=\"job\"} 1";
    assert!(text.lines().any(|line| line == counted), "{text}");
    let generation = service.readiness().generation;
    // One more than was seen, so that it is a later reading.
    after_failures(&app, failures + 1).await;
    // A later failure is another answer.
    assert!(service.readiness().generation > generation);

    let logged = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    let named: Vec<_> = logged
        .lines()
        .filter(|line| line.contains("background work is failing"))
        .collect();
    assert_eq!(named.len(), 1, "{logged}");
    let subject = format!(
        "kind=\"job\" subject=job={} code=WRITE_TOO_LARGE",
        job.get()
    );
    assert!(named[0].ends_with(&subject), "{logged}");

    grax_server::shutdown(service).await.unwrap();
    authority.checked_cleanup().unwrap();
}
