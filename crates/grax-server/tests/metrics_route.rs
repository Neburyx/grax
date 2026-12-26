//! `GET /metrics` over a started service, driven through the router.

use std::collections::BTreeSet;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Request, Response, StatusCode};
use grax::{Database, SchedulerConfig};
use grax_core::PropMap;
use grax_server::{router, ExecutionService, ServerConfig};
use grax_storage::{
    Availability, Database as StorageDatabase, FaultPlan, Figure, FigureAnswer, FigureProperty,
};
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
    let request = Request::get("/metrics")
        .header("host", "localhost")
        .body(Body::empty())
        .unwrap();
    let (parts, body) = app.oneshot(request).await.unwrap().into_parts();
    let bytes = body.collect().await.unwrap().to_bytes();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    (Response::from_parts(parts, ()), text)
}

#[tokio::test]
async fn a_scrape_answers_while_serving_and_after_the_service_has_shut_down() {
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
    // The index group is read only once the route has been scraped.
    let text = sampled_scrape(&app).await;
    assert!(
        text.contains("\nstore_index_cleanup_backlog_entries 0\n"),
        "{text}"
    );

    grax_server::shutdown(service).await.unwrap();
    // Nothing of the service holds the database now.
    let storage = database.handle().storage().clone();
    drop(database);
    storage.close().unwrap();
    let (response, after) = scrape(app).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(sampled(&after), "{after}");
    assert!(after.contains("\nstore_wal_bytes "), "{after}");
}

/// Whether every group has been sampled.
fn sampled(text: &str) -> bool {
    ["engine", "files", "index"]
        .iter()
        .all(|group| text.contains(&format!("store_sample_age_seconds{{group=\"{group}\"}}")))
}

/// Scrapes until every group has been sampled.
async fn sampled_scrape(app: &axum::Router) -> String {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let text = scrape(app.clone()).await.1;
        if sampled(&text) {
            return text;
        }
        assert!(Instant::now() < deadline, "{text}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn the_listed_metric_names_are_the_ones_a_scrape_shows() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("metrics-names").unwrap());
    let database =
        OwnedTemporaryDatabase::create(&authority, |path| Database::create(path)).unwrap();
    let service =
        ExecutionService::start(database.handle().clone(), ServerConfig::default()).unwrap();
    let app = router(service.clone(), grax_wire::MIN_RESPONSE_BYTES);
    let deadline = Instant::now() + Duration::from_secs(30);
    // The scheduler's state is shown once the store has been polled.
    let text = loop {
        let text = scrape(app.clone()).await.1;
        if text.contains("\n# TYPE store_scheduler_state ") {
            break text;
        }
        assert!(Instant::now() < deadline, "{text}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let shown: BTreeSet<&str> = text
        .lines()
        .filter_map(|line| line.strip_prefix("# TYPE "))
        .filter_map(|line| line.split(' ').next())
        .collect();
    let listed = grax_server::scrape_metric_names();
    let distinct: BTreeSet<&str> = listed.iter().copied().collect();
    assert_eq!(distinct.len(), listed.len(), "{listed:?}");
    assert_eq!(shown, distinct);
    grax_server::shutdown(service).await.unwrap();
}

fn value<T: Copy + Into<u64>>(figure: &Figure<T>) -> u64 {
    match figure {
        Ok(Availability::Available(value)) => (*value).into(),
        other => panic!("expected a figure, got one that is {:?}", other.is_ok()),
    }
}

/// Gives every figure but the level counts an answer of its own, so that no two series can be
/// swapped unseen. The level counts are the store's, which holds files at two levels.
fn arm_distinct(plan: &FaultPlan) {
    for (property, bytes) in [
        (FigureProperty::TableFiles, 1000),
        (FigureProperty::MemtableBytes, 1),
        (FigureProperty::LiveData, 30),
        (FigureProperty::PendingCompaction, 2),
        (FigureProperty::LiveTableBytes, 3),
        (FigureProperty::EstimatedEntries, 4),
        (FigureProperty::KeyspaceFlushes, 5),
        (FigureProperty::StallDelays, 6),
        (FigureProperty::StallStops, 7),
    ] {
        for family in 0..25 {
            plan.arm_figure_answer(property, family, FigureAnswer::Bytes(bytes));
        }
    }
    for (property, figure) in [
        (FigureProperty::RunningCompactions, 11),
        (FigureProperty::RunningFlushes, 12),
        (FigureProperty::WriteStopped, 1),
        (FigureProperty::DelayedWriteRate, 13),
        (FigureProperty::SnapshotCount, 14),
        (FigureProperty::OldestSnapshotTime, 15),
        (FigureProperty::WalBytes, 16),
        (FigureProperty::PhysicalBytes, 17),
        (FigureProperty::LiveTableFiles, 18),
    ] {
        plan.arm_figure_answer(property, 0, FigureAnswer::Bytes(figure));
    }
    plan.arm_headroom_answer(FigureAnswer::Bytes(19));
}

#[tokio::test]
async fn every_published_value_is_the_one_its_source_gives() {
    let plan = FaultPlan::new();
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("metrics-sources").unwrap(),
    );
    let owned = OwnedTemporaryDatabase::create(&authority, |path| {
        StorageDatabase::create_with_fault_plan_for_test(path, plan.clone())
    })
    .unwrap();
    let storage = owned.handle();
    let nodes = |count| {
        for _ in 0..count {
            storage.create_node(Vec::new(), PropMap::new()).unwrap();
        }
        storage.flush_for_test().unwrap();
    };
    // Files below level 0, and then fewer at level 0.
    nodes(50);
    storage.maintain_with(Default::default()).unwrap();
    nodes(1);
    storage.settle_background_work_for_test().unwrap();
    arm_distinct(&plan);
    let database = Database::from_storage(storage.clone(), SchedulerConfig::default()).unwrap();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();
    let app = router(service.clone(), grax_wire::MIN_RESPONSE_BYTES);
    let text = sampled_scrape(&app).await;

    let engine = storage.store_signals();
    let files = storage.store_file_signals();
    let mut wanted = vec![
        (
            "store_compaction_pending_bytes",
            value(&engine.pending_compaction_bytes),
        ),
        ("store_entries_estimate", value(&engine.estimated_entries)),
        (
            "store_live_data_bytes_estimate",
            value(&engine.estimated_live_bytes),
        ),
        ("store_live_table_bytes", value(&engine.live_table_bytes)),
        ("store_held_table_bytes", value(&engine.total_table_bytes)),
        ("store_stored_bytes", value(&engine.stored_bytes)),
        (
            "store_reclaimable_bytes_estimate",
            value(&engine.reclaimable_estimate_bytes),
        ),
        (
            "store_compactions_running",
            value(&engine.running_compactions),
        ),
        ("store_flushes_running", value(&engine.running_flushes)),
        (
            "store_keyspace_flushes_total",
            value(&engine.keyspace_flushes),
        ),
        ("store_write_stopped", value(&engine.write_stopped)),
        (
            "store_write_delay_rate_bytes_per_second",
            value(&engine.delayed_write_rate),
        ),
        (
            "store_write_stalls_total{kind=\"delay\"}",
            value(&engine.stall_delays),
        ),
        (
            "store_write_stalls_total{kind=\"stop\"}",
            value(&engine.stall_stops),
        ),
        ("store_snapshots", value(&engine.snapshot_count)),
        (
            "store_oldest_snapshot_timestamp_seconds",
            value(&engine.oldest_snapshot_unix_seconds),
        ),
        ("store_wal_bytes", value(&files.wal_bytes)),
        ("store_physical_bytes", value(&files.physical_bytes)),
        ("store_sst_count", value(&files.live_table_files)),
        ("store_disk_free_bytes", value(&files.disk_free_bytes)),
    ]
    .into_iter()
    .map(|(series, figure)| (series.to_owned(), figure))
    .collect::<Vec<_>>();
    let distinct: BTreeSet<_> = wanted.iter().map(|(_, figure)| figure).collect();
    assert_eq!(distinct.len(), wanted.len(), "{wanted:?}");

    let levels: Vec<u64> = engine.level_files.iter().map(value).collect();
    assert!(levels[0] > 0 && levels[1..].iter().any(|count| *count > 0));
    assert!(levels[1..].iter().any(|count| *count != levels[0]));
    assert_ne!(levels[0], value(&engine.level0_files_largest_keyspace));
    for (level, count) in levels.into_iter().enumerate() {
        wanted.push((format!("store_level_files{{level=\"{level}\"}}"), count));
    }
    wanted.push((
        "store_level0_files_largest_keyspace".to_owned(),
        value(&engine.level0_files_largest_keyspace),
    ));
    for (series, figure) in wanted {
        let line = format!("{series} {figure}");
        assert!(text.lines().any(|shown| shown == line), "{line}\n{text}");
    }
    grax_server::shutdown(service).await.unwrap();
}

#[tokio::test]
async fn a_held_write_and_a_held_read_do_not_stop_the_route() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("metrics-held").unwrap());
    let owned =
        OwnedTemporaryDatabase::create(&authority, |path| StorageDatabase::create(path)).unwrap();
    let storage = owned.handle();
    let database = Database::from_storage(storage.clone(), SchedulerConfig::default()).unwrap();
    let write = storage.begin_write().unwrap();
    write.create_node(Vec::new(), Default::default()).unwrap();
    let read = storage.begin_read().unwrap();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();
    let app = router(service.clone(), grax_wire::MIN_RESPONSE_BYTES);

    let ages = ["engine", "files", "index", "process"]
        .map(|group| format!("store_sample_age_seconds{{group=\"{group}\"}}"));
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (parts, text) = scrape(app.clone()).await;
        assert_eq!(parts.status(), StatusCode::OK);
        if ages.iter().all(|age| text.contains(age.as_str())) {
            assert!(text.contains("\nstore_wal_bytes "), "{text}");
            break;
        }
        assert!(Instant::now() < deadline, "{text}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop((write, read));
    grax_server::shutdown(service).await.unwrap();
}
