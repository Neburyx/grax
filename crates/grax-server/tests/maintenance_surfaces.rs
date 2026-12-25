//! While a compaction holds reads closed, every surface says `maintenance`, and says it no longer
//! once the run ends or for anything that only waits for the write lane.

mod support;

#[path = "cross_surface/surfaces.rs"]
mod surfaces;

use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt as _;

use grax::{Database, MaintenanceEnd, PressureState, SchedulerConfig};
use grax::{StorageHealthState as Health, Value as QueryValue};
use grax_core::MemoryOwner;
use grax_server::readiness::{Readiness, Reason};
use grax_server::{
    router, shutdown, ExecutionService, GrpcAdapter, GrpcConfig, HostedOptions, ReleaseStatus,
    ServerConfig, ServiceState, ShutdownStatus,
};
use grax_storage::{Database as StorageDatabase, StallSignal};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{proto, WIRE_VERSION};

use surfaces::{Expected, Log, Walk};

/// Only one test at a time: both services write to the one log that the first of them reads.
static ALONE: Mutex<()> = Mutex::new(());

/// The age past which a reading no longer counts, as the server has it.
const FRESHNESS: Duration = Duration::from_secs(5);

const READY: Expected = Expected {
    readiness: Readiness::Ready,
    reasons: &[],
    held: &[],
    health: Health::Healthy,
    observed: Health::Healthy,
    pressure: Some(PressureState::Normal),
};

const fn not_ready(reasons: &'static [Reason]) -> Expected {
    Expected {
        readiness: Readiness::NotReady,
        reasons,
        ..READY
    }
}

fn temporary(tag: &str) -> TemporaryCleanupAuthority {
    let target = TemporaryDatabaseTarget::reserve(&format!("maintenance-{tag}")).unwrap();
    TemporaryCleanupAuthority::new(target)
}

/// A plain directory in a temporary place, removed with all it holds when dropped.
struct Directory {
    path: PathBuf,
    _place: TemporaryCleanupAuthority,
}

impl Directory {
    fn new(tag: &str) -> Self {
        let place = temporary(tag);
        let path = place.path().unwrap();
        std::fs::create_dir(&path).unwrap();
        Directory {
            path,
            _place: place,
        }
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// The runtime of a test and the service it started. Dropping it, after a failure too, shuts the
/// service down, which ends what still runs on the database, so that its directory can be removed.
struct Ending {
    runtime: tokio::runtime::Runtime,
    service: OnceLock<Arc<ExecutionService>>,
}

impl Ending {
    fn new() -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        Ending {
            runtime,
            service: OnceLock::new(),
        }
    }
}

impl Drop for Ending {
    fn drop(&mut self) {
        if let Some(service) = self.service.take() {
            let _ = self.runtime.block_on(shutdown(service));
        }
    }
}

/// Waits for `done`, letting the tasks of this runtime run.
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn compaction(
    service: &Arc<ExecutionService>,
) -> tokio::task::JoinHandle<Result<grax::MaintenanceReport, grax_server::CompactionError>> {
    let service = Arc::clone(service);
    tokio::spawn(async move { service.compact().await })
}

#[test]
fn every_surface_says_maintenance_only_while_a_run_holds_reads_closed() {
    let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
    let folder = temporary("walk");
    let backups = Directory::new("backups");
    let ending = Ending::new();
    let body = walk_through(
        folder.path().unwrap(),
        backups.path.clone(),
        &ending.service,
    );
    ending.runtime.block_on(body);
}

async fn walk_through(path: PathBuf, root: PathBuf, started: &OnceLock<Arc<ExecutionService>>) {
    const MAINTENANCE: &[Reason] = &[Reason::Maintenance];
    const PRESSED: &[Reason] = &[Reason::MemoryPressure];
    const BOTH: &[Reason] = &[Reason::Stalled, Reason::MemoryPressure];
    const HOUR: Duration = Duration::from_secs(3600);

    let log = Log::take();
    let storage = StorageDatabase::create(path).unwrap();
    // One tick at the start and none after, so that the scheduler's figures stand still.
    let scheduler = SchedulerConfig {
        poll_interval: HOUR,
        base_backoff: HOUR,
        max_backoff: HOUR,
        ..SchedulerConfig::default()
    };
    let database = Database::from_storage(storage.clone(), scheduler).unwrap();
    let governor = database.governor().clone();
    let service = ExecutionService::start_hosted(
        database.clone(),
        ServerConfig::default(),
        HostedOptions::default(),
    )
    .unwrap();
    assert!(started.set(Arc::clone(&service)).is_ok());
    service.adopt_backup_root(root).unwrap();
    let mut walk = Walk::new(&service, &log);
    walk.not_above(READY).await;

    // An open read keeps the run waiting, with new reads refused, until it is dropped.
    let read = database.begin_read().unwrap();
    let running = compaction(&service);
    walk.same(not_ready(MAINTENANCE)).await;
    let during = service.readiness().generation;

    drop(read);
    let report = running.await.unwrap().expect("a report");
    assert!(matches!(report.end, MaintenanceEnd::Completed(_)));
    walk.same(READY).await;
    assert!(service.readiness().generation > during);

    // A backup that waits for the write lane holds no reads closed.
    let write = storage.begin_write().unwrap();
    let backing = Arc::clone(&service);
    let backup = tokio::spawn(async move { backing.backup("queued").await });
    until("the backup did not queue", || {
        storage.write_gate_waiters().foreground == 1
    })
    .await;
    assert_eq!(service.readiness().evaluation.assessment.reasons, []);

    let most = governor.cap() / 10 * 9;
    let reserved = governor
        .try_reserve(MemoryOwner::Query, most.saturating_sub(governor.in_use()))
        .unwrap();
    walk.same(Expected {
        pressure: Some(PressureState::Pressure),
        ..not_ready(PRESSED)
    })
    .await;

    storage.force_stall_signal_for_test(Some(StallSignal::Stalled));
    walk.not_above(Expected {
        health: Health::Stalled,
        observed: Health::Stalled,
        pressure: Some(PressureState::Pressure),
        ..not_ready(BOTH)
    })
    .await;
    assert_eq!(storage.write_gate_waiters().foreground, 1, "still queued");

    storage.force_stall_signal_for_test(None);
    drop(reserved);
    write.rollback();
    backup.await.unwrap().expect("a backup");
}

async fn get(service: &Arc<ExecutionService>, path: &str) -> (StatusCode, String) {
    let request = Request::get(path)
        .header("host", "localhost")
        .body(Body::empty())
        .unwrap();
    let response = router(Arc::clone(service), 1_000_000)
        .oneshot(request)
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

async fn grpc_health(service: &Arc<ExecutionService>) -> Value {
    let adapter = GrpcAdapter::new(Arc::clone(service), GrpcConfig::default());
    let admin = proto::AdminRequest {
        format_version: WIRE_VERSION.0,
    };
    let outcome = support::grpc::call_message(adapter, "Health", &admin).await;
    assert_eq!(outcome.status, tonic::Code::Ok);
    let health = proto::proto_health_to_wire(&outcome.decode_one::<proto::HealthResponse>())
        .expect("decode the gRPC health message");
    serde_json::to_value(health).unwrap()
}

/// Holds both health transports, `GET /ready` and the metrics to the reasons of the in-process
/// answer at one generation: the `lifecycle` reason first and `maintenance` among the rest. A
/// reading that has aged out, as no poll runs during shutdown, adds only `storage_unknown`.
async fn retained_surfaces_say(service: &Arc<ExecutionService>, lifecycle: Reason) {
    let deadline = Instant::now() + Duration::from_secs(20);
    let (snapshot, http, grpc, ready, metrics) = loop {
        let snapshot = service.readiness();
        let http = get(service, "/health").await;
        let grpc = grpc_health(service).await;
        let ready = get(service, "/ready").await;
        let metrics = get(service, "/metrics").await;
        if service.readiness().generation == snapshot.generation {
            break (snapshot, http, grpc, ready, metrics);
        }
        assert!(Instant::now() < deadline, "the answer never stood still");
    };
    let reasons = &snapshot.evaluation.assessment.reasons;
    assert_eq!(reasons.first(), Some(&lifecycle), "{reasons:?}");
    assert!(reasons.contains(&Reason::Maintenance), "{reasons:?}");
    let outdated = snapshot
        .last_reading
        .is_some_and(|last| last.observed_at.elapsed() >= FRESHNESS);
    let allowed = |reason: &Reason| {
        *reason == lifecycle
            || *reason == Reason::Maintenance
            || (*reason == Reason::StorageUnknown && outdated)
    };
    assert!(reasons.iter().all(allowed), "{reasons:?}");
    let names: Vec<&str> = reasons.iter().map(|reason| reason.as_str()).collect();

    assert_eq!(http.0, StatusCode::OK, "{}", http.1);
    assert_eq!(ready.0, StatusCode::SERVICE_UNAVAILABLE, "{}", ready.1);
    let http: Value = serde_json::from_str(&http.1).unwrap();
    let ready: Value = serde_json::from_str(&ready.1).unwrap();
    for (surface, document) in [("HTTP", &http), ("gRPC", &grpc), ("/ready", &ready)] {
        assert_eq!(document["generation"], snapshot.generation, "{surface}");
        assert_eq!(document["readiness"], "not_ready", "{surface}");
        assert_eq!(document["reasons"], json!(names), "{surface}");
    }

    assert_eq!(metrics.0, StatusCode::OK, "{}", metrics.1);
    let generation = format!("store_readiness_generation {}", snapshot.generation);
    assert!(
        metrics.1.lines().any(|line| line == generation),
        "{}",
        metrics.1
    );
    let listed: BTreeSet<&str> = metrics
        .1
        .lines()
        .filter_map(|line| line.strip_prefix("store_readiness_reason{reason=\""))
        .filter_map(|line| line.strip_suffix("\"} 1"))
        .collect();
    assert_eq!(listed, names.into_iter().collect());
}

#[test]
fn shutdown_keeps_maintenance_beside_its_own_reason() {
    let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
    let folder = temporary("shutdown");
    let ending = Ending::new();
    let body = shut_down_while_held(folder.path().unwrap(), &ending.service);
    ending.runtime.block_on(body);
}

async fn shut_down_while_held(path: PathBuf, started: &OnceLock<Arc<ExecutionService>>) {
    let database = Database::create(path).unwrap();
    let service = ExecutionService::start_hosted(
        database.clone(),
        ServerConfig::default(),
        HostedOptions::default(),
    )
    .unwrap();
    assert!(started.set(Arc::clone(&service)).is_ok());
    until("the service is not ready", || {
        service.readiness().evaluation.assessment.reasons.is_empty()
    })
    .await;

    // A read of the service, parked before it opens a snapshot, holds shutdown at its drain.
    let hold = service.hold_reads_until_dropped();
    let parked = {
        let service = Arc::clone(&service);
        tokio::spawn(async move {
            let query = "RETURN 1".to_owned();
            let parameters = HashMap::<String, QueryValue>::new();
            service.execute_read(query, parameters).await.map(drop)
        })
    };
    until("the read did not park", || hold.parked() == 1).await;
    let read = database.begin_read().unwrap();
    let running = compaction(&service);
    until("reads were not held", || {
        service.readiness().evaluation.assessment.reasons == [Reason::Maintenance]
    })
    .await;

    let stopping = tokio::spawn(shutdown(Arc::clone(&service)));
    // Shutdown cancels the run, which leaves reads refused.
    let ran = running.await.unwrap();
    assert!(
        !matches!(&ran, Ok(report) if matches!(report.end, MaintenanceEnd::Completed(_))),
        "{ran:?}"
    );
    assert_eq!(service.readiness().lifecycle, ServiceState::Draining);
    retained_surfaces_say(&service, Reason::Draining).await;

    // The database is closed with nothing left to ask.
    drop(read);
    drop(database);
    drop(hold);
    drop(parked.await.unwrap());
    let report = stopping.await.unwrap().expect("shutdown runs");
    assert_eq!(report.status(), ShutdownStatus::Stopped, "{report:?}");
    assert_eq!(
        report.release_status(),
        Some(ReleaseStatus::Released { overran: false })
    );
    retained_surfaces_say(&service, Reason::Stopped).await;
}
