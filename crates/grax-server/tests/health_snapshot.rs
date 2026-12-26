//! `Health` says what the server is, how its store is and whether to send it work, alike over HTTP
//! and gRPC and from one readiness snapshot.

mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use tower::ServiceExt as _;

use grax::{Database, SchedulerConfig, StorageHealthState};
use grax_core::{LabelId, MemoryOwner, PropKeyId, PropMap, Value};
use grax_server::readiness::{ObservedCondition, Readiness, ReadinessSnapshot};
use grax_server::{router, ExecutionService, GrpcAdapter, GrpcConfig, ServerConfig};
use grax_storage::{Database as StorageDatabase, FaultSite, FaultStatusKind, StallSignal};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    decode_health_response, decode_readiness_response, proto, WireConditionObserved as Observed,
    WireHealthResponse, WireMemoryPressure as Pressure, WireReadiness,
    WireReadinessReason as Reason, WireReadinessResponse, WireServiceState,
    WireStorageHealthState as State, WIRE_VERSION,
};

async fn http_health(service: &Arc<ExecutionService>) -> WireHealthResponse {
    let request = Request::builder()
        .method("GET")
        .uri("/health")
        .header("host", "localhost")
        .body(Body::empty())
        .unwrap();
    let response = router(service.clone(), 1_000_000)
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    decode_health_response(&bytes).expect("decode the HTTP health body")
}

async fn grpc_health(service: &Arc<ExecutionService>) -> WireHealthResponse {
    let adapter = GrpcAdapter::new(service.clone(), GrpcConfig::default());
    let admin = proto::AdminRequest {
        format_version: WIRE_VERSION.0,
    };
    let outcome = support::grpc::call_message(adapter, "Health", &admin).await;
    assert_eq!(outcome.status, tonic::Code::Ok);
    proto::proto_health_to_wire(&outcome.decode_one::<proto::HealthResponse>())
        .expect("decode the gRPC health message")
}

async fn http_ready(service: &Arc<ExecutionService>) -> (StatusCode, WireReadinessResponse) {
    let request = Request::builder()
        .method("GET")
        .uri("/ready")
        .header("host", "localhost")
        .body(Body::empty())
        .unwrap();
    let response = router(service.clone(), 1_000_000)
        .oneshot(request)
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let ready = decode_readiness_response(&bytes).expect("decode the readiness body");
    (status, ready)
}

/// Waits for a snapshot that `wanted` accepts, asks both transports and `/ready` while it stands
/// and holds their answers equal in everything the snapshot and the build give. Returns the HTTP
/// one.
async fn answer(
    service: &Arc<ExecutionService>,
    wanted: impl Fn(&ReadinessSnapshot) -> bool,
) -> WireHealthResponse {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(Instant::now() < deadline, "{:?}", service.readiness());
        let before = service.readiness();
        if wanted(&before) {
            let http = http_health(service).await;
            let grpc = grpc_health(service).await;
            let (status, ready) = http_ready(service).await;
            if service.readiness().generation == before.generation {
                assert_eq!(
                    (http.generation, grpc.generation),
                    (before.generation, before.generation)
                );
                assert_eq!(http.storage_engine, grpc.storage_engine);
                assert_eq!(http.schema_version, grpc.schema_version);
                assert_eq!(http.build_version, grpc.build_version);
                assert_eq!(http.state, grpc.state);
                assert_eq!(http.readiness, grpc.readiness);
                assert_eq!(http.reasons, grpc.reasons);
                assert_eq!(http.holds, grpc.holds);
                assert_eq!(ready.generation, before.generation);
                assert_eq!(ready.readiness, http.readiness);
                assert_eq!(ready.reasons, http.reasons);
                assert_eq!(ready.holds, http.holds);
                let expected = match ready.readiness {
                    WireReadiness::NotReady => StatusCode::SERVICE_UNAVAILABLE,
                    WireReadiness::Ready | WireReadiness::Degraded => StatusCode::OK,
                };
                assert_eq!(status, expected);
                assert_eq!(http.memory_pressure, grpc.memory_pressure);
                // The age is of each answer, not of the snapshot.
                let without_age = |health: &WireHealthResponse| {
                    let mut storage = health.storage_health;
                    assert!(storage.observed_age_ms.take().is_some());
                    storage
                };
                assert_eq!(without_age(&http), without_age(&grpc));
                assert!(http.storage_health.background_errors.is_some());
                return http;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn reads(health: StorageHealthState) -> impl Fn(&ReadinessSnapshot) -> bool {
    move |snapshot| {
        snapshot
            .last_reading
            .is_some_and(|last| last.health == health)
    }
}

/// The state and what the poll read, of an answer that does not want work and lists `reason`.
fn not_ready(health: &WireHealthResponse, reason: Reason) -> (State, State) {
    assert_eq!(health.readiness, WireReadiness::NotReady);
    assert!(health.reasons.contains(&reason), "{:?}", health.reasons);
    (
        health.storage_health.state,
        health
            .storage_health
            .observed_state
            .expect("a poll has ended"),
    )
}

#[tokio::test(flavor = "current_thread")]
async fn a_healthy_server_answers_alike_and_is_ready() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("health-ready").unwrap());
    let database = Database::create(authority.path().unwrap()).unwrap();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();

    let health = answer(&service, |snapshot| {
        snapshot.evaluation.assessment.readiness == Readiness::Ready
    })
    .await;
    assert_eq!(health.storage_engine, "rocksdb");
    assert_eq!(health.schema_version, grax_storage::tables::SCHEMA_VERSION);
    assert_eq!(health.build_version, env!("CARGO_PKG_VERSION"));
    assert_eq!(health.state, WireServiceState::Running);
    assert_eq!(health.storage_health.state, State::Healthy);
    assert_eq!(health.memory_pressure, Pressure::Clear);
    assert_eq!(health.readiness, WireReadiness::Ready);
    assert_eq!(health.reasons, []);
}

#[tokio::test(flavor = "current_thread")]
async fn each_state_of_the_store_is_reported_with_its_reason() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("health-storage").unwrap());
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    let database = Database::from_storage(storage.clone(), SchedulerConfig::default()).unwrap();
    let governor = database.governor().clone();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();

    let healthy = answer(&service, reads(StorageHealthState::Healthy)).await;
    assert_eq!(healthy.storage_health.state, State::Healthy);
    assert_eq!(healthy.memory_pressure, Pressure::Clear);

    // Most of the governed ceiling in one reservation.
    let held = governor
        .try_reserve(
            MemoryOwner::Query,
            (governor.cap() / 10 * 9).saturating_sub(governor.in_use()),
        )
        .unwrap();
    let pressured = answer(&service, |snapshot| {
        snapshot.published_pressure() == Some(grax::PressureState::Pressure)
    })
    .await;
    assert_eq!(pressured.memory_pressure, Pressure::Pressured);
    not_ready(&pressured, Reason::MemoryPressure);
    drop(held);

    storage.force_stall_signal_for_test(Some(StallSignal::Stalled));
    let health = answer(&service, reads(StorageHealthState::Stalled)).await;
    assert_eq!(
        not_ready(&health, Reason::Stalled),
        (State::Stalled, State::Stalled)
    );

    storage.force_stall_signal_for_test(Some(StallSignal::Unknown));
    let health = answer(&service, reads(StorageHealthState::Unknown)).await;
    assert_eq!(
        not_ready(&health, Reason::StorageUnknown),
        (State::Unknown, State::Unknown)
    );
    storage.force_stall_signal_for_test(None);

    storage.force_read_failures_for_test(true);
    let health = answer(&service, |snapshot| {
        snapshot
            .evaluation
            .assessment
            .reasons
            .contains(&grax_server::readiness::Reason::ReadCheckFailing)
    })
    .await;
    not_ready(&health, Reason::ReadCheckFailing);
    storage.force_read_failures_for_test(false);

    let _ = storage.report_status_for_test(FaultStatusKind::Io, "IO error: x", FaultSite::Flush);
    let health = answer(&service, reads(StorageHealthState::WriteUnavailable)).await;
    assert_eq!(
        not_ready(&health, Reason::WriteUnavailable),
        (State::WriteUnavailable, State::WriteUnavailable)
    );

    let _ = storage.report_status_for_test(
        FaultStatusKind::Corruption,
        "Corruption: x",
        FaultSite::Read,
    );
    let health = answer(&service, reads(StorageHealthState::Failed)).await;
    assert_eq!(
        not_ready(&health, Reason::StorageFailed),
        (State::Failed, State::Failed)
    );
}

/// The holds of a snapshot, without the time left.
fn holding(wanted: &[ObservedCondition]) -> impl Fn(&ReadinessSnapshot) -> bool + '_ {
    move |snapshot| {
        let held = snapshot.evaluation.held.iter().map(|held| held.observed);
        held.eq(wanted.iter().copied())
    }
}

/// The reason and observed condition of each hold, all with time left within the hold.
fn holds(health: &WireHealthResponse) -> Vec<(Reason, Observed)> {
    for hold in &health.holds {
        assert!((1..=10_000).contains(&hold.remaining_ms), "{hold:?}");
        assert!(
            health.reasons.contains(&hold.reason),
            "{:?}",
            health.reasons
        );
    }
    assert_eq!(health.readiness, WireReadiness::NotReady);
    health
        .holds
        .iter()
        .map(|hold| (hold.reason, hold.condition_observed))
        .collect()
}

#[tokio::test(flavor = "current_thread")]
async fn a_condition_that_has_gone_is_held_and_both_transports_say_for_how_long() {
    use ObservedCondition::{Absent, Unknown};
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("health-holds").unwrap());
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    let database = Database::from_storage(storage.clone(), SchedulerConfig::default()).unwrap();
    let governor = database.governor().clone();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();

    let reserved = governor
        .try_reserve(
            MemoryOwner::Query,
            (governor.cap() / 10 * 9).saturating_sub(governor.in_use()),
        )
        .unwrap();
    storage.force_stall_signal_for_test(Some(StallSignal::Stalled));
    let active = answer(&service, |snapshot| {
        let reasons = &snapshot.evaluation.assessment.reasons;
        reasons.contains(&grax_server::readiness::Reason::Stalled)
            && reasons.contains(&grax_server::readiness::Reason::MemoryPressure)
    })
    .await;
    assert_eq!(active.holds, [], "what is seen is not held");

    drop(reserved);
    storage.force_stall_signal_for_test(None);
    let held = answer(&service, holding(&[Absent, Absent])).await;
    assert_eq!(
        holds(&held),
        [
            (Reason::Stalled, Observed::Absent),
            (Reason::MemoryPressure, Observed::Absent)
        ]
    );

    storage.force_stall_signal_for_test(Some(StallSignal::Unknown));
    let unread = answer(&service, holding(&[Unknown, Absent])).await;
    assert_eq!(
        holds(&unread),
        [
            (Reason::Stalled, Observed::Unknown),
            (Reason::MemoryPressure, Observed::Absent)
        ]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_scheduler_at_its_longest_wait_degrades_a_server_that_still_answers() {
    const HOUR: Duration = Duration::from_secs(3600);
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("health-scheduler").unwrap(),
    );
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    storage
        .create_node(
            vec![LabelId(1)],
            PropMap::from([(PropKeyId(1), Value::Int(1))]),
        )
        .unwrap();
    storage.create_index(LabelId(1), PropKeyId(1)).unwrap();
    // The backfill is due, so the first tick meets the refusal, and then waits for an hour.
    storage.refuse_next_maintenance_admission_for_test();
    let config = SchedulerConfig {
        batch_size: 4,
        poll_interval: HOUR,
        base_backoff: HOUR,
        max_backoff: HOUR,
    };
    let database = Database::from_storage(storage.clone(), config).unwrap();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();

    // `answer` also holds that the route answers with success.
    let health = answer(&service, |snapshot| {
        snapshot.evaluation.assessment.readiness == Readiness::Degraded
    })
    .await;
    assert_eq!(health.readiness, WireReadiness::Degraded);
    assert_eq!(health.reasons, [Reason::SchedulerFailing]);
}
