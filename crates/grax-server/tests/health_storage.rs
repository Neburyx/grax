//! `Health` says how the store is, alike over HTTP and gRPC, from the readiness snapshot.

mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use tower::ServiceExt as _;

use grax::{Database, SchedulerConfig};
use grax_core::MemoryOwner;
use grax_server::readiness::ReadinessSnapshot;
use grax_server::{router, ExecutionService, GrpcAdapter, GrpcConfig, ServerConfig};
use grax_storage::{Database as StorageDatabase, FaultSite, FaultStatusKind, StallSignal};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{
    decode_health_response, proto, WireHealthResponse, WireMemoryPressure as Pressure,
    WireStorageHealthState as State, WIRE_VERSION,
};

async fn http_health(service: &Arc<ExecutionService>) -> WireHealthResponse {
    let request = Request::builder()
        .method("GET")
        .uri("/health")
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

/// Waits for a snapshot that `wanted` accepts, then asks both transports while it stands. Returns
/// what both said: the state, what the poll read and the memory pressure.
async fn answer(
    service: &Arc<ExecutionService>,
    wanted: impl Fn(&ReadinessSnapshot) -> bool,
) -> (State, State, Pressure) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(Instant::now() < deadline, "{:?}", service.readiness());
        let before = service.readiness();
        if wanted(&before) {
            let http = http_health(service).await;
            let grpc = grpc_health(service).await;
            if service.readiness().generation == before.generation {
                // The age is of each answer, not of the snapshot.
                let without_age = |health: &WireHealthResponse| {
                    let mut storage = health.storage_health;
                    assert!(storage.observed_age_ms.take().is_some());
                    (storage, health.memory_pressure)
                };
                assert_eq!(without_age(&http), without_age(&grpc));
                let storage = http.storage_health;
                assert!(storage.background_errors.is_some());
                return (
                    storage.state,
                    storage.observed_state.expect("a poll has ended"),
                    http.memory_pressure,
                );
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn both_transports_report_each_state_of_the_store() {
    let authority =
        TemporaryCleanupAuthority::new(TemporaryDatabaseTarget::reserve("health-storage").unwrap());
    let storage = StorageDatabase::create(authority.path().unwrap()).unwrap();
    let database = Database::from_storage(storage.clone(), SchedulerConfig::default()).unwrap();
    let governor = database.governor().clone();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();

    let reads = |state: &'static str| {
        move |snapshot: &ReadinessSnapshot| {
            snapshot
                .last_reading
                .is_some_and(|last| format!("{:?}", last.health) == state)
        }
    };

    assert_eq!(
        answer(&service, reads("Healthy")).await,
        (State::Healthy, State::Healthy, Pressure::Clear)
    );

    // Most of the governed ceiling in one reservation.
    let held = governor
        .try_reserve(
            MemoryOwner::Query,
            (governor.cap() / 10 * 9).saturating_sub(governor.in_use()),
        )
        .unwrap();
    let pressured = |snapshot: &ReadinessSnapshot| {
        snapshot.published_pressure() == Some(grax::PressureState::Pressure)
    };
    assert_eq!(
        answer(&service, pressured).await,
        (State::Healthy, State::Healthy, Pressure::Pressured)
    );
    drop(held);

    storage.force_stall_signal_for_test(Some(StallSignal::Stalled));
    let (state, observed, _) = answer(&service, reads("Stalled")).await;
    assert_eq!((state, observed), (State::Stalled, State::Stalled));

    storage.force_stall_signal_for_test(Some(StallSignal::Unknown));
    let (state, observed, _) = answer(&service, reads("Unknown")).await;
    assert_eq!((state, observed), (State::Unknown, State::Unknown));
    storage.force_stall_signal_for_test(None);

    let _ = storage.report_status_for_test(FaultStatusKind::Io, "IO error: x", FaultSite::Flush);
    let (state, observed, _) = answer(&service, reads("WriteUnavailable")).await;
    assert_eq!(
        (state, observed),
        (State::WriteUnavailable, State::WriteUnavailable)
    );

    let _ = storage.report_status_for_test(
        FaultStatusKind::Corruption,
        "Corruption: x",
        FaultSite::Read,
    );
    let (state, observed, _) = answer(&service, reads("Failed")).await;
    assert_eq!((state, observed), (State::Failed, State::Failed));
}
