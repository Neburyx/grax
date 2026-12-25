//! `Health` says what build answers it, alike over HTTP and gRPC.

mod support;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use tower::ServiceExt as _;

use grax::Database;
use grax_server::{router, ExecutionService, GrpcAdapter, GrpcConfig, ServerConfig};
use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
use grax_wire::{decode_health_response, proto, WIRE_VERSION};

#[tokio::test(flavor = "current_thread")]
async fn both_transports_report_the_same_build() {
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("health-identity").unwrap(),
    );
    let database = Database::create(authority.path().unwrap()).unwrap();
    let service = ExecutionService::start(database, ServerConfig::default()).unwrap();

    let request = Request::builder()
        .header("host", "localhost")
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
    let http = decode_health_response(&bytes).expect("decode the HTTP health body");

    let adapter = GrpcAdapter::new(service.clone(), GrpcConfig::default());
    let admin = proto::AdminRequest {
        format_version: WIRE_VERSION.0,
    };
    let outcome = support::grpc::call_message(adapter, "Health", &admin).await;
    assert_eq!(outcome.status, tonic::Code::Ok);
    let grpc = proto::proto_health_to_wire(&outcome.decode_one::<proto::HealthResponse>())
        .expect("decode the gRPC health message");

    assert_eq!(http.storage_engine, grpc.storage_engine);
    assert_eq!(http.schema_version, grpc.schema_version);
    assert_eq!(http.build_version, grpc.build_version);
    assert_eq!(http.storage_engine, "rocksdb");
    assert_eq!(http.schema_version, grax_storage::tables::SCHEMA_VERSION);
    assert_eq!(http.build_version, env!("CARGO_PKG_VERSION"));
}
