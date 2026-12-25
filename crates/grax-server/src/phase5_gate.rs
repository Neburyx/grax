//! Phase 5 Slice 11b deterministic acceptance proofs for the single dedicated blocking writer lane.
//!
//! These live as a crate-root library module (compiled only under `cfg(test)`) so their nextest paths
//! are `phase5_gate::…` (selected by `test(/phase5_/)`) AND they can reach the writer's `#[cfg(test)]`
//! latch/fault hooks ([`crate::writer::WriterHook`]/[`crate::writer::Latch`]) — an external integration
//! test cannot see library `#[cfg(test)]` state. They exercise the crate-private [`WriterLane`] directly
//! (bypassing [`ExecutionService`](crate::ExecutionService), whose public, hook-free path is proven in
//! `tests/phase5_gate.rs`), so a test can hold a job at a deterministic point and observe the lane state.
//!
//! Everything is deterministic — a real latch/barrier or an observed state, never a `sleep`. The only
//! bounded waits are `wait_until` (a yielding busy-wait whose *condition* is the proof of progress, the
//! 10s deadline only turning a regression into a failure rather than a hang) and two short spins that
//! bring a genuine wall-clock [`Deadline`] to expiry (a deadline cannot be forced to expire at an exact
//! pipeline position without either a spin or a sleep; the spin is bounded by the chosen deadline).

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use axum::body::{to_bytes, Body};
use axum::http::{header, Request as HttpRequest, StatusCode};
use grax::{ActiveServiceGuard, Database, Error as GraxError};
use grax_core::{
    CancellationToken, Deadline, ErrorCode, MemoryOwner, ResourceLimit, StatementOutcome, Value,
};
use grax_query::{parse_statement, ExecError};
use grax_storage::Catalog as _;
use grax_storage::StorageError;
use grax_testkit::{
    OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryConstructionError,
    TemporaryDatabaseTarget,
};
use grax_wire::{
    decode_health_response, from_json, proto, to_json, WireCell, WireErrorCode, WireErrorResponse,
    WireExecutionMode, WireFramingPreference, WireHealthResponse, WireQueryHandle, WireRequest,
    WireResponse, WireTerminalBody, WireTerminalEnvelope, MIN_RESPONSE_BYTES, WIRE_VERSION,
};
use prost::Message as _;
use tokio_stream::StreamExt as _;
use tonic::Request as GrpcRequest;
use tower::ServiceExt as _;

use crate::capabilities::{
    CapabilityFact, CapabilitySnapshot, CapabilitySnapshotFailureCode, CapabilitySnapshotState,
    MAX_HEALTH_RESPONSE_ENCODED_BYTES,
};
use crate::lifecycle::ShutdownResult;
use crate::query_registry::{
    QueryEntryState, QueryHandle, QueryOwner, QueryRegistry, QueryTerminalClaimResult,
    QueryTerminalOutcome,
};
use crate::querylog_capture::{
    CapturedEvent, TARGET_ACCESS, TARGET_KEY, TARGET_QUERYLOG, TARGET_WRITE_OUTCOME,
};
use crate::read_executor::phase5_tests::{
    fifo_admission_reserves_memory_in_order, memory_refusal_rolls_back_with_worker_available,
    permit_cap_never_exceeded, queued_read_opens_no_snapshot, quiesced_scheduler_config,
    wait_for_scheduler_idle,
};
use crate::read_executor::{AdminFault, CapLatch, ServerReadError, TestHook};
use crate::service::{ExecutionControl, QueryMode, ServerAdminError};
use crate::stall_guard::Progress;
use crate::writer::{Latch, Q19PlainArbitrationEvent, ServerWriteError, WriterHook, WriterLane};
use crate::{
    http_status_for, router, ExecutionService, Grax, GrpcAdapter, GrpcConfig, ServerConfig,
    ServerQueryError,
};

// ---- Slice 10 acceptance-name compatibility wrappers (22a) ----------------------------------------
//
// Each wrapper below delegates to the same landed `read_executor::phase5_tests` scenario its detailed
// companion test already proves, so the exact Phase 5 acceptance name and its finer-grained test both
// credit ONE behavioral implementation — never a second, duplicate concurrency scenario.

/// 22a-s1: the exact `phase5_gate::spawn_blocking_reads_never_exceed_permit_cap` acceptance name,
/// over the same `N > CAP` concurrency proof as
/// `read_executor::phase5_tests::spawn_blocking_reads_never_exceed_permit_cap`.
#[tokio::test]
async fn spawn_blocking_reads_never_exceed_permit_cap() {
    permit_cap_never_exceeded().await;
}

/// 22a-s3: the exact `phase5_gate::read_admission_is_fifo_and_memory_reserved` acceptance name,
/// over the same FIFO permit-order and admission-time reservation proof as
/// `read_executor::phase5_tests::read_admission_is_fifo_and_memory_reserved`.
#[tokio::test]
async fn read_admission_is_fifo_and_memory_reserved() {
    fifo_admission_reserves_memory_in_order().await;
}

/// 22a-s4: the exact `phase5_gate::memory_admission_busy_with_worker_available` acceptance name,
/// over the same memory-governed refusal/rollback proof as
/// `read_executor::phase5_tests::admission_reservation_refusals_are_typed_and_roll_back`.
#[tokio::test]
async fn memory_admission_busy_with_worker_available() {
    memory_refusal_rolls_back_with_worker_available().await;
}

/// 22a-s5: the exact `phase5_gate::queued_read_holds_no_snapshot_lease` acceptance name, over the
/// same permit-saturation and snapshot-after-admission proof as
/// `read_executor::phase5_tests::queued_read_holds_no_snapshot_lease`.
#[tokio::test]
async fn queued_read_holds_no_snapshot_lease() {
    queued_read_opens_no_snapshot().await;
}

/// S3a-d Stories 1–2: a rejected candidate is reduced to a content-free immutable state, and that
/// diagnostic state does not affect the service's independent query execution authority.
#[tokio::test]
async fn capability_snapshot_failure_does_not_disable_query_execution() {
    const SENTINEL: &str = "SENSITIVE::MATCH (n) password=do-not-retain";
    let state = CapabilitySnapshot::from_facts(&[CapabilityFact {
        id: "invalid/id",
        metadata: &[("sentinel", SENTINEL)],
    }]);
    assert_eq!(
        state,
        CapabilitySnapshotState::Failed(CapabilitySnapshotFailureCode::InvalidIdentifier)
    );
    assert!(!format!("{state:?}").contains(SENTINEL));

    let path = tmp_path("capability-snapshot-failure-query");
    let _guard = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let service = ExecutionService::start_with_test_capability_snapshot_state(
        db.clone(),
        ServerConfig::default(),
        Arc::new(state),
    )
    .expect("capability failure does not refuse service startup");
    assert_eq!(
        service.capability_snapshot_state().as_ref(),
        &CapabilitySnapshotState::Failed(CapabilitySnapshotFailureCode::InvalidIdentifier)
    );

    let mut lane = None;
    service
        .execute_query(
            QueryMode::Write,
            "CREATE (:CapabilityFailureDoesNotDisableQueries)".to_owned(),
            no_params(),
            None,
            &mut lane,
        )
        .await
        .expect("query execution remains usable");
    assert_eq!(lane, Some("write"));
}

/// S3a-d Stories 3–5 plus Phase 6b Slice 4c: ordinary adapters retain pointer-identical service
/// ownership and publish the exact same complete immutable producer-derived advertisement through
/// both live health handlers.
#[tokio::test]
async fn live_capability_health_is_shared_ordered_v2_and_http_generic_cap_exempt() {
    let path = tmp_path("live-capability-health-parity");
    let _guard = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let service =
        ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
    let http_adapter = crate::HttpAdapter::new(
        Arc::clone(&service),
        MIN_RESPONSE_BYTES,
        crate::http::DEFAULT_MAX_REQUEST_BYTES,
    );
    let grpc_adapter = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default());
    assert!(Arc::ptr_eq(http_adapter.execution_service(), &service));
    assert!(Arc::ptr_eq(grpc_adapter.execution_service(), &service));

    let http_response = http_adapter
        .into_router()
        .oneshot(
            HttpRequest::builder()
                .header("host", "localhost")
                .method("GET")
                .uri("/health")
                .body(Body::empty())
                .expect("build health request"),
        )
        .await
        .expect("HTTP health responds");
    assert_eq!(http_response.status(), StatusCode::OK);
    let http_bytes = to_bytes(http_response.into_body(), MAX_HEALTH_RESPONSE_ENCODED_BYTES)
        .await
        .expect("collect bounded HTTP health");
    assert!(
        http_bytes.len() > MIN_RESPONSE_BYTES,
        "the successful health body must genuinely exceed the unrelated generic cap"
    );
    let http_health = decode_health_response(&http_bytes).expect("decode HTTP health");

    let grpc_health = grpc_adapter
        .health(GrpcRequest::new(proto::AdminRequest {
            format_version: WIRE_VERSION.0,
        }))
        .await
        .expect("gRPC health succeeds")
        .into_inner();
    assert!(proto::message_encoded_len(&grpc_health) <= MAX_HEALTH_RESPONSE_ENCODED_BYTES);
    let grpc_health = proto::proto_health_to_wire(&grpc_health).expect("decode gRPC health");
    // The store is polled beside this, and each answer computes its own age of the reading, so what
    // comes from the readiness snapshot is not compared here.
    let grpc_health = WireHealthResponse {
        storage_health: http_health.storage_health,
        memory_pressure: http_health.memory_pressure,
        readiness: http_health.readiness,
        reasons: http_health.reasons.clone(),
        generation: http_health.generation,
        holds: http_health.holds.clone(),
        ..grpc_health
    };
    assert_eq!(http_health, grpc_health);
    assert_eq!(http_health.capabilities.format_version, WIRE_VERSION);
    assert_eq!(
        &http_health.capabilities,
        crate::capabilities::production_capability_snapshot_state()
            .advertisement()
            .expect("valid production capability snapshot")
    );
}

/// S3a-d Stories 4–5: an invalid snapshot crosses neither transport. Both handlers expose only the
/// same stable Grax code through their normal correlated sanitized failure representations.
#[tokio::test]
async fn health_capability_failure_is_sanitized_correlated_and_transport_consistent() {
    const SENTINEL: &str = "SENSITIVE::capability payload must never cross health";
    let state = CapabilitySnapshot::from_facts(&[CapabilityFact {
        id: "invalid/id",
        metadata: &[("secret", SENTINEL)],
    }]);
    let path = tmp_path("health-capability-failure");
    let _guard = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let service = ExecutionService::start_with_test_capability_snapshot_state(
        db.clone(),
        ServerConfig::default(),
        Arc::new(state),
    )
    .expect("start service with content-free failed state");

    let http_response = crate::HttpAdapter::new(
        Arc::clone(&service),
        MIN_RESPONSE_BYTES,
        crate::http::DEFAULT_MAX_REQUEST_BYTES,
    )
    .into_router()
    .oneshot(
        HttpRequest::builder()
            .header("host", "localhost")
            .method("GET")
            .uri("/health")
            .body(Body::empty())
            .expect("build health request"),
    )
    .await
    .expect("HTTP health responds");
    assert_eq!(http_response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(http_response.headers().contains_key("x-request-id"));
    let body = to_bytes(http_response.into_body(), MIN_RESPONSE_BYTES)
        .await
        .expect("collect bounded error body");
    let http_error: WireErrorResponse =
        from_json(std::str::from_utf8(&body).expect("error JSON is UTF-8"))
            .expect("decode HTTP error");
    assert_eq!(http_error.code, WireErrorCode::InternalError);
    let body_text = std::str::from_utf8(&body).expect("error JSON is UTF-8");
    assert!(!body_text.contains(SENTINEL));
    assert!(!body_text.contains("invalid capability identifier"));

    let status = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default())
        .health(GrpcRequest::new(proto::AdminRequest {
            format_version: WIRE_VERSION.0,
        }))
        .await
        .expect_err("gRPC health fails closed");
    assert_eq!(status.code(), tonic::Code::Internal);
    assert!(status.metadata().contains_key("x-request-id"));
    let detail = proto::ErrorDetail::decode(status.details()).expect("decode gRPC error detail");
    let detail_code = proto::ErrorCode::try_from(detail.code).expect("known error code");
    assert_eq!(
        proto::proto_error_code_to_wire(detail_code).expect("lossless code"),
        http_error.code
    );
    assert!(!status.message().contains(SENTINEL));
    assert!(!status.message().contains("invalid capability identifier"));

    let mut lane = None;
    service
        .execute_query(
            QueryMode::Write,
            "CREATE (:HealthFailureDoesNotDisableQueries)".to_owned(),
            no_params(),
            None,
            &mut lane,
        )
        .await
        .expect("query remains usable after both failed health probes");
    assert_eq!(lane, Some("write"));
}

/// The size-specific content-free snapshot failure retains its distinct stable classification on
/// both live transports and never emits its internal construction diagnostic.
#[tokio::test]
async fn health_capability_encoded_overflow_is_bounded_and_transport_consistent() {
    let path = tmp_path("health-capability-encoded-overflow");
    let _guard = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let service = ExecutionService::start_with_test_capability_snapshot_state(
        db.clone(),
        ServerConfig::default(),
        Arc::new(CapabilitySnapshotState::Failed(
            CapabilitySnapshotFailureCode::EncodedBytesExceeded,
        )),
    )
    .expect("start service with content-free overflow state");

    let http_response = crate::HttpAdapter::new(
        Arc::clone(&service),
        MIN_RESPONSE_BYTES,
        crate::http::DEFAULT_MAX_REQUEST_BYTES,
    )
    .into_router()
    .oneshot(
        HttpRequest::builder()
            .header("host", "localhost")
            .method("GET")
            .uri("/health")
            .body(Body::empty())
            .expect("build health request"),
    )
    .await
    .expect("HTTP health responds");
    assert_eq!(
        http_response.status(),
        http_status_for(ErrorCode::ResponseBufferOverflow)
    );
    assert!(http_response.headers().contains_key("x-request-id"));
    let body = to_bytes(http_response.into_body(), MIN_RESPONSE_BYTES)
        .await
        .expect("overflow error stays beneath the fixed error ceiling");
    assert!(body.len() <= MIN_RESPONSE_BYTES);
    let body_text = std::str::from_utf8(&body).expect("error JSON is UTF-8");
    let http_error: WireErrorResponse = from_json(body_text).expect("decode HTTP error");
    assert_eq!(http_error.code, WireErrorCode::ResponseBufferOverflow);
    assert!(!body_text.contains("capability encoded bytes exceeded"));

    let status = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default())
        .health(GrpcRequest::new(proto::AdminRequest {
            format_version: WIRE_VERSION.0,
        }))
        .await
        .expect_err("gRPC health reports the same overflow");
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert!(status.metadata().contains_key("x-request-id"));
    let detail = proto::ErrorDetail::decode(status.details()).expect("decode gRPC error detail");
    let detail_code = proto::ErrorCode::try_from(detail.code).expect("known error code");
    assert_eq!(
        proto::proto_error_code_to_wire(detail_code).expect("lossless code"),
        http_error.code
    );
    assert!(!status
        .message()
        .contains("capability encoded bytes exceeded"));
}

// ---- fixtures ------------------------------------------------------------------------------------

struct TemporaryPath {
    path: std::path::PathBuf,
    cleanup: TemporaryCleanupAuthority,
}

impl Clone for TemporaryPath {
    fn clone(&self) -> Self {
        Self {
            path: self.path.clone(),
            cleanup: self.cleanup.clone(),
        }
    }
}

impl std::ops::Deref for TemporaryPath {
    type Target = std::path::Path;

    fn deref(&self) -> &Self::Target {
        &self.path
    }
}

impl AsRef<std::path::Path> for TemporaryPath {
    fn as_ref(&self) -> &std::path::Path {
        &self.path
    }
}

/// A panic-safe checked-cleanup guard, declared BEFORE every database owner and dependent handle.
struct TempPath(TemporaryPath);
impl Drop for TempPath {
    fn drop(&mut self) {
        let result = self.0.cleanup.checked_cleanup();
        if !std::thread::panicking() {
            result.expect("clean up temporary database");
        }
    }
}

fn tmp_path(tag: &str) -> TemporaryPath {
    let cleanup = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve(&format!("phase5-gate-{tag}"))
            .expect("reserve temporary database"),
    );
    let path = cleanup.path().expect("reserved path remains available");
    TemporaryPath { path, cleanup }
}

struct TemporaryDatabase<H>(OwnedTemporaryDatabase<H>);

impl<H> TemporaryDatabase<H> {
    fn create<E>(
        path: &TemporaryPath,
        constructor: impl FnOnce(&std::path::Path) -> Result<H, E>,
    ) -> Result<Self, TemporaryConstructionError<E>> {
        OwnedTemporaryDatabase::create(&path.cleanup, constructor).map(Self)
    }
}

impl<H> std::ops::Deref for TemporaryDatabase<H> {
    type Target = H;

    fn deref(&self) -> &Self::Target {
        self.0.handle()
    }
}

/// Opens a read-executor hold before service teardown if a test assertion panics. It is declared
/// after the service in its users so reverse drop order releases the blocked producer first.
struct OpenCapLatchOnDrop(Arc<CapLatch>);

impl Drop for OpenCapLatchOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

/// A share of `db`'s serving claim, for constructing a test writer lane.
fn claim(db: &Database) -> Arc<ActiveServiceGuard> {
    Arc::new(db.try_claim_service(0).expect("claim the serving slot"))
}

/// An empty parameter map.
fn no_params() -> HashMap<String, Value> {
    HashMap::new()
}

/// A `ServerConfig` with the given writer-lane submission-queue depth; other fields default.
fn cfg(max_write_queue_depth: usize) -> ServerConfig {
    ServerConfig {
        max_write_queue_depth,
        ..ServerConfig::default()
    }
}

/// Poll a future exactly once with a no-op waker.
fn poll_once<F: Future + Unpin>(fut: &mut F) -> Poll<F::Output> {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    // Unconstrained: with the task's cooperative budget used up, a budgeted wait can report
    // pending without completing, and the no-op waker never polls it again.
    Pin::new(&mut tokio::task::coop::unconstrained(fut)).poll(&mut cx)
}

/// [`wait_until`] that lets the runtime run meanwhile, for what one of its own tasks has to do.
async fn wait_until_running(mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    cond()
}

/// A yielding busy-wait with a generous deadlock failsafe. A passing test satisfies `cond` within
/// milliseconds, so the *condition* is the proof of progress, never elapsed time; the deadline only
/// prevents a hung test (a regression) from blocking CI forever.
fn wait_until(mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        std::thread::yield_now();
    }
    cond()
}

/// The committed node count on a fresh snapshot of `db` (equivalent, for durability, to what a reopen
/// would observe).
fn node_count(db: &Database) -> u64 {
    db.storage().node_count().expect("node count")
}

/// Build the JSON-framed wire request used by the Slice 16b in-crate router tests.
fn wire_request(
    statement: impl Into<String>,
    params: BTreeMap<String, WireCell>,
    mode: WireExecutionMode,
) -> WireRequest {
    WireRequest {
        query_handle: next_query_handle(),
        requested_deadline: None,
        statement: statement.into(),
        params,
        mode,
        framing: WireFramingPreference::Json,
        format_version: WIRE_VERSION,
    }
}

fn next_query_handle() -> grax_wire::WireQueryHandle {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let mut bytes = [0; 16];
    bytes[8..].copy_from_slice(
        &NEXT
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            .to_be_bytes(),
    );
    grax_wire::WireQueryHandle::from_bytes(bytes)
}

/// POST one request through the real in-process router and return its status plus raw body bytes.
async fn post_query(app: axum::Router, request: &WireRequest) -> (StatusCode, Vec<u8>) {
    let body = to_json(request).expect("encode wire request");
    let request = HttpRequest::builder()
        .header("host", "localhost")
        .method("POST")
        .uri("/query")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .expect("build HTTP request");
    let response = app.oneshot(request).await.expect("router responds");
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("collect response body");
    (status, body.to_vec())
}

/// The finished answer is charged before it is sent. One that does not fit the memory ceiling fails
/// the read: a terminal object under the status of its code, which is also the recorded outcome.
#[tokio::test]
async fn a_buffered_answer_with_no_room_to_be_held_is_refused() {
    // Many small rows: no batch of them is large, their answer is.
    const ROWS: u64 = 16_384;
    // Room for the read and its batches, not for the whole answer beside them.
    const FREE: usize = 6 << 20;
    let path = tmp_path("unheld-answer");
    let _guard = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    seed_people(&db, ROWS);
    let config = ServerConfig {
        max_read_concurrency: 1,
        max_inflight_reads: 1,
        batch_channel_capacity: 1,
        min_per_query_budget: 1 << 20,
        ..ServerConfig::default()
    };
    let service = ExecutionService::start(db.clone(), config).expect("start");
    let governor = db.governor();
    let rest = governor.cap() - governor.in_use() - FREE;
    let held = governor
        .try_reserve(MemoryOwner::Logging, rest)
        .expect("fill the governor");
    let before = governor.in_use();

    let statement = format!("MATCH (p:Person) RETURN '{}' AS s", "x".repeat(512));
    // Streamed, the same rows are read in the same room: only holding them all at once needs more.
    let streamed = WireRequest {
        framing: WireFramingPreference::Ndjson,
        ..wire_request(&statement, BTreeMap::new(), WireExecutionMode::Read)
    };
    let (status, body) = post_query(router(service.clone(), 64 << 20), &streamed).await;
    assert_eq!(status, StatusCode::OK);
    let last = std::str::from_utf8(&body)
        .expect("UTF-8")
        .lines()
        .last()
        .expect("a terminal record");
    assert!(last.contains(r#""kind":"clean""#), "got {last}");
    assert!(
        wait_until(|| governor.in_use() == before),
        "the streamed read is still charged"
    );

    let request = wire_request(&statement, BTreeMap::new(), WireExecutionMode::Read);
    let handle = QueryHandle::from_wire(request.query_handle.clone());
    let (status, body) = post_query(router(service.clone(), 64 << 20), &request).await;

    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let envelope: WireTerminalEnvelope =
        from_json(std::str::from_utf8(&body).expect("UTF-8")).expect("a terminal object");
    assert!(
        matches!(
            envelope.body,
            WireTerminalBody::Error {
                code: WireErrorCode::ResourceLimit,
                ..
            }
        ),
        "got {:?}",
        envelope.body
    );
    assert_eq!(
        service.query_terminal_for_test(&handle),
        Some(QueryTerminalOutcome::Error(ErrorCode::ResourceLimit))
    );
    assert!(
        wait_until(|| governor.in_use() == before),
        "the refused read is still charged"
    );
    let followup = service
        .execute_read(
            "MATCH (p:Person) RETURN p LIMIT 1".to_owned(),
            HashMap::new(),
        )
        .await;
    assert!(followup.is_ok(), "the refused read kept its in-flight slot");

    drop(followup);
    // A dropped read lets go of the database on its own thread; the path is removed after that.
    assert!(
        wait_until(|| service.active_reads() == 0),
        "a read is still running"
    );
    drop(held);
    drop(service);
}

/// Locate exactly one definitive writer-outcome event by its raw request id.
fn write_outcome_for_request(events: &[CapturedEvent], request_id: &str) -> CapturedEvent {
    let matching: Vec<_> = events
        .iter()
        .filter(|event| {
            event
                .get(TARGET_KEY)
                .is_some_and(|target| target == TARGET_WRITE_OUTCOME)
                && event.get("request_id").is_some_and(|id| id == request_id)
        })
        .cloned()
        .collect();
    assert_eq!(
        matching.len(),
        1,
        "expected exactly one write-outcome event for request {request_id:?}: {matching:?}"
    );
    matching.into_iter().next().unwrap()
}

/// Assert that neither a captured field name nor value contains the supplied sensitive sentinel.
fn assert_captured_no_sentinel(events: &[CapturedEvent], sentinel: &str) {
    for event in events {
        for (field, value) in event {
            assert!(
                !field.contains(sentinel) && !value.contains(sentinel),
                "captured field {field}={value:?} leaked sentinel {sentinel:?}: {event:?}"
            );
        }
    }
}

/// Locate the one query-log event containing `marker` in its normalized statement.
fn marker_querylog(events: &[CapturedEvent], marker: &str) -> CapturedEvent {
    let matching: Vec<_> = events
        .iter()
        .filter(|event| {
            event.get(TARGET_KEY).is_some_and(|v| v == TARGET_QUERYLOG)
                && event
                    .get("normalized_statement")
                    .is_some_and(|v| v.contains(marker))
        })
        .cloned()
        .collect();
    assert_eq!(
        matching.len(),
        1,
        "expected exactly one marker query-log event for {marker}: {matching:?}"
    );
    matching.into_iter().next().unwrap()
}

/// Assert one sanitized wire failure and return every captured event correlated to its query-log id.
fn assert_sanitized_failure(
    status: StatusCode,
    body: &[u8],
    expected_code: ErrorCode,
    sentinel: &str,
    marker: &str,
    captured: &[CapturedEvent],
) -> Vec<CapturedEvent> {
    assert_eq!(status, http_status_for(expected_code));
    assert!(
        !body
            .windows(sentinel.len())
            .any(|window| window == sentinel.as_bytes()),
        "HTTP response leaked sentinel {sentinel:?}: {}",
        String::from_utf8_lossy(body)
    );
    let envelope: WireTerminalEnvelope =
        from_json(std::str::from_utf8(body).expect("error body is UTF-8 JSON")).expect(
            "decode wire terminal envelope (S3a-c Story 15: every current caller is an \
                     admitted failure)",
        );
    match envelope.body {
        WireTerminalBody::Error { message, .. } => {
            assert_eq!(message, expected_code.public_message());
        }
        other => panic!("expected an Error terminal body, got {other:?}"),
    }

    let querylog = marker_querylog(captured, marker);
    let request_id = querylog
        .get("request_id")
        .expect("query-log carries request_id");
    assert!(!request_id.is_empty(), "router request_id is non-empty");
    let correlated: Vec<_> = captured
        .iter()
        .filter(|event| event.get("request_id") == Some(request_id))
        .cloned()
        .collect();
    assert!(
        correlated
            .iter()
            .any(|event| event.get(TARGET_KEY).is_some_and(|v| v == TARGET_ACCESS)),
        "the failure has a correlated access event: {correlated:?}"
    );
    assert_captured_no_sentinel(&correlated, sentinel);
    correlated
}

// ---- writer_lane_serialization -------------------------------------------------------------------

/// Writes are processed strictly serially (one dedicated thread) and in FIFO submission order: while a
/// parked job holds the lane, later-submitted jobs are enqueued but do NOT start (`active_writes()`
/// stays 1 and the start-order log stays at just the parked job); on release they run in submission
/// order and the parked-concurrency peak is exactly 1.
#[tokio::test]
async fn writer_lane_serialization() {
    let path = tmp_path("serial");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let (atx, arx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(atx));
    let start_log = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        start_log: Some(Arc::clone(&start_log)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(8), claim(&db), hook).expect("build lane");

    // Submit A; it is dequeued, counter +1, logged, then parks at the entry latch.
    let mut a = Box::pin(lane.execute_write(
        "CREATE (:A)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(
        poll_once(&mut a).is_pending(),
        "A enqueued, awaiting terminal"
    );
    arx.recv()
        .expect("A entered the writer and parked at the entry latch");
    assert_eq!(
        lane.active_writes(),
        1,
        "exactly one write active while A is parked"
    );
    assert_eq!(*start_log.lock().unwrap(), vec!["CREATE (:A)".to_string()]);

    // Submit B and C: each enqueues but CANNOT start while A holds the single writer thread.
    let mut b = Box::pin(lane.execute_write(
        "CREATE (:B)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut b).is_pending(), "B enqueued");
    let mut c = Box::pin(lane.execute_write(
        "CREATE (:C)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut c).is_pending(), "C enqueued");
    assert_eq!(
        lane.active_writes(),
        1,
        "B and C are queued (not started) — still exactly one active while A is parked"
    );
    assert_eq!(
        *start_log.lock().unwrap(),
        vec!["CREATE (:A)".to_string()],
        "neither B nor C started while A held the lane (serial processing)"
    );

    // Release: A finishes, then B, then C — serially, in FIFO order.
    entry.open();
    let ra = a.await.expect("A terminal");
    let rb = b.await.expect("B terminal");
    let rc = c.await.expect("C terminal");
    for r in [&ra, &rb, &rc] {
        assert!(
            matches!(r, StatementOutcome::Write { .. }),
            "each write committed: {r:?}"
        );
    }
    assert_eq!(
        *start_log.lock().unwrap(),
        vec![
            "CREATE (:A)".to_string(),
            "CREATE (:B)".to_string(),
            "CREATE (:C)".to_string(),
        ],
        "writes start in submission (FIFO) order"
    );
    assert_eq!(entry.peak(), 1, "at most one write was ever in flight");
    assert_eq!(
        lane.active_writes(),
        0,
        "the lane is idle after all writes finish"
    );
    assert_eq!(node_count(&db), 3, "all three CREATEs committed");
}

// ---- writer_submission_queue_is_bounded_fifo -----------------------------------------------------

/// One sentinel job holds the writer at the entry latch (emptying the queue); then EXACTLY
/// `max_write_queue_depth` further jobs enqueue sequentially, the next returns typed `WriteQueueFull`
/// (code `Busy`), and on release the sentinel + all queued jobs run in FIFO order.
#[tokio::test]
async fn writer_submission_queue_is_bounded_fifo() {
    const CAP: usize = 2;
    let path = tmp_path("bounded");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let (atx, arx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(atx));
    let start_log = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        start_log: Some(Arc::clone(&start_log)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(CAP), claim(&db), hook).expect("build lane");

    // A separate sentinel job holds the writer at the entry latch. It is DEQUEUED, so the bounded
    // submission buffer (capacity CAP) is now empty.
    let mut sentinel = Box::pin(lane.execute_write(
        "CREATE (:S)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut sentinel).is_pending());
    arx.recv().expect("the sentinel parked at the entry latch");
    assert_eq!(lane.active_writes(), 1);

    // Enqueue EXACTLY CAP more jobs sequentially — each `try_send` fits the buffered queue (the writer
    // is parked, so it dequeues none of them).
    let mut queued = Vec::new();
    for i in 0..CAP {
        let mut fut = Box::pin(lane.execute_write(
            format!("CREATE (:Q{i})"),
            no_params(),
            CancellationToken::new(),
            None,
        ));
        assert!(
            poll_once(&mut fut).is_pending(),
            "Q{i} enqueued into the bounded buffer"
        );
        queued.push(fut);
    }

    // The (CAP+1)th submission finds the queue full → typed `WriteQueueFull` (returned immediately,
    // synchronously, before any await park).
    let full = lane
        .execute_write(
            "CREATE (:Overflow)".into(),
            no_params(),
            CancellationToken::new(),
            None,
        )
        .await
        .expect_err("the full submission queue rejects the next write");
    assert!(
        matches!(full, ServerWriteError::WriteQueueFull),
        "got {full:?}"
    );
    assert_eq!(full.code(), ErrorCode::Busy);

    // Release: the sentinel finishes, then the CAP queued jobs run in FIFO order.
    entry.open();
    let sr = sentinel.await.expect("sentinel terminal");
    assert!(matches!(sr, StatementOutcome::Write { .. }));
    for fut in queued {
        assert!(matches!(
            fut.await.expect("queued terminal"),
            StatementOutcome::Write { .. }
        ));
    }

    let mut expected = vec!["CREATE (:S)".to_string()];
    for i in 0..CAP {
        expected.push(format!("CREATE (:Q{i})"));
    }
    assert_eq!(
        *start_log.lock().unwrap(),
        expected,
        "FIFO: the sentinel then Q0..Q(CAP-1); the overflow never enqueued"
    );
    assert_eq!(lane.active_writes(), 0);
    assert_eq!(
        node_count(&db),
        1 + CAP as u64,
        "sentinel + CAP queued writes all committed; the rejected overflow mutated nothing"
    );
}

// ---- precommit_timeout_rolls_back_and_never_applies (+ the write_timeout alias helper) ------------

/// Deterministic, scheduling-safe proof that a deadline tripping during pre-commit execution rolls the
/// write back with a DRIVE-origin `DeadlineExceeded` (never entering the commit) and never applies the
/// mutation. Reused by both `precommit_timeout_rolls_back_and_never_applies` and `write_timeout`.
async fn precommit_rollback_scenario() {
    let path = tmp_path("precommit");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let baseline = node_count(&db);

    let (atx, arx) = std::sync::mpsc::channel::<()>();
    let pre_drive = Arc::new(Latch::new(atx));
    let hook = WriterHook {
        pre_drive_latch: Some(Arc::clone(&pre_drive)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(8), claim(&db), hook).expect("build lane");

    // Scheduling-safe progressive-deadline protocol: race the post-gate pre-drive
    // latch arrival against the terminal. If the terminal arrives first, the deadline was too small to
    // reach the gate (a gate-origin timeout) — retry with a larger deadline. Once the latch arrival
    // fires, the gate has been passed and the thread is parked pre-drive; spin the (still-live) deadline
    // to expiry, then release → the drive's first `into_batch` check aborts (before the write breaker is
    // even entered) with a DRIVE-origin timeout.
    let mut d = Duration::from_millis(50);
    let mut proven = false;
    for _attempt in 0..8u32 {
        // Re-arm (close) the reusable latch BEFORE each submission, while no job is parked (the previous
        // attempt has reached a terminal). This is a no-op on the first attempt and on gate-origin retries
        // (the latch was never opened — the writer failed before reaching it), but it keeps the
        // arrival→park→(test acts)→`open()` ordering deterministic on EVERY attempt: no attempt can find
        // the gate pre-opened.
        pre_drive.rearm();
        let deadline = Deadline::after(d);
        let mut fut = Box::pin(lane.execute_write(
            "CREATE (:Timed)".into(),
            no_params(),
            CancellationToken::new(),
            Some(deadline),
        ));
        let mut parked = false;
        let mut early: Option<Result<StatementOutcome, ServerWriteError>> = None;
        wait_until(|| {
            if arx.try_recv().is_ok() {
                parked = true;
                return true;
            }
            match poll_once(&mut fut) {
                Poll::Ready(r) => {
                    early = Some(r);
                    true
                }
                Poll::Pending => false,
            }
        });

        if parked {
            // Gate passed; the thread is parked pre-drive with a still-live deadline. Spin it to expiry
            // (bounded by `d`), then release: the drive's first check sees an already-expired deadline.
            while !deadline.is_expired() {
                std::hint::spin_loop();
            }
            pre_drive.open();
            let terminal = fut.await;
            let err = terminal.expect_err("an expired deadline aborts the drive");
            assert_eq!(
                err.code(),
                ErrorCode::DeadlineExceeded,
                "a deadline abort classifies as DeadlineExceeded"
            );
            // DRIVE-origin: nested `Query(Exec(Traverse(..)))`, NOT the flat gate/commit-origin variant.
            // This distinguishes a drive abort (commit never entered) from a commit-precheck rejection —
            // an unchanged commit state alone is insufficient (the commit precheck also rejects without
            // advancing it).
            match &err {
                ServerWriteError::Query(GraxError::Exec(ExecError::Traverse(_))) => {}
                other => {
                    panic!(
                        "expected a drive-origin (nested Traverse) DeadlineExceeded, got {other:?}"
                    )
                }
            }
            proven = true;
            break;
        }

        // A gate-origin timeout (deadline too small to reach the gate): the write still applied nothing.
        // Retry with a larger deadline.
        let e = early
            .expect("a terminal resolved")
            .expect_err("the too-small deadline still fails");
        assert_eq!(e.code(), ErrorCode::DeadlineExceeded);
        assert_eq!(
            node_count(&db),
            baseline,
            "the gate-origin-timeout attempt mutated nothing"
        );
        d *= 2;
    }
    assert!(
        proven,
        "never observed the write parked pre-drive with a live deadline (after retries)"
    );

    // The mutation NEVER applied (a fresh snapshot equals the committed/reopen state), and the lane is
    // idle again.
    assert_eq!(
        node_count(&db),
        baseline,
        "the precommit-aborted write mutated nothing"
    );
    assert!(
        wait_until(|| lane.active_writes() == 0),
        "the writer is idle again"
    );

    // A genuine reopen confirms nothing was persisted.
    drop(lane);
    drop(db);
    let reopened =
        TemporaryDatabase::create(&path, |path| Database::open(path)).expect("reopen the database");
    assert_eq!(
        node_count(&reopened),
        baseline,
        "reopen shows the precommit-aborted mutation was never applied"
    );
}

/// A precommit deadline tripping during the drive rolls the write back (drive-origin `DeadlineExceeded`)
/// and never applies it — commit is never entered, a reopen is unchanged, and the lane goes idle.
#[tokio::test]
async fn precommit_timeout_rolls_back_and_never_applies() {
    precommit_rollback_scenario().await;
}

async fn owner_cancel_precommit_scenario() {
    struct OpenLatchOnDrop(Arc<Latch>);
    impl Drop for OpenLatchOnDrop {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    let path = tmp_path("owner_cancel_precommit");
    let _guard = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let baseline = node_count(&db);
    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
    let pre_drive = Arc::new(Latch::new(arrived_tx));
    let lane = WriterLane::new_with_hook(
        db.clone(),
        &cfg(8),
        claim(&db),
        WriterHook {
            pre_drive_latch: Some(Arc::clone(&pre_drive)),
            ..WriterHook::default()
        },
    )
    .expect("build lane");
    let _open_pre_drive = OpenLatchOnDrop(Arc::clone(&pre_drive));
    let registry = QueryRegistry::for_test(2, 4);
    let cancel = CancellationToken::new();
    let handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([211; 16]));
    let registration = registry
        .register(
            handle.clone(),
            QueryOwner::LOOPBACK_ANONYMOUS,
            cancel.clone(),
        )
        .expect("register owner-controlled write");
    let mut future = Box::pin(lane.execute_write(
        "CREATE (:OwnerCancelledPrecommit)".into(),
        no_params(),
        cancel,
        None,
    ));
    assert!(poll_once(&mut future).is_pending());
    arrived_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("writer parks before drive/commit");
    registry
        .cancel(&handle, QueryOwner::LOOPBACK_ANONYMOUS)
        .expect("owner cancellation wins before commit");
    pre_drive.open();
    let error = future.await.expect_err("precommit owner cancellation");
    assert_eq!(error.code(), ErrorCode::Cancelled);
    assert_eq!(node_count(&db), baseline);
    drop(registration);
    drop(lane);
    drop(db);
    let reopened = TemporaryDatabase::create(&path, |path| Database::open(path)).expect("reopen");
    assert_eq!(node_count(&reopened), baseline);
}

// ---- fsync_completion_is_not_bounded_by_write_timeout (+ the write_timeout alias helper) ----------

/// The sole FI-09 setup site (Phase R Slice 6 sub-slice 6d): a fresh gated database with an
/// armed-on-demand fault plan, wrapped in the facade. Each of FI-09's eight consumers below calls
/// this -- one neutral constructor-call site shared by all eight; each arms the plan's
/// blocked-commit barrier (polling-counter style) at its own point.
fn open_gated_backend(
    path: &TemporaryPath,
) -> (TemporaryDatabase<Database>, grax_storage::FaultPlan) {
    let plan = grax_storage::FaultPlan::new();
    let db = TemporaryDatabase::create(path, |path| {
        let storage = grax_storage::Database::create_with_fault_plan_for_test(path, plan.clone())
            .expect("gated storage");
        Database::from_storage_for_test(storage)
    })
    .expect("wrap facade");
    (db, plan)
}

/// Deterministic proof that once the commit point is passed, fsync/durable commit is NOT bounded by the
/// write timeout: with the deadline live at the pre-commit check, an expired deadline AND a cancelled
/// token racing an in-flight durable commit neither interrupt the commit nor turn its definitive success
/// into a timeout/cancel — the row lands durably. Reused by both
/// `fsync_completion_is_not_bounded_by_write_timeout` and `write_timeout`.
async fn fsync_durability_scenario() {
    struct ReleaseBarrierOnDrop(grax_storage::FaultPlan);
    impl Drop for ReleaseBarrierOnDrop {
        fn drop(&mut self) {
            self.0.release_blocked_commit();
        }
    }
    struct OpenLatchOnDrop(Arc<Latch>);
    impl Drop for OpenLatchOnDrop {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    let path = tmp_path("fsync");
    let _g = TempPath(path.clone());
    let (db, plan) = open_gated_backend(&path);
    let baseline = node_count(&db);

    // A pre-drive latch lets the test ARM the neutral barrier at exactly the right moment — after the
    // gate is acquired and before the drive/commit — so ONLY the commit's own arrival at the barrier
    // blocks (the DB's own creation writes, and any begin-phase writes, already happened unarmed).
    let (atx, arx) = std::sync::mpsc::channel::<()>();
    let pre_drive = Arc::new(Latch::new(atx));
    let hook = WriterHook {
        pre_drive_latch: Some(Arc::clone(&pre_drive)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(8), claim(&db), hook).expect("build lane");
    let _release_barrier = ReleaseBarrierOnDrop(plan.clone());
    let _open_pre_drive = OpenLatchOnDrop(Arc::clone(&pre_drive));
    let registry = QueryRegistry::for_test(16, 32);

    // Progressive-deadline protocol: keep the deadline live through the pre-commit check (proven by the
    // commit's own arrival at the barrier), then expire it while the commit is in flight. If a
    // too-small deadline expires before the pre-commit check, the barrier is never reached — retry
    // with a larger deadline.
    let mut d = Duration::from_millis(50);
    let mut proven = false;
    for _attempt in 0..8u32 {
        // Re-arm (close) the reusable latch BEFORE each submission, while no job is parked (the previous
        // attempt has reached a terminal). CRITICAL for the retry path: without this, a retry after a
        // commit-precheck-timeout attempt (which already `open()`ed the latch) would find the gate
        // pre-opened, letting the writer sail past the drive and reach the neutral barrier BEFORE the
        // test runs `plan.arm_blocked_commit()` — a scheduling-dependent failure. Re-arming forces every
        // attempt to PARK first (arrival → park → `plan.arm_blocked_commit()` → `open()`), so the
        // barrier is always armed before the commit arrives.
        pre_drive.rearm();
        let cancel = CancellationToken::new();
        let handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            _attempt as u8,
        ]));
        let registration = registry
            .register(
                handle.clone(),
                QueryOwner::LOOPBACK_ANONYMOUS,
                cancel.clone(),
            )
            .expect("register owner-controlled write");
        let deadline = Deadline::after(d);
        let mut fut = Box::pin(lane.execute_write(
            "CREATE (:Fsync)".into(),
            no_params(),
            cancel.clone(),
            Some(deadline),
        ));

        // Wait for the thread to park pre-drive (gate passed) OR resolve early (gate-origin timeout).
        let mut parked = false;
        let mut early: Option<Result<StatementOutcome, ServerWriteError>> = None;
        wait_until(|| {
            if arx.try_recv().is_ok() {
                parked = true;
                return true;
            }
            match poll_once(&mut fut) {
                Poll::Ready(r) => {
                    early = Some(r);
                    true
                }
                Poll::Pending => false,
            }
        });
        if !parked {
            let e = early
                .expect("a terminal resolved")
                .expect_err("gate-origin timeout");
            assert_eq!(e.code(), ErrorCode::DeadlineExceeded);
            assert_eq!(
                node_count(&db),
                baseline,
                "no mutation on the gate-origin-timeout attempt"
            );
            d *= 2;
            continue;
        }

        // Parked pre-drive with a live deadline: arm the barrier, then release the drive.
        plan.arm_blocked_commit();
        pre_drive.open();

        // Wait for the commit's arrival at the barrier (arrivals >= 1 ⇒ the pre-commit check has
        // passed) OR an early terminal (the pre-commit check rejected because the deadline expired
        // first).
        let mut reached_commit = false;
        let mut early2: Option<Result<StatementOutcome, ServerWriteError>> = None;
        wait_until(|| {
            if plan.blocked_commit_arrivals() >= 1 {
                reached_commit = true;
                return true;
            }
            match poll_once(&mut fut) {
                Poll::Ready(r) => {
                    early2 = Some(r);
                    true
                }
                Poll::Pending => false,
            }
        });
        if !reached_commit {
            // The deadline expired at/before the pre-commit check → commit never entered. Retry larger.
            plan.release_blocked_commit();
            let e = early2
                .expect("a terminal resolved")
                .expect_err("commit-precheck timeout");
            assert_eq!(e.code(), ErrorCode::DeadlineExceeded);
            assert_eq!(
                node_count(&db),
                baseline,
                "no durable mutation on the precheck-timeout attempt"
            );
            d *= 2;
            continue;
        }

        // The pre-commit check has passed and the commit is blocked at the barrier. Expire the deadline
        // (bounded by `d`) AND cancel the token — neither may interrupt the in-flight commit — then
        // release the barrier.
        while !deadline.is_expired() {
            std::hint::spin_loop();
        }
        registry
            .cancel(&handle, QueryOwner::LOOPBACK_ANONYMOUS)
            .expect("owner cancel reaches exact in-fsync token");
        plan.release_blocked_commit();

        let outcome = fut
            .await
            .expect("an in-flight durable commit is never turned into a timeout/cancel");
        assert!(
            matches!(outcome, StatementOutcome::Write { .. }),
            "the commit reached a definitive success: {outcome:?}"
        );
        proven = true;
        drop(registration);
        break;
    }
    assert!(
        proven,
        "never reached an in-flight commit with a live pre-commit deadline (after retries)"
    );

    // Durable success on a live fresh snapshot...
    assert_eq!(
        node_count(&db),
        baseline + 1,
        "the write is durably committed despite the expired deadline + cancel racing the fsync"
    );

    // ...and a genuine reopen with the default backend confirms the row is on disk.
    drop(lane);
    drop(db);
    let reopened = TemporaryDatabase::create(&path, |path| grax::Database::open(path))
        .expect("reopen the committed database");
    assert_eq!(
        node_count(&reopened),
        baseline + 1,
        "reopen shows the durably committed row"
    );
}

/// Once the commit point is passed, an expired write deadline (and a cancelled token) do NOT interrupt
/// the durable commit or turn its success into a timeout/cancel — the row lands and survives a reopen.
#[tokio::test]
async fn fsync_completion_is_not_bounded_by_write_timeout() {
    fsync_durability_scenario().await;
}

#[tokio::test]
async fn owner_cancel_before_commit_rolls_back_but_in_progress_fsync_preserves_truth() {
    owner_cancel_precommit_scenario().await;
    fsync_durability_scenario().await;
}

// ---- Slice 16c: definitive outcomes across cancellation/disconnect boundaries --------------------

/// Run ADR-037 case 3 against the real writer lane: discard the submission receiver only after the
/// commit's own arrival at the neutral blocked-commit barrier proves the durable commit is in
/// flight, then verify the operator event and reopened data.
async fn disconnect_during_commit_scenario(tag: &str, request_id: &str) {
    let path = tmp_path(tag);
    let _g = TempPath(path.clone());
    let session = crate::querylog_capture::begin_session();

    let (db, plan) = open_gated_backend(&path);
    let baseline = node_count(&db);

    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let pre_drive = Arc::new(Latch::new(arrived_tx));
    let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();
    let hook = WriterHook {
        pre_drive_latch: Some(Arc::clone(&pre_drive)),
        completed: Some(completed_tx),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(8), claim(&db), hook).expect("build gated lane");

    let src = format!("CREATE (:{tag})");
    let parsed = parse_statement(&src).expect("parse disconnect write");
    let mut submission = Box::pin(lane.execute_write_parsed(
        src,
        parsed,
        no_params(),
        CancellationToken::new(),
        None,
        Some(request_id),
    ));
    assert!(
        poll_once(&mut submission).is_pending(),
        "the write was dispatched and owns a live response receiver"
    );
    arrived_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the writer parks after acquiring the gate and before drive");

    // Arm only after the pre-drive arrival, so the barrier cannot catch database creation or begin-
    // phase writes. Releasing the latch lets the drive reach and block at the neutral barrier.
    plan.arm_blocked_commit();
    pre_drive.open();
    let reached_commit = wait_until(|| plan.blocked_commit_arrivals() > 0);
    if !reached_commit {
        plan.release_blocked_commit();
        panic!("the write never reached the armed in-commit page-write barrier");
    }

    // Dropping this future drops its oneshot receiver and cancels its token, but the only pre-commit
    // check is already behind us. The commit therefore completes and the sender observes disconnect.
    drop(submission);
    plan.release_blocked_commit();
    completed_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the disconnected in-flight writer job completes");
    assert_eq!(lane.active_writes(), 0, "the writer returned to idle");

    let captured = session.events();
    let outcome = write_outcome_for_request(&captured, request_id);
    assert_eq!(outcome.get("status").map(String::as_str), Some("committed"));
    assert_eq!(outcome.get("code").map(String::as_str), Some("None"));
    assert_eq!(outcome.get("delivered").map(String::as_str), Some("false"));
    assert_eq!(
        outcome.get("request_id").map(String::as_str),
        Some(request_id)
    );
    assert!(
        !request_id.is_empty(),
        "the correlated request id is non-empty"
    );

    // The client's receiver is gone, so only reopened data is authoritative about durability.
    drop(lane);
    drop(db);
    let reopened = TemporaryDatabase::create(&path, |path| Database::open(path))
        .expect("reopen after disconnected commit");
    assert_eq!(
        node_count(&reopened),
        baseline + 1,
        "reopened data proves the disconnected in-flight commit landed"
    );
}

/// A client disconnect during a durable in-flight commit does not erase the server's definitive
/// result: it logs `committed` with `delivered=false`, and reopening proves the row landed.
#[tokio::test]
async fn disconnect_during_commit_logs_definitive_outcome() {
    disconnect_during_commit_scenario(
        "DisconnectDuringCommit16c",
        "request-disconnect-during-commit-16c",
    )
    .await;
}

/// Prove all four ADR-037 cancellation outcomes by their exact mechanisms and by reopened data.
#[tokio::test]
async fn cancellation_outcomes() {
    // Case 1: a short deadline expires while a sentinel owns the writer thread. The queued job is
    // dequeued only afterward, sees `DeadlineExceeded` before gate/drive, and never mutates storage.
    {
        let path = tmp_path("CancellationQueueDeadline16c");
        let _g = TempPath(path.clone());
        let db = TemporaryDatabase::create(&path, |path| Database::create(path))
            .expect("create queue-deadline database");
        let baseline = node_count(&db);
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let entry = Arc::new(Latch::new(arrived_tx));
        let hook = WriterHook {
            entry_latch: Some(Arc::clone(&entry)),
            ..WriterHook::default()
        };
        let lane =
            WriterLane::new_with_hook(db.clone(), &cfg(8), claim(&db), hook).expect("build lane");

        let mut sentinel = Box::pin(lane.execute_write(
            "CREATE (:DeadlineSentinel16c)".into(),
            no_params(),
            CancellationToken::new(),
            None,
        ));
        assert!(poll_once(&mut sentinel).is_pending(), "sentinel dispatched");
        arrived_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("sentinel holds the writer at entry");

        let deadline = Deadline::after(Duration::from_millis(5));
        let mut queued = Box::pin(lane.execute_write(
            "CREATE (:MustNotLandQueueDeadline16c)".into(),
            no_params(),
            CancellationToken::new(),
            Some(deadline),
        ));
        assert!(
            poll_once(&mut queued).is_pending(),
            "the deadline-bound job waits in the submission queue"
        );
        while !deadline.is_expired() {
            std::hint::spin_loop();
        }
        entry.open();

        assert!(
            matches!(
                sentinel.await.expect("sentinel commits"),
                StatementOutcome::Write { .. }
            ),
            "the lane-holding sentinel committed"
        );
        let error = queued
            .await
            .expect_err("the queue-wait deadline is definitive failure");
        assert_eq!(error.code(), ErrorCode::DeadlineExceeded);

        drop(lane);
        drop(db);
        let reopened = TemporaryDatabase::create(&path, |path| Database::open(path))
            .expect("reopen queue-deadline database");
        assert_eq!(
            node_count(&reopened),
            baseline + 1,
            "only the sentinel landed; the expired queued write never executed"
        );
    }

    // Case 2: cancellation after gate acquisition but before drive is observed by the controlled
    // pre-commit pipeline. The transaction rolls back and reopened data remains unchanged.
    {
        let path = tmp_path("CancellationPreCommit16c");
        let _g = TempPath(path.clone());
        let db = TemporaryDatabase::create(&path, |path| Database::create(path))
            .expect("create pre-commit-cancel database");
        let baseline = node_count(&db);
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let pre_drive = Arc::new(Latch::new(arrived_tx));
        let hook = WriterHook {
            pre_drive_latch: Some(Arc::clone(&pre_drive)),
            ..WriterHook::default()
        };
        let lane =
            WriterLane::new_with_hook(db.clone(), &cfg(8), claim(&db), hook).expect("build lane");

        let cancel = CancellationToken::new();
        let mut submission = Box::pin(lane.execute_write(
            "CREATE (:MustNotLandPreCommitCancel16c)".into(),
            no_params(),
            cancel.clone(),
            None,
        ));
        assert!(
            poll_once(&mut submission).is_pending(),
            "pre-commit-cancel write dispatched"
        );
        arrived_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("write parked after gate acquisition and before drive");
        cancel.cancel();
        pre_drive.open();

        let error = submission
            .await
            .expect_err("pre-commit cancellation is a definitive failure");
        assert_eq!(error.code(), ErrorCode::Cancelled);

        drop(lane);
        drop(db);
        let reopened = TemporaryDatabase::create(&path, |path| Database::open(path))
            .expect("reopen pre-commit-cancel database");
        assert_eq!(
            node_count(&reopened),
            baseline,
            "the pre-commit-cancelled mutation rolled back"
        );
    }

    // Case 3: once a commit is blocked in flight at the neutral barrier, receiver loss and token
    // cancellation cannot interrupt it. The helper also verifies
    // `write_outcome{committed, delivered=false}`.
    disconnect_during_commit_scenario(
        "CancellationInflightCommit16c",
        "request-cancellation-inflight-commit-16c",
    )
    .await;

    // Case 4: with the connection still live, the real router returns a definitive typed success.
    // A commit that succeeded carries no `OUTCOME_UNKNOWN`: the code answers only a commit whose
    // result the server could not tell.
    {
        let path = tmp_path("CancellationConnected16c");
        let _g = TempPath(path.clone());
        let db = TemporaryDatabase::create(&path, |path| Database::create(path))
            .expect("create connected-client database");
        let baseline = node_count(&db);
        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(service.clone(), 1_000_000);
        let request = wire_request(
            "CREATE (:ConnectedDefinitive16c)",
            BTreeMap::new(),
            WireExecutionMode::Write,
        );
        let (status, body) = post_query(app, &request).await;
        assert_eq!(status, StatusCode::OK);
        let _: WireResponse = from_json(std::str::from_utf8(&body).expect("success body is UTF-8"))
            .expect("connected client receives a definitive WireResponse");
        assert!(
            !body
                .windows("OUTCOME_UNKNOWN".len())
                .any(|window| window == b"OUTCOME_UNKNOWN"),
            "a success carries no unknown outcome"
        );

        drop(service);
        drop(db);
        let reopened = TemporaryDatabase::create(&path, |path| Database::open(path))
            .expect("reopen connected-client database");
        assert_eq!(
            node_count(&reopened),
            baseline + 1,
            "the definitively acknowledged connected-client write landed"
        );
    }
}

// ---- write_timeout (canonical alias, independently runnable over the two commit-point helpers) ----

/// The canonical `write_timeout` acceptance name: both commit-point proofs — the
/// precommit-rollback and the fsync-durability boundary — over the same helpers, as an
/// independently runnable test in this slice.
#[tokio::test]
async fn write_timeout() {
    precommit_rollback_scenario().await;
    fsync_durability_scenario().await;
}

// ---- writer_uses_dedicated_thread_under_runtime_starvation ---------------------------------------

/// The writer uses its OWN dedicated `std::thread`, not the caller's tokio blocking pool: with a
/// current-thread runtime whose sole blocking thread is occupied by a parked `spawn_blocking`, a
/// submitted write still reaches its commit. A regression that put the writer on `spawn_blocking` would
/// starve here — the completion watchdog turns that into a clean failure rather than a hang.
#[test]
fn writer_uses_dedicated_thread_under_runtime_starvation() {
    let path = tmp_path("starve");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    // A per-job completion signal so a runtime that cannot await a timer can still observe the job
    // finished deterministically.
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let hook = WriterHook {
        completed: Some(done_tx),
        ..WriterHook::default()
    };
    // The dedicated writer thread is spawned HERE, before the runtime even exists — it is independent of
    // the tokio blocking pool.
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(8), claim(&db), hook).expect("build lane");

    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .expect("current-thread runtime with a single blocking thread");

    rt.block_on(async {
        // Occupy the SOLE tokio blocking thread with a parked `spawn_blocking`.
        let (rel_tx, rel_rx) = std::sync::mpsc::channel::<()>();
        let (occ_tx, occ_rx) = std::sync::mpsc::channel::<()>();
        let _occupier = tokio::task::spawn_blocking(move || {
            occ_tx.send(()).expect("signal occupation");
            rel_rx.recv().expect("park until released");
        });
        occ_rx.recv().expect("the sole blocking thread is occupied");

        // Submit a write; keep the future alive (else cancel-on-drop fires). The first poll enqueues it.
        let mut fut = Box::pin(lane.execute_write(
            "CREATE (:Starve)".into(),
            no_params(),
            CancellationToken::new(),
            None,
        ));
        // Under load the dedicated writer thread can finish before the first poll returns, so the
        // first poll may already be ready; either way the commit must come from that thread.
        let first = poll_once(&mut fut);

        // The dedicated writer thread commits it despite the occupied blocking pool. A blocking watchdog
        // recv (no tokio timer needed) converts a starvation regression into a clean failure.
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the write completes on the dedicated thread despite blocking-pool starvation");

        // Its terminal is now ready.
        let terminal = if first.is_ready() {
            first
        } else {
            poll_once(&mut fut)
        };
        match terminal {
            Poll::Ready(Ok(StatementOutcome::Write { .. })) => {}
            other => panic!("expected a committed write, got {other:?}"),
        }

        rel_tx.send(()).expect("release the occupier");
    });

    assert_eq!(
        node_count(&db),
        1,
        "the write committed on the dedicated thread"
    );
}

// ---- writer_panic_is_isolated_thread_survives_and_secret_not_leaked ------------------------------

/// An injected drive panic yields a typed `Panicked` for that job (NOT a channel-cancel — the responder
/// is OUTSIDE `catch_unwind`), the sole writer thread survives (a subsequent write commits), and no raw
/// secret literal is leaked (the error `Display` and the single sanitized query-log event are both
/// clean — ADR-038).
#[tokio::test]
async fn writer_panic_is_isolated_thread_survives_and_secret_not_leaked() {
    const SECRET: &str = "SUPER_SECRET_SRV_11B_9F3A";
    // A label marker survives `normalize` (only literals are redacted), so it isolates this test's event.
    const MARKER: &str = "SrvWritePanicProbe";

    let path = tmp_path("panic");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let session = crate::querylog_capture::begin_session();

    let panic_flag = Arc::new(AtomicBool::new(false));
    let hook = WriterHook {
        panic_at_drive: Arc::clone(&panic_flag),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(8), claim(&db), hook).expect("build lane");

    // Arm the one-shot drive panic; the secret rides as a string literal (redacted by `normalize`).
    panic_flag.store(true, Ordering::SeqCst);
    let src = format!("CREATE (:{MARKER} {{name: '{SECRET}'}})");
    let err = lane
        .execute_write(src, no_params(), CancellationToken::new(), None)
        .await
        .expect_err("the injected panic surfaces as a typed error, not a channel-cancel");
    assert!(matches!(err, ServerWriteError::Panicked), "got {err:?}");
    assert_eq!(err.code(), ErrorCode::InternalError);
    assert!(
        !format!("{err}").contains(SECRET),
        "the error Display must not leak the secret literal"
    );

    // The counter returned to 0 and the writer thread survived → a subsequent write commits.
    assert_eq!(
        lane.active_writes(),
        0,
        "the permit-equivalent counter returns after the panic"
    );
    let ok = lane
        .execute_write(
            "CREATE (:AfterPanic)".into(),
            no_params(),
            CancellationToken::new(),
            None,
        )
        .await
        .expect("the writer thread survived the panic and a subsequent write commits");
    assert!(matches!(ok, StatementOutcome::Write { .. }));
    assert_eq!(
        node_count(&db),
        1,
        "only the post-panic write committed (the panicked write rolled back)"
    );

    // Exactly one sanitized query-log event for the panicked statement, leaking the secret in NO field.
    let mine: Vec<_> = session
        .events()
        .iter()
        .filter(|e| {
            e.get("normalized_statement")
                .is_some_and(|s| s.contains(MARKER))
        })
        .cloned()
        .collect();
    assert_eq!(
        mine.len(),
        1,
        "exactly one sanitized event for the panicked statement: {mine:?}"
    );
    for (k, v) in &mine[0] {
        assert!(
            !v.contains(SECRET),
            "query-log field {k}={v:?} leaked the secret"
        );
    }
}

// ---- Slice 16b: execution-unit panic isolation + router sanitization/service survival ------------

/// Shared implementation behind BOTH canonical Slice 16b panic-isolation test names. It injects a
/// sentinel-bearing panic into the real result-producing read drive and the real writer job, proves
/// each terminal is `Panicked`, verifies capacity/thread recovery, and then successfully reuses the
/// same hooked service for another request on each unit.
async fn assert_execution_unit_panic_isolated(case_tag: &str) {
    let secret = format!("SECRET_16B_PANIC_{case_tag}_7E91");
    let read_marker = format!("ReadPanicMarker16b{case_tag}");
    let write_marker = format!("WritePanicMarker16b{case_tag}");
    let path = tmp_path(&format!("execution-unit-panic-{case_tag}"));
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let session = crate::querylog_capture::begin_session();

    let mut read_hook = TestHook::default();
    read_hook.arm_panic_after_columns(Arc::from(secret.as_str()));
    let writer_hook = WriterHook {
        panic_at_drive: Arc::new(AtomicBool::new(true)),
        panic_payload: Some(Arc::from(secret.as_str())),
        ..WriterHook::default()
    };
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        read_hook,
        writer_hook,
    )
    .expect("start hooked service");

    // Read unit: columns arrive, then the first result batch panics. The consumer must observe the
    // typed terminal rather than a batch or clean EOF.
    let mut read = service
        .execute_read(
            format!("RETURN '{secret}' AS {read_marker}"),
            HashMap::new(),
        )
        .await
        .expect("columns arrive before the injected read panic");
    let read_error = match read.next_batch().await {
        Err(error) => error,
        Ok(Some(_)) => panic!("read panic surfaced as a successful batch"),
        Ok(None) => panic!("read panic surfaced as a clean EOF"),
    };
    assert!(
        matches!(read_error, ServerReadError::Panicked),
        "got {read_error:?}"
    );
    assert_eq!(read_error.code(), ErrorCode::InternalError);
    assert_eq!(
        service.active_reads(),
        0,
        "the read execution permit is reclaimed before the terminal"
    );

    let mut read_after = service
        .execute_read(
            format!("RETURN 1 AS ReadRecovered16b{case_tag}"),
            HashMap::new(),
        )
        .await
        .expect("the same read executor survives");
    assert!(
        read_after
            .next_batch()
            .await
            .expect("surviving read batch")
            .is_some(),
        "the surviving read produces a batch"
    );
    assert!(
        read_after
            .next_batch()
            .await
            .expect("surviving read terminal")
            .is_none(),
        "the surviving read reaches clean EOF"
    );

    // Writer unit: the one-shot panic fires before the drive/commit and returns the typed panic
    // terminal. The dedicated thread then accepts and commits another job on this same lane.
    let write_error = service
        .execute_write(
            format!("CREATE (:{write_marker} {{secret: '{secret}'}})"),
            HashMap::new(),
        )
        .await
        .expect_err("the injected writer panic is a typed terminal");
    assert!(
        matches!(write_error, ServerWriteError::Panicked),
        "got {write_error:?}"
    );
    assert_eq!(write_error.code(), ErrorCode::InternalError);
    assert_eq!(
        service.active_writes(),
        0,
        "the writer's permit-equivalent counter is reclaimed before the terminal"
    );
    let write_after = service
        .execute_write(
            format!("CREATE (:WriterRecovered16b{case_tag})"),
            HashMap::new(),
        )
        .await
        .expect("the same dedicated writer thread survives");
    assert!(matches!(write_after, StatementOutcome::Write { .. }));
    assert_eq!(node_count(&db), 1, "only the post-panic writer job commits");

    let captured = session.events();
    for marker in [&read_marker, &write_marker] {
        let querylog = marker_querylog(&captured, marker);
        assert_eq!(querylog.get("status").map(String::as_str), Some("error"));
        assert_eq!(
            querylog.get("error_kind").map(String::as_str),
            Some("producer_panicked")
        );
        assert_captured_no_sentinel(std::slice::from_ref(&querylog), &secret);
    }
}

/// Canonical execution-unit panic acceptance test: both read and writer units are exercised by the
/// shared helper.
#[tokio::test]
async fn execution_panic_isolated() {
    assert_execution_unit_panic_isolated("Execution").await;
}

/// Canonical alias retained by the approved Slice 16 plan. It deliberately calls the same helper and
/// therefore exercises both units rather than substituting an unrelated worker analogue.
#[tokio::test]
async fn worker_panic_isolated() {
    assert_execution_unit_panic_isolated("Worker").await;
}

// ---- Slice 16d: guarded panic-hook stderr sanitization ------------------------------------------

const PANIC_HOOK_CHILD_MODE_ENV: &str = "GRAX_PANIC_HOOK_CHILD_MODE";
const PANIC_HOOK_PRIOR_MARKER: &str = "PRIOR_HOOK_MARKER_16D_4C71";
const PANIC_HOOK_READ_SECRET: &str = "SECRET_16D_READ_PANIC_91A6";
const PANIC_HOOK_WRITE_SECRET: &str = "SECRET_16D_WRITE_PANIC_2B5E";
const PANIC_HOOK_UNGUARDED_SENTINEL: &str = "UNGUARDED_PANIC_SENTINEL_16D_7F03";
const PANIC_HOOK_READ_MARKER: &str = "ReadPanicMarker16d";
const PANIC_HOOK_WRITE_MARKER: &str = "WritePanicMarker16d";
/// Deadlock failsafe, **not** a performance budget: each child is expected to finish in well under a
/// second (see [`PanicHookChildBinary`], which keeps macOS `.dSYM` probing off the critical path).
/// A child that trips this is reporting a genuine hang, so do not raise the constant to make a slow
/// run pass — find what is blocking instead.
const PANIC_HOOK_CHILD_DEADLINE: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
enum GuardedPanicScenario {
    Read,
    Write,
}

impl GuardedPanicScenario {
    fn secret(self) -> &'static str {
        match self {
            Self::Read => PANIC_HOOK_READ_SECRET,
            Self::Write => PANIC_HOOK_WRITE_SECRET,
        }
    }

    fn marker(self) -> &'static str {
        match self {
            Self::Read => PANIC_HOOK_READ_MARKER,
            Self::Write => PANIC_HOOK_WRITE_MARKER,
        }
    }
}

/// Install the marker-producing hook that must remain reachable for unrelated panics after the
/// server chains it. A guarded execution panic must suppress this hook completely.
fn install_prior_marker_hook() {
    let prior = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        eprintln!("{PANIC_HOOK_PRIOR_MARKER}");
        prior(info);
    }));
}

/// Await one child operation with the same ten-second deadlock failsafe used by `wait_until`.
async fn wait_for_child<F: Future>(future: F, operation: &str) -> F::Output {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .unwrap_or_else(|_| panic!("guarded child timed out waiting for {operation}"))
}

/// Guarded subprocess body: trigger one real execution-unit panic, observe its sanitized terminal,
/// and prove the same execution mechanism remains reusable. Every channel-backed future is bounded.
async fn run_guarded_panic_hook_child(scenario: GuardedPanicScenario) {
    install_prior_marker_hook();

    let path = tmp_path("panic-hook-stderr-child");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path))
        .expect("create guarded-child db");
    // This exact-test subprocess is fresh, so this is its sole global tracing subscriber.
    let subscriber = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .finish();
    tracing::subscriber::set_global_default(subscriber)
        .expect("install guarded-child stderr subscriber");

    let mut read_hook = TestHook::default();
    let writer_hook = match scenario {
        GuardedPanicScenario::Read => {
            read_hook.arm_panic_after_columns(Arc::from(scenario.secret()));
            WriterHook::default()
        }
        GuardedPanicScenario::Write => WriterHook {
            panic_at_drive: Arc::new(AtomicBool::new(true)),
            panic_payload: Some(Arc::from(scenario.secret())),
            ..WriterHook::default()
        },
    };
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        read_hook,
        writer_hook,
    )
    .expect("start guarded-child service");

    match scenario {
        GuardedPanicScenario::Read => {
            let mut read = wait_for_child(
                service.execute_read(
                    format!("RETURN '{}' AS {}", scenario.secret(), scenario.marker()),
                    HashMap::new(),
                ),
                "panicking read admission",
            )
            .await
            .expect("read columns precede the guarded panic");
            let read_error =
                match wait_for_child(read.next_batch(), "panicking read terminal").await {
                    Err(error) => error,
                    Ok(Some(_)) => panic!("guarded read panic surfaced as a successful batch"),
                    Ok(None) => panic!("guarded read panic surfaced as clean EOF"),
                };
            assert!(matches!(read_error, ServerReadError::Panicked));
            assert!(
                wait_until(|| service.active_reads() == 0),
                "guarded read must release its execution slot"
            );

            let mut read_after = wait_for_child(
                service.execute_read("RETURN 1 AS ReadRecovered16d".to_owned(), HashMap::new()),
                "surviving read admission",
            )
            .await
            .expect("read executor survives guarded panic");
            assert!(
                wait_for_child(read_after.next_batch(), "surviving read batch")
                    .await
                    .expect("surviving read batch")
                    .is_some()
            );
            assert!(
                wait_for_child(read_after.next_batch(), "surviving read terminal")
                    .await
                    .expect("surviving read terminal")
                    .is_none()
            );
        }
        GuardedPanicScenario::Write => {
            let write_error = wait_for_child(
                service.execute_write(
                    format!(
                        "CREATE (:{} {{secret: '{}'}})",
                        scenario.marker(),
                        scenario.secret()
                    ),
                    HashMap::new(),
                ),
                "panicking writer terminal",
            )
            .await
            .expect_err("guarded writer panic must be a typed terminal");
            assert!(matches!(write_error, ServerWriteError::Panicked));
            assert!(
                wait_until(|| service.active_writes() == 0),
                "guarded writer must release its execution slot"
            );

            assert!(matches!(
                wait_for_child(
                    service
                        .execute_write("CREATE (:WriterRecovered16d)".to_owned(), HashMap::new(),),
                    "surviving writer terminal",
                )
                .await
                .expect("writer lane survives guarded panic"),
                StatementOutcome::Write { .. }
            ));
        }
    }

    std::io::Write::flush(&mut std::io::stderr()).expect("flush guarded-child stderr");
}

struct PanicHookChildOutput {
    status: std::process::ExitStatus,
    stderr: String,
}

/// A dedicated, single-entry directory holding a hard link to the running test binary; every
/// panic-hook child is spawned from it rather than from `current_exe()` directly.
///
/// This is a *correctness* requirement for the parent-side deadline, not a tidiness measure. macOS
/// backtrace symbolization (`std`'s vendored `backtrace-rs`, `symbolize/gimli/macho.rs`) resolves an
/// image by first probing for a `*.dSYM` bundle whose UUID matches, and `Mapping::load_dsym` does
/// that with an unconditional, unbounded `read_dir` over the **directory containing the executable**,
/// testing every entry for a `.dSYM` suffix. Cargo's macOS-default `split-debuginfo="unpacked"`
/// leaves one `.o` per codegen unit beside each artifact, so this workspace's `target/debug/deps`
/// holds ~6.2e5 entries (and zero `.dSYM` bundles) — the scan therefore always runs to completion
/// before falling back to the binary's own symbol table. Its cost is O(sibling files) and dominated
/// by page-cache state, so the `unguarded` child — the only one that reaches the *default* hook and
/// so symbolizes `RUST_BACKTRACE=1` frames — took anywhere from ~4s warm to well past a minute cold.
/// That is the whole hang: the child was never stuck in a lock or a `Drop`, just in `getdirentries64`.
///
/// Spawning from a hard link inside a directory we own makes that probe scan exactly one entry, which
/// removes the unbounded work instead of budgeting for it. A hard link rather than a symlink is
/// required: dyld resolves symlinks (which would restore `target/debug/deps` as `path.parent()`) but
/// has no reason to rewrite a hard link, since a hard link has no distinguished "real" path.
/// Symbolization quality is unaffected — the binary's own symbol table travels with the inode, and
/// the `OSO` entries pointing at the `.o` files are absolute paths.
struct PanicHookChildBinary {
    dir: std::path::PathBuf,
    binary: std::path::PathBuf,
}

impl PanicHookChildBinary {
    fn stage() -> Self {
        use std::sync::atomic::AtomicU64;
        static SEQ: AtomicU64 = AtomicU64::new(0);

        let current_exe = std::env::current_exe().expect("locate unit-test executable");
        // Stage beside the test binary rather than under `temp_dir()`. That directory is necessarily
        // on the same filesystem, so `hard_link` cannot fail with `EXDEV`, and it necessarily permits
        // execution — hardened hosts mount `/tmp` `noexec`, which would turn this into a spawn
        // failure. `cargo clean` also sweeps anything a hard kill leaves behind.
        let build_dir = current_exe
            .parent()
            .expect("test executable has a parent directory");
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = build_dir.join(format!(
            "grax-panic-hook-child-{}-{nanos}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("create panic-hook child binary directory");
        let binary = dir.join("panic-hook-child");
        // Prefer a hard link so we do not copy a 40+ MB binary; fall back to a real copy if the link
        // fails for any reason. `fs::copy` carries the mode bits, so the fallback stays executable.
        if std::fs::hard_link(&current_exe, &binary).is_err() {
            std::fs::copy(&current_exe, &binary).expect("stage panic-hook child binary");
        }
        Self { dir, binary }
    }

    fn path(&self) -> &std::path::Path {
        &self.binary
    }
}

impl Drop for PanicHookChildBinary {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Spawn an exact-test child, drain its stderr concurrently, and enforce the parent-side deadline.
fn run_panic_hook_child(child_binary: &std::path::Path, scenario: &str) -> PanicHookChildOutput {
    let mut command = std::process::Command::new(child_binary);
    command
        .args([
            "--exact",
            "phase5_gate::panic_payload_not_leaked_to_process_stderr",
            "--nocapture",
        ])
        .env(PANIC_HOOK_CHILD_MODE_ENV, scenario)
        .env("RUST_BACKTRACE", "1")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());
    for (key, _) in std::env::vars_os() {
        let key_lossy = key.to_string_lossy();
        if key_lossy == "NEXTEST"
            || key_lossy.starts_with("NEXTEST_")
            || key_lossy.starts_with("__NEXTEST_")
        {
            command.env_remove(key);
        }
    }

    let mut child = command
        .spawn()
        .unwrap_or_else(|error| panic!("spawn panic-hook child {scenario}: {error}"));
    let mut child_stderr = child.stderr.take().expect("take panic-hook child stderr");
    let stderr_reader = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut child_stderr, &mut bytes)
            .expect("drain panic-hook child stderr");
        String::from_utf8_lossy(&bytes).into_owned()
    });
    let deadline = Instant::now() + PANIC_HOOK_CHILD_DEADLINE;

    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let stderr = stderr_reader
                    .join()
                    .expect("join panic-hook child stderr reader");
                return PanicHookChildOutput { status, stderr };
            }
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(None) => {
                let _ = child.kill();
                let status_after_kill = child
                    .wait()
                    .expect("reap timed-out panic-hook child after kill");
                let stderr = stderr_reader
                    .join()
                    .expect("join timed-out panic-hook child stderr reader");
                panic!(
                    "child {scenario} did not exit within {}s (hang); \
                     status after kill: {status_after_kill}; stderr:\n{stderr}",
                    PANIC_HOOK_CHILD_DEADLINE.as_secs()
                );
            }
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                let stderr = stderr_reader
                    .join()
                    .expect("join failed panic-hook child stderr reader");
                panic!("poll panic-hook child {scenario}: {error}; stderr:\n{stderr}");
            }
        }
    }
}

fn assert_guarded_panic_hook_child(scenario: GuardedPanicScenario, output: &PanicHookChildOutput) {
    assert!(
        output.status.success(),
        "guarded child failed:\n{}",
        output.stderr
    );
    assert!(
        output.stderr.contains("grax_query::querylog") && output.stderr.contains(scenario.marker()),
        "guarded stderr lacks its sanitized query-log record:\n{}",
        output.stderr
    );
    let panic_locations: Vec<_> = output
        .stderr
        .match_indices("panic_location=")
        .map(|(index, _)| {
            output.stderr[index + "panic_location=".len()..]
                .split_whitespace()
                .next()
                .unwrap_or("")
        })
        .collect();
    assert!(
        !panic_locations.is_empty()
            && panic_locations
                .iter()
                .all(|location| !location.is_empty() && *location != "\"\""),
        "guarded panic record needs a non-empty location: {panic_locations:?}\n{}",
        output.stderr
    );
    for forbidden in [
        scenario.secret(),
        PANIC_HOOK_PRIOR_MARKER,
        "stack backtrace:",
    ] {
        assert!(
            !output.stderr.contains(forbidden),
            "guarded stderr leaked {forbidden:?}:\n{}",
            output.stderr
        );
    }
}

/// Process-stderr proof for the server-owned panic hook. Each child is independently deadline-
/// supervised by this ordinary parent test, including the deliberately failing positive control.
#[test]
fn panic_payload_not_leaked_to_process_stderr() {
    if let Ok(mode) = std::env::var(PANIC_HOOK_CHILD_MODE_ENV) {
        match mode.as_str() {
            "guarded_read" => {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("build guarded-read child runtime");
                runtime.block_on(async {
                    wait_for_child(
                        run_guarded_panic_hook_child(GuardedPanicScenario::Read),
                        "guarded-read child body",
                    )
                    .await;
                    std::process::exit(0);
                });
            }
            "guarded_write" => {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("build guarded-write child runtime");
                runtime.block_on(async {
                    wait_for_child(
                        run_guarded_panic_hook_child(GuardedPanicScenario::Write),
                        "guarded-write child body",
                    )
                    .await;
                    std::process::exit(0);
                });
            }
            "unguarded" => {
                install_prior_marker_hook();
                let path = tmp_path("panic-hook-unguarded-child");
                let _g = TempPath(path.clone());
                let db = TemporaryDatabase::create(&path, |path| Database::create(path))
                    .expect("create unguarded-child db");
                let _service = ExecutionService::start(db.clone(), ServerConfig::default())
                    .expect("start unguarded-child service");
                panic!("{PANIC_HOOK_UNGUARDED_SENTINEL}");
            }
            _ => {
                std::process::exit(2);
            }
        }
    }

    let child_binary = PanicHookChildBinary::stage();
    for scenario in [GuardedPanicScenario::Read, GuardedPanicScenario::Write] {
        let mode = match scenario {
            GuardedPanicScenario::Read => "guarded_read",
            GuardedPanicScenario::Write => "guarded_write",
        };
        let output = run_panic_hook_child(child_binary.path(), mode);
        assert_guarded_panic_hook_child(scenario, &output);
    }

    let unguarded = run_panic_hook_child(child_binary.path(), "unguarded");
    assert!(
        !unguarded.status.success(),
        "unguarded positive-control child unexpectedly succeeded"
    );
    for expected in [
        PANIC_HOOK_PRIOR_MARKER,
        PANIC_HOOK_UNGUARDED_SENTINEL,
        "stack backtrace:",
    ] {
        assert!(
            unguarded.stderr.contains(expected),
            "unguarded positive control lacks {expected:?}:\n{}",
            unguarded.stderr
        );
    }
}

/// The guard unwinds before `catch_unwind` returns, leaving this reusable worker thread at depth 0.
#[test]
fn panic_guard_depth_is_zero_after_caught_unwind() {
    crate::panic_hook::install_sanitizing_panic_hook();
    assert!(!crate::panic_hook::guarded());
    let caught = std::panic::catch_unwind(|| {
        let _panic_guard = crate::panic_hook::ExecutionUnitPanicGuard::new();
        assert!(crate::panic_hook::guarded());
        panic!("guard-depth-reset-test");
    });
    assert!(caught.is_err());
    assert!(
        !crate::panic_hook::guarded(),
        "GUARD_DEPTH must be 0 after the caught unwind"
    );
    let location = crate::panic_hook::take_stashed_location();
    assert!(location
        .as_deref()
        .is_some_and(|location| !location.is_empty()));
}

/// A sentinel-bearing writer panic routed through `POST /query` yields only the allowlisted internal
/// error response/log fields, and the same router/service commits a subsequent write.
#[tokio::test]
async fn panic_response_and_logs_are_sanitized_and_service_survives() {
    const SECRET: &str = "SECRET_16B_HTTP_PANIC_4A62";
    const MARKER: &str = "HttpPanicMarker16b";

    let path = tmp_path("panic-response");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let session = crate::querylog_capture::begin_session();

    let writer_hook = WriterHook {
        panic_at_drive: Arc::new(AtomicBool::new(true)),
        panic_payload: Some(Arc::from(format!("raw panic payload contains {SECRET}"))),
        ..WriterHook::default()
    };
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        writer_hook,
    )
    .expect("start hooked service");
    let app = router(Arc::clone(&service), 1_000_000);

    let mut params = BTreeMap::new();
    params.insert("secret_param".to_owned(), WireCell::Str(SECRET.to_owned()));
    let request = wire_request(
        format!("CREATE (:{MARKER} {{literal_secret: '{SECRET}', param_secret: $secret_param}})"),
        params,
        WireExecutionMode::Write,
    );
    let panic_handle = QueryHandle::from_wire(request.query_handle.clone());
    let (status, body) = post_query(app.clone(), &request).await;
    let captured = session.events();
    let correlated = assert_sanitized_failure(
        status,
        &body,
        ErrorCode::InternalError,
        SECRET,
        MARKER,
        &captured,
    );
    let access = correlated
        .iter()
        .find(|event| event.get(TARGET_KEY).is_some_and(|v| v == TARGET_ACCESS))
        .expect("correlated access event");
    assert!(
        access
            .get("code")
            .is_some_and(|code| code.contains("InternalError")),
        "access log carries the mapped InternalError code: {access:?}"
    );
    assert_eq!(
        service.query_state_for_test(&panic_handle),
        QueryEntryState::Retained,
        "a panicked accepted query retires its handle"
    );
    assert!(service.expire_retained_query_for_test(&panic_handle));
    assert_eq!(
        service.query_state_for_test(&panic_handle),
        QueryEntryState::Absent
    );

    let follow = wire_request(
        "CREATE (:AfterHttpPanic16b)",
        BTreeMap::new(),
        WireExecutionMode::Write,
    );
    let (follow_status, _) = post_query(app, &follow).await;
    assert_eq!(follow_status, StatusCode::OK);
    assert_eq!(
        node_count(&db),
        1,
        "the panicked write rolled back and the same service committed its successor"
    );
}

/// The ADR-038 statement-literal, parameter-value, and storage-path leak sources all traverse the
/// real router/error response. Each failure is followed by a successful request on this same service.
#[tokio::test]
async fn error_response_and_logs_do_not_leak_sentinel_and_service_survives() {
    const SECRET: &str = "SECRET_16B_ERROR_MATRIX_8D35";
    const LITERAL_MARKER: &str = "LiteralErrorMarker16b";
    const PARAM_MARKER: &str = "ParamErrorMarker16b";
    const SENTINEL_PATH: &str = "/grax-secret/SECRET_16B_ERROR_MATRIX_8D35.db";

    let db_path = tmp_path("error-response");
    let _g = TempPath(db_path.clone());
    let db = TemporaryDatabase::create(&db_path, |path| Database::create(path)).expect("create db");
    let session = crate::querylog_capture::begin_session();
    let writer_hook = WriterHook {
        inject_storage_io: Some(Arc::from(SENTINEL_PATH)),
        ..WriterHook::default()
    };
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        writer_hook,
    )
    .expect("start hooked service");
    let app = router(Arc::clone(&service), 1_000_000);

    // Statement literal: InvalidSkipLimit's Display contains the value, but both public response and
    // fixed `invalid_skip_limit` query-log classification remain payload-free.
    let literal = wire_request(
        format!("RETURN 1 AS {LITERAL_MARKER} SKIP '{SECRET}'"),
        BTreeMap::new(),
        WireExecutionMode::Auto,
    );
    let (status, body) = post_query(app.clone(), &literal).await;
    let captured = session.events();
    let correlated = assert_sanitized_failure(
        status,
        &body,
        ErrorCode::InvalidArgument,
        SECRET,
        LITERAL_MARKER,
        &captured,
    );
    let literal_querylog = marker_querylog(&correlated, LITERAL_MARKER);
    assert_eq!(
        literal_querylog.get("error_kind").map(String::as_str),
        Some("invalid_skip_limit")
    );
    let follow_literal = wire_request(
        "RETURN 1 AS AfterLiteralError16b",
        BTreeMap::new(),
        WireExecutionMode::Auto,
    );
    assert_eq!(
        post_query(app.clone(), &follow_literal).await.0,
        StatusCode::OK,
        "the same service succeeds after the statement-literal failure"
    );

    // Parameter value: the raw string exists only in the parameter map. The query log contains the
    // parameter name and fixed error kind, never the value.
    let mut params = BTreeMap::new();
    params.insert("skip_value".to_owned(), WireCell::Str(SECRET.to_owned()));
    let parameter = wire_request(
        format!("RETURN 1 AS {PARAM_MARKER} SKIP $skip_value"),
        params,
        WireExecutionMode::Auto,
    );
    let (status, body) = post_query(app.clone(), &parameter).await;
    let captured = session.events();
    let correlated = assert_sanitized_failure(
        status,
        &body,
        ErrorCode::InvalidArgument,
        SECRET,
        PARAM_MARKER,
        &captured,
    );
    let param_querylog = marker_querylog(&correlated, PARAM_MARKER);
    assert_eq!(
        param_querylog.get("error_kind").map(String::as_str),
        Some("invalid_skip_limit")
    );
    let follow_param = wire_request(
        "RETURN 1 AS AfterParamError16b",
        BTreeMap::new(),
        WireExecutionMode::Auto,
    );
    assert_eq!(
        post_query(app.clone(), &follow_param).await.0,
        StatusCode::OK,
        "the same service succeeds after the parameter-value failure"
    );

    // Path: the one-shot hook returns a real grax::Error::Storage(StorageError::Io(path)) before the
    // storage layer opens a write transaction. There is intentionally no drive/query-log event
    // because execution never starts; the access event carries only the fixed IoError classification.
    let path_request = wire_request(
        "CREATE (:StorageIoMarker16b)",
        BTreeMap::new(),
        WireExecutionMode::Write,
    );
    let path_handle = QueryHandle::from_wire(path_request.query_handle.clone());
    let (status, body) = post_query(app.clone(), &path_request).await;
    assert_eq!(status, http_status_for(ErrorCode::IoError));
    assert!(
        !body
            .windows(SENTINEL_PATH.len())
            .any(|window| window == SENTINEL_PATH.as_bytes()),
        "HTTP response leaked the sentinel path: {}",
        String::from_utf8_lossy(&body)
    );
    let envelope: WireTerminalEnvelope =
        from_json(std::str::from_utf8(&body).expect("error body is UTF-8 JSON"))
            .expect("decode wire terminal envelope (S3a-c Story 15: admitted write failure)");
    match envelope.body {
        WireTerminalBody::Error { message, .. } => {
            assert_eq!(message, ErrorCode::IoError.public_message());
        }
        other => panic!("expected an Error terminal body, got {other:?}"),
    }
    assert_eq!(
        service.query_state_for_test(&path_handle),
        QueryEntryState::Retained,
        "real storage execution error retires its exact handle"
    );
    assert!(service.expire_retained_query_for_test(&path_handle));
    assert_eq!(
        service.query_state_for_test(&path_handle),
        QueryEntryState::Absent
    );
    let captured = session.events();
    assert_captured_no_sentinel(&captured, SENTINEL_PATH);
    assert_captured_no_sentinel(&captured, SECRET);
    assert!(
        captured.iter().any(|event| {
            event.get(TARGET_KEY).is_some_and(|v| v == TARGET_ACCESS)
                && event
                    .get("code")
                    .is_some_and(|code| code.contains("IoError"))
                && event.get("status").is_some_and(|status| status == "500")
        }),
        "the access log carries only the mapped 500/IoError classification: {captured:?}"
    );

    let follow_path = wire_request(
        "CREATE (:AfterStorageIo16b)",
        BTreeMap::new(),
        WireExecutionMode::Write,
    );
    assert_eq!(
        post_query(app, &follow_path).await.0,
        StatusCode::OK,
        "the same service writes successfully after the injected path error"
    );
    assert_eq!(
        node_count(&db),
        1,
        "the injected I/O error touched no transaction; only the following write committed"
    );
}

// ---- gate-origin timeout mapping stays FLAT (distinct from the drive-origin nested variant) -------

/// A deadline expiring during the GATE wait maps to the FLAT `DeadlineExceeded` variant (gate-origin),
/// distinct from the drive-origin nested `Query(Exec(Traverse(..)))` proven above. Holding the shared
/// write gate with an embedded write forces the submitted write to queue there, where its already-past
/// deadline is observed — deterministically, no sleep.
#[tokio::test]
async fn gate_origin_timeout_is_flat_and_never_applies() {
    let path = tmp_path("gate-timeout");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let baseline = node_count(&db);

    let lane = WriterLane::new(db.clone(), &cfg(8), claim(&db)).expect("build lane");

    // Hold the shared write gate so the submitted write must queue at `begin_write_controlled`.
    let held = db.storage().begin_write().expect("hold the write gate");

    let deadline = Deadline::after(Duration::from_millis(50));
    let mut fut = Box::pin(lane.execute_write(
        "CREATE (:GateTimed)".into(),
        no_params(),
        CancellationToken::new(),
        Some(deadline),
    ));
    assert!(poll_once(&mut fut).is_pending(), "the write is enqueued");
    // The writer dequeues it and queues at the gate (behind the held write).
    assert!(
        wait_until(|| db.storage().write_waiter_count() >= 1),
        "the write is queued at the shared gate"
    );
    // Its deadline expires while queued → a gate-origin timeout.
    let err = fut
        .await
        .expect_err("the queued write times out at the gate");
    assert_eq!(err.code(), ErrorCode::DeadlineExceeded);
    // FLAT variant (gate-origin) — NOT the nested drive-origin `Query(Exec(Traverse(..)))`.
    assert!(
        matches!(err, ServerWriteError::DeadlineExceeded),
        "a gate-origin timeout maps to the flat DeadlineExceeded variant, got {err:?}"
    );

    drop(held);
    assert!(wait_until(|| lane.active_writes() == 0));
    assert_eq!(
        node_count(&db),
        baseline,
        "the gate-timed-out write mutated nothing"
    );
}

// ---- Slice 14c: mixed PlainWrite + Dispatch jobs share one bounded FIFO writer lane ---------------

/// A concurrent MIX of plain writes (`CREATE (...)`, `WriterJobKind::PlainWrite`) and dispatch jobs
/// (`CREATE INDEX`/`DROP INDEX`, `WriterJobKind::Dispatch`) submitted onto the SAME lane all complete
/// correctly and strictly serially: while a parked sentinel holds the single writer thread, the rest
/// enqueue but do NOT start (`active_writes()` stays 1); on release they run in submission (FIFO)
/// order, the parked-concurrency peak is exactly 1, and each job yields the outcome its kind implies (a
/// `Write` for the plain writes, a Building/Dropping `Ddl` for the DDL dispatch jobs).
#[tokio::test]
async fn writer_lane_preserves_fifo_and_accounting_across_mixed_plainwrite_and_dispatch_jobs() {
    let path = tmp_path("mixed-kinds");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let (atx, arx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(atx));
    let start_log = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        start_log: Some(Arc::clone(&start_log)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(8), claim(&db), hook).expect("build lane");

    // Submit A (a plain write); it is dequeued, counter +1, logged, then parks at the entry latch.
    let mut a = Box::pin(lane.execute_write(
        "CREATE (:A)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(
        poll_once(&mut a).is_pending(),
        "A enqueued, awaiting terminal"
    );
    arx.recv().expect("A parked at the entry latch");
    assert_eq!(
        lane.active_writes(),
        1,
        "exactly one job active while A is parked"
    );
    assert_eq!(*start_log.lock().unwrap(), vec!["CREATE (:A)".to_string()]);

    // Submit a DISPATCH CREATE INDEX, a DISPATCH DROP INDEX, then a plain write B — each enqueues but
    // CANNOT start while A holds the single writer thread. (The DROP INDEX binds/resolves on the writer
    // thread AFTER the CREATE INDEX has committed, so its names are interned by then.)
    let create_index_src = "CREATE INDEX ON :Person(name)";
    let drop_index_src = "DROP INDEX ON :Person(name)";
    let mut ci = Box::pin(lane.execute_dispatch_parsed(
        create_index_src.into(),
        parse_statement(create_index_src).expect("parse CREATE INDEX"),
        no_params(),
        CancellationToken::new(),
        None,
        None,
    ));
    assert!(poll_once(&mut ci).is_pending(), "CREATE INDEX enqueued");
    let mut di = Box::pin(lane.execute_dispatch_parsed(
        drop_index_src.into(),
        parse_statement(drop_index_src).expect("parse DROP INDEX"),
        no_params(),
        CancellationToken::new(),
        None,
        None,
    ));
    assert!(poll_once(&mut di).is_pending(), "DROP INDEX enqueued");
    let mut b = Box::pin(lane.execute_write(
        "CREATE (:B)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut b).is_pending(), "B enqueued");
    assert_eq!(
        lane.active_writes(),
        1,
        "the three queued jobs are not started — still exactly one active while A is parked"
    );
    assert_eq!(
        *start_log.lock().unwrap(),
        vec!["CREATE (:A)".to_string()],
        "no queued job (of either kind) started while A held the lane (serial processing)"
    );

    // Release: A, then CREATE INDEX, then DROP INDEX, then B — serially, in FIFO submission order.
    entry.open();
    let ra = a.await.expect("A terminal");
    let rci = ci.await.expect("CREATE INDEX terminal");
    let rdi = di.await.expect("DROP INDEX terminal");
    let rb = b.await.expect("B terminal");

    assert!(
        matches!(ra, StatementOutcome::Write { .. }),
        "A is a committed write: {ra:?}"
    );
    assert!(
        matches!(rb, StatementOutcome::Write { .. }),
        "B is a committed write: {rb:?}"
    );
    assert!(
        matches!(
            rci,
            StatementOutcome::Ddl {
                state: grax_core::IndexJobState::Building,
                ..
            }
        ),
        "CREATE INDEX is a Building Ddl: {rci:?}"
    );
    assert!(
        matches!(
            rdi,
            StatementOutcome::Ddl {
                state: grax_core::IndexJobState::Dropping,
                ..
            }
        ),
        "DROP INDEX is a Dropping Ddl: {rdi:?}"
    );

    assert_eq!(
        *start_log.lock().unwrap(),
        vec![
            "CREATE (:A)".to_string(),
            create_index_src.to_string(),
            drop_index_src.to_string(),
            "CREATE (:B)".to_string(),
        ],
        "jobs of both kinds start in submission (FIFO) order"
    );
    assert_eq!(
        entry.peak(),
        1,
        "at most one job (of either kind) was ever in flight"
    );
    assert_eq!(
        lane.active_writes(),
        0,
        "the lane is idle after all jobs finish"
    );
    assert_eq!(node_count(&db), 2, "both plain-write CREATEs committed");
}

// ================================================================================================
// Phase 5 Slice 18.1 — hook-driven admin-read fault matrix + the exhaustive ServerAdminError table.
// ================================================================================================

/// `GET /index-jobs/{id}` against an in-crate router, returning the status and raw body bytes.
async fn get_index_job(app: axum::Router, id: u32) -> (StatusCode, Vec<u8>) {
    let request = HttpRequest::builder()
        .header("host", "localhost")
        .method("GET")
        .uri(format!("/index-jobs/{id}"))
        .body(Body::empty())
        .expect("build /index-jobs request");
    let response = app.oneshot(request).await.expect("router responds");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("collect body");
    (status, bytes.to_vec())
}

/// Drive one injected admin-read fault through `GET /index-jobs/{id}` on a hooked service: assert the
/// mapped HTTP status + wire error code, then prove SERVICE SURVIVAL (the one-shot fault is consumed,
/// so a second GET is served cleanly — a 404 for a fresh db with no jobs, never a repeated fault/500).
async fn run_admin_fault_case(
    tag: &str,
    fault: AdminFault,
    want_status: StatusCode,
    want_code: ErrorCode,
) {
    let path = tmp_path(&format!("admin-fault-{tag}"));
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let mut read_hook = TestHook::default();
    read_hook.admin_fault = Some(Arc::new(Mutex::new(Some(fault))));
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        read_hook,
        WriterHook::default(),
    )
    .expect("start hooked service");
    let app = router(service.clone(), 1_000_000);

    // The faulted GET maps to the expected status + code.
    let (status, bytes) = get_index_job(app.clone(), 0).await;
    assert_eq!(status, want_status, "case {tag}: HTTP status");
    let error: WireErrorResponse =
        from_json(std::str::from_utf8(&bytes).expect("utf8")).expect("decode error");
    assert_eq!(
        ErrorCode::from(error.code),
        want_code,
        "case {tag}: wire error code"
    );

    // Survival: the one-shot fault is consumed, so a second GET is served cleanly (404, no job).
    let (survive_status, _) = get_index_job(app.clone(), 0).await;
    assert_eq!(
        survive_status,
        StatusCode::NOT_FOUND,
        "case {tag}: the service survives the fault and serves a clean 404"
    );

    drop(service);
}

/// The hook-driven admin-read fault matrix (Slice 18.1, decision D3/D10/A8): each injected storage
/// error, the forced admission `ArithmeticOverflow`, and a caught-closure panic map to the pinned
/// status + code, and the service SURVIVES every one.
#[tokio::test]
async fn admin_read_fault_matrix_maps_and_survives() {
    run_admin_fault_case(
        "codec",
        AdminFault::Storage(StorageError::Codec("bad row".into())),
        StatusCode::INTERNAL_SERVER_ERROR,
        ErrorCode::CodecError,
    )
    .await;
    run_admin_fault_case(
        "corrupt",
        AdminFault::Storage(StorageError::Corrupt("dangling".into())),
        StatusCode::INTERNAL_SERVER_ERROR,
        ErrorCode::Corruption,
    )
    .await;
    run_admin_fault_case(
        "io",
        AdminFault::Storage(StorageError::Io("disk".into())),
        StatusCode::INTERNAL_SERVER_ERROR,
        ErrorCode::IoError,
    )
    .await;
    run_admin_fault_case(
        "resource",
        AdminFault::Storage(StorageError::Resource(ResourceLimit {
            owner: MemoryOwner::Query,
            requested: 1,
            in_use: 0,
            cap: 0,
        })),
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::ResourceLimit,
    )
    .await;
    run_admin_fault_case(
        "overflow",
        AdminFault::Overflow,
        StatusCode::INTERNAL_SERVER_ERROR,
        ErrorCode::ArithmeticOverflow,
    )
    .await;
    run_admin_fault_case(
        "panic",
        AdminFault::Panic,
        StatusCode::INTERNAL_SERVER_ERROR,
        ErrorCode::InternalError,
    )
    .await;
}

/// The exhaustive, wildcard-free `ServerAdminError::code()` table (Slice 18.1, decision D10) — every
/// discriminant, including `Internal`, mapped to its pinned code + `http_status_for` status.
#[test]
fn server_admin_error_code_and_status_are_exhaustively_pinned() {
    let cases = [
        (
            ServerAdminError::Admission,
            ErrorCode::Busy,
            StatusCode::TOO_MANY_REQUESTS,
        ),
        (
            ServerAdminError::Resource(ResourceLimit {
                owner: MemoryOwner::Query,
                requested: 1,
                in_use: 0,
                cap: 0,
            }),
            ErrorCode::ResourceLimit,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            ServerAdminError::ArithmeticOverflow,
            ErrorCode::ArithmeticOverflow,
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
        (
            ServerAdminError::Storage(StorageError::Codec("x".into())),
            ErrorCode::CodecError,
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
        (
            ServerAdminError::Storage(StorageError::Busy { reason: "x".into() }),
            ErrorCode::Busy,
            StatusCode::TOO_MANY_REQUESTS,
        ),
        (
            ServerAdminError::Panicked,
            ErrorCode::InternalError,
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
        (
            ServerAdminError::Internal,
            ErrorCode::InternalError,
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
    ];
    for (error, want_code, want_status) in cases {
        assert_eq!(error.code(), want_code, "code for {error:?}");
        assert_eq!(
            http_status_for(error.code()),
            want_status,
            "status for {error:?}"
        );
    }
}

// ================================================================================================
// Phase 5 Slice 18.2 — hook-driven fault coverage for the enumeration endpoints.
// ================================================================================================

/// GET `uri` against an in-crate router, returning the status and raw body bytes.
async fn get_admin(app: axum::Router, uri: &str) -> (StatusCode, Vec<u8>) {
    let request = HttpRequest::builder()
        .header("host", "localhost")
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .expect("build request");
    let response = app.oneshot(request).await.expect("router responds");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("collect body");
    (status, bytes.to_vec())
}

/// Drive one injected storage fault through an enumeration GET (`/indexes` or `/schema`): assert the
/// mapped 500 + code, then prove SERVICE SURVIVAL — the one-shot fault is consumed, so a second GET on
/// a fresh (empty) db is served cleanly with `200`.
async fn run_enumeration_fault_case(uri: &str, tag: &str, fault: AdminFault, want_code: ErrorCode) {
    let path = tmp_path(&format!("enum-fault-{tag}"));
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let mut read_hook = TestHook::default();
    read_hook.admin_fault = Some(Arc::new(Mutex::new(Some(fault))));
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        read_hook,
        WriterHook::default(),
    )
    .expect("start hooked service");
    let app = router(service.clone(), 1_000_000);

    let (status, bytes) = get_admin(app.clone(), uri).await;
    assert_eq!(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        "case {tag} ({uri}): a storage fault is a 500"
    );
    let error: WireErrorResponse =
        from_json(std::str::from_utf8(&bytes).expect("utf8")).expect("decode error");
    assert_eq!(
        ErrorCode::from(error.code),
        want_code,
        "case {tag} ({uri}): code"
    );

    // Survival: the one-shot fault is consumed; a second GET on the empty db succeeds.
    let (survive_status, _) = get_admin(app.clone(), uri).await;
    assert_eq!(
        survive_status,
        StatusCode::OK,
        "case {tag} ({uri}): the service survives and serves a clean 200"
    );

    drop(service);
}

/// Injected `Corrupt`/`Codec`/`Io` through `GET /indexes` and `GET /schema` map to
/// `Corruption`/`CodecError`/`IoError` (all 500), with service survival (Slice 18.2, A8).
#[tokio::test]
async fn enumeration_fault_matrix_maps_and_survives() {
    for uri in ["/indexes", "/schema"] {
        run_enumeration_fault_case(
            uri,
            "corrupt",
            AdminFault::Storage(StorageError::Corrupt("dangling".into())),
            ErrorCode::Corruption,
        )
        .await;
        run_enumeration_fault_case(
            uri,
            "codec",
            AdminFault::Storage(StorageError::Codec("bad row".into())),
            ErrorCode::CodecError,
        )
        .await;
        run_enumeration_fault_case(
            uri,
            "io",
            AdminFault::Storage(StorageError::Io("disk".into())),
            ErrorCode::IoError,
        )
        .await;
    }
}

/// An oversize enumeration at a tiny `max_response_bytes` cap → `ResponseBufferOverflow`/500 for both
/// `GET /schema` and `GET /indexes` (Slice 18.2, A8/A9).
#[tokio::test]
async fn enumeration_oversize_list_overflows() {
    let path = tmp_path("enum-oversize");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    // Seed enough interned names + indexes that the encoded schema/list exceed
    // `MIN_RESPONSE_BYTES` (round-3 review: raised to 192 to cover a maximal populated `Committed`
    // envelope, so a SINGLE small `/indexes` entry -- ~117 bytes -- no longer overflows it on its
    // own; 3 indexes comfortably do).
    {
        let w = db.storage().begin_write().expect("begin write");
        for i in 0..64 {
            w.intern_label(&format!("Label{i:03}"))
                .expect("intern label");
            w.intern_propkey(&format!("prop{i:03}"))
                .expect("intern prop");
        }
        w.commit().expect("commit");
    }
    for i in 0..3 {
        db.storage()
            .create_index_named(&format!("Label{i:03}"), &format!("prop{i:03}"))
            .expect("create index");
    }

    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        WriterHook::default(),
    )
    .expect("start service");
    // A cap at the router floor: the many-name schema / the descriptor list cannot fit.
    let app_tiny = router(service.clone(), grax_wire::MIN_RESPONSE_BYTES);
    // An ample-cap router over the SAME service, used to prove the service SURVIVES each overflow.
    let app_ok = router(service.clone(), 1_000_000);

    for uri in ["/schema", "/indexes"] {
        // The overflow: 500 / ResponseBufferOverflow.
        let (status, bytes) = get_admin(app_tiny.clone(), uri).await;
        assert_eq!(
            status,
            StatusCode::INTERNAL_SERVER_ERROR,
            "an oversize {uri} response is a 500"
        );
        let error: WireErrorResponse =
            from_json(std::str::from_utf8(&bytes).expect("utf8")).expect("decode error");
        assert_eq!(
            ErrorCode::from(error.code),
            ErrorCode::ResponseBufferOverflow,
            "an oversize {uri} response is ResponseBufferOverflow"
        );

        // Survival: an ample-cap request to the SAME endpoint on the SAME service succeeds (200) —
        // proving the overflow did not poison the service (asserted after EVERY failure, including the
        // final `/indexes`).
        let (ok_status, _ok_bytes) = get_admin(app_ok.clone(), uri).await;
        assert_eq!(
            ok_status,
            StatusCode::OK,
            "the service survives the {uri} overflow and serves a subsequent ample-cap request"
        );
    }

    drop(service);
}

// ==================================================================================================
// Phase 5 Slice 19.2 — in-crate gRPC hook tests (real executor/lane/storage hooks, never mocks).
//
// These drive the real `GrpcAdapter` methods DIRECTLY (`adapter.run(...)`, bypassing the generated
// `GraxServer` Tower wrapper) so a test can hold a read/write at a deterministic pipeline point via the
// same `#[cfg(test)]` read/writer latch hooks the Slice 10/11 tests use. The public, hook-free gRPC
// gates live in `tests/phase5_gate.rs`.
// ==================================================================================================

/// Seed `n` `Person` nodes each with a `name` property (so an entity read carries a nonzero
/// `OutputChannel` name reservation on each batch).
fn seed_people(db: &Database, n: u64) {
    let w = db.storage().begin_write().expect("begin seed write");
    let person = w.intern_label("Person").expect("intern label");
    let name = w.intern_propkey("name").expect("intern propkey");
    for i in 0..n {
        let mut props = grax_core::PropMap::new();
        props.insert(name, Value::Str(format!("p{i}")));
        w.create_node(vec![person], props).expect("create node");
    }
    w.commit().expect("commit seed");
}

/// A fresh temporary database whose index scheduler is quiesced and already parked after its first
/// tick, so no background snapshot can move an open-read-transaction count that a test compares with
/// an earlier baseline.
fn quiesced_db(path: &TemporaryPath) -> TemporaryDatabase<Database> {
    let db = TemporaryDatabase::create(path, |path| {
        Database::create_with_scheduler_config(path, quiesced_scheduler_config())
    })
    .expect("create db");
    wait_for_scheduler_idle(&db);
    db
}

/// A gRPC `RunRequest` for `statement`/`mode` with no parameters.
fn grpc_run(statement: &str, mode: proto::ExecutionMode) -> GrpcRequest<proto::RunRequest> {
    GrpcRequest::new(proto::RunRequest {
        format_version: WIRE_VERSION.0,
        statement: statement.to_owned(),
        parameters: vec![],
        mode: mode as i32,
        query_handle: Some(proto::wire_query_handle_to_proto(&next_query_handle())),
        ..Default::default()
    })
}

/// The `RowBatch` body of the next stream item, panicking if the item is absent or an error.
async fn next_ok(stream: &mut crate::RunStream) -> proto::RowBatch {
    stream
        .next()
        .await
        .expect("a stream item")
        .expect("an OK stream item")
}

/// Dispatch a Run request and return its DEFERRED stream (Phase 5 Slice 19.3 finding-1 deferral):
/// execution begins on the FIRST stream poll, so the write's uninterruptible commit runs during body
/// streaming, never inside tonic's transport timeout race. A PRE-dispatch failure (validation / an
/// already-expired deadline) is the returned `Err`; every other outcome (including an execution
/// deadline/error) surfaces as the stream's first item.
async fn run_stream(
    adapter: &GrpcAdapter,
    req: GrpcRequest<proto::RunRequest>,
) -> Result<crate::RunStream, tonic::Status> {
    adapter.run(req).await.map(|response| response.into_inner())
}

/// Poll a [`RunStream`] exactly once (via `next()`), with a no-op waker — the stream analogue of
/// [`poll_once`]. A `Ready(item)` CONSUMES that item; callers that must not lose it capture the item.
/// The `Next` future is not `Unpin`, so it is pinned on the stack for the single poll.
fn poll_next_once(
    stream: &mut crate::RunStream,
) -> Poll<Option<Result<proto::RowBatch, tonic::Status>>> {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let fut = std::pin::pin!(tokio::task::coop::unconstrained(stream.next()));
    fut.poll(&mut cx)
}

/// A tiny gRPC config (defaults) for the adapter.
fn grpc_adapter(svc: &std::sync::Arc<ExecutionService>) -> GrpcAdapter {
    GrpcAdapter::new(svc.clone(), GrpcConfig::default())
}

// ---- 1. Client drop cancels the read and reclaims admission/snapshot -----------------------------

#[tokio::test]
async fn grpc_client_drop_cancels_read_and_reclaims() {
    const N: u64 = 3073;
    let path = tmp_path("grpc-client-drop");
    let _g = TempPath(path.clone());
    let db = quiesced_db(&path);
    seed_people(&db, N);
    let config = ServerConfig {
        max_read_concurrency: 1,
        max_inflight_reads: 1,
        batch_channel_capacity: 1,
        ..ServerConfig::default()
    };
    let svc = ExecutionService::start(db.clone(), config).expect("start service");
    let baseline_snap = db.storage().open_read_txn_count();
    let adapter = grpc_adapter(&svc);

    let request = grpc_run(
        "MATCH (p:Person) RETURN p.name AS name",
        proto::ExecutionMode::Read,
    );
    let read_handle = QueryHandle::from_wire(
        proto::proto_query_handle_to_wire(
            request
                .get_ref()
                .query_handle
                .as_ref()
                .expect("mandatory query handle"),
        )
        .expect("canonical query handle"),
    );
    let response = adapter
        .run(request)
        .await
        .expect("the read admits and delivers columns");
    let mut stream = response.into_inner();
    // Header (synchronous), then one Rows message — the producer is in-flight holding the snapshot.
    assert!(matches!(
        next_ok(&mut stream).await.body,
        Some(proto::row_batch::Body::Header(_))
    ));
    assert!(matches!(
        next_ok(&mut stream).await.body,
        Some(proto::row_batch::Body::Rows(_))
    ));
    assert_eq!(
        db.storage().open_read_txn_count(),
        baseline_snap + 1,
        "the read holds exactly its one snapshot in-flight"
    );
    assert_eq!(svc.active_reads(), 1);

    // Client disconnect: dropping the stream drops the ServerReadHandle, whose Drop cancels the token
    // and closes the channel; the producer stops and releases its permit + snapshot.
    drop(stream);
    assert!(
        wait_until(|| {
            svc.active_reads() == 0
                && db.storage().open_read_txn_count() == baseline_snap
                && svc.query_state_for_test(&read_handle) == QueryEntryState::Retained
        }),
        "dropping the stream reclaims the execution permit and snapshot"
    );
    assert_eq!(
        svc.query_state_for_test(&read_handle),
        QueryEntryState::Retained,
        "disconnect retires the exact query handle after producer teardown"
    );
    assert_eq!(
        svc.query_terminal_for_test(&read_handle),
        Some(QueryTerminalOutcome::Reason(
            grax_wire::WireTerminalReason::Disconnect
        )),
        "the gRPC stream drop records disconnect before signalling the producer"
    );
    assert!(svc.expire_retained_query_for_test(&read_handle));
    assert_eq!(
        svc.query_state_for_test(&read_handle),
        QueryEntryState::Absent
    );

    drop(svc);
}

// ---- 2. Slow consumer applies bounded backpressure (no unbounded adapter queue) ------------------

#[tokio::test]
async fn grpc_slow_consumer_applies_bounded_backpressure() {
    const N: u64 = 3073;
    const SLOW: Duration = Duration::from_millis(50);
    let path = tmp_path("grpc-slow-consumer");
    let _g = TempPath(path.clone());
    let db = quiesced_db(&path);
    seed_people(&db, N);
    let config = ServerConfig {
        max_read_concurrency: 1,
        max_inflight_reads: 1,
        batch_channel_capacity: 1,
        slow_client_timeout: SLOW,
        ..ServerConfig::default()
    };
    let svc = ExecutionService::start(db.clone(), config).expect("start service");
    let baseline_snap = db.storage().open_read_txn_count();
    let adapter = grpc_adapter(&svc);

    let mut request = grpc_run(
        "MATCH (p:Person) RETURN p.name AS name",
        proto::ExecutionMode::Read,
    );
    // Holds the release of the stalled read until the test has looked at it.
    let progress = Arc::new(Progress::default());
    progress.hold(true);
    request.extensions_mut().insert(Arc::clone(&progress));
    let response = adapter
        .run(request)
        .await
        .expect("the read admits and delivers columns");
    let mut stream = response.into_inner();
    // Pull ONLY the header, then stop consuming (a slow/absent consumer). The producer opened exactly
    // one snapshot: no extra adapter queue is created — it rides the existing bounded channel.
    assert!(matches!(
        next_ok(&mut stream).await.body,
        Some(proto::row_batch::Body::Header(_))
    ));
    assert_eq!(
        db.storage().open_read_txn_count(),
        baseline_snap + 1,
        "exactly one snapshot: bounded backpressure, no unbounded adapter queue"
    );
    progress.hold(false);

    // The consumer takes nothing more; after slow_client_timeout the read is released and its permit
    // and snapshot reclaimed WHILE the stream stays alive.
    assert!(
        wait_until_running(
            || svc.active_reads() == 0 && db.storage().open_read_txn_count() == baseline_snap
        )
        .await,
        "the slow-consumer timeout reclaims the producer's permit + snapshot"
    );

    // A read that ran to its end also frees both. The rest of the stream tells them apart: it
    // stops short and ends with the cancelled terminal.
    let mut rows = 0;
    let drain = async {
        loop {
            match next_ok(&mut stream).await.body {
                Some(proto::row_batch::Body::Rows(batch)) => rows += batch.rows.len() as u64,
                Some(proto::row_batch::Body::Terminal(terminal)) => break terminal,
                other => panic!("expected rows or a terminal, got {other:?}"),
            }
        }
    };
    let terminal = tokio::time::timeout(Duration::from_secs(10), drain)
        .await
        .expect("the stalled stream never reached its terminal");
    assert!(rows < N, "the stalled read delivered all {rows} rows");
    let envelope =
        proto::proto_to_terminal_envelope(&terminal).expect("decode the projected terminal");
    assert!(
        matches!(
            envelope.body,
            WireTerminalBody::Reason {
                reason: grax_wire::WireTerminalReason::Cancelled,
                ..
            }
        ),
        "a stalled read ends cancelled, got {:?}",
        envelope.body
    );

    drop(stream);
    drop(svc);
}

// ---- 3. A midstream engine error is a terminal Error, never a clean EOF --------------------------

#[tokio::test]
async fn grpc_midstream_terminal_error_is_not_clean_eof() {
    const SECRET: &str = "SECRET_GRPC_MIDSTREAM_9F3A";
    let path = tmp_path("grpc-midstream-err");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let mut read_hook = TestHook::default();
    read_hook.arm_panic_after_columns(std::sync::Arc::from(SECRET));
    let svc = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        read_hook,
        WriterHook::default(),
    )
    .expect("start hooked service");
    let adapter = grpc_adapter(&svc);

    let response = adapter
        .run(grpc_run(
            &format!("RETURN '{SECRET}' AS GrpcMidstreamMarker"),
            proto::ExecutionMode::Read,
        ))
        .await
        .expect("columns arrive before the injected panic");
    let mut stream = response.into_inner();
    // Header first.
    assert!(matches!(
        next_ok(&mut stream).await.body,
        Some(proto::row_batch::Body::Header(_))
    ));
    // The producer panic is an admitted failure after Header, so gRPC projects the existing terminal
    // Error envelope rather than ending with a Status or clean EOF.
    let batch = next_ok(&mut stream).await;
    let Some(proto::row_batch::Body::Terminal(terminal)) = batch.body else {
        panic!("a midstream engine failure must produce a terminal envelope");
    };
    let envelope =
        proto::proto_to_terminal_envelope(&terminal).expect("decode the projected terminal");
    assert_eq!(
        envelope.body,
        WireTerminalBody::Error {
            code: WireErrorCode::InternalError,
            message: ErrorCode::InternalError.public_message().to_owned(),
        },
        "a producer panic projects its sanitized InternalError terminal"
    );
    assert!(
        !format!("{envelope:?}").contains(SECRET),
        "the terminal leaked the secret"
    );
    assert!(
        stream.next().await.is_none(),
        "the terminal envelope is followed by EOF"
    );

    drop(svc);
}

// ---- 4. A read deadline before columns reclaims admission ----------------------------------------

#[tokio::test]
async fn grpc_deadline_before_read_columns_reclaims_admission() {
    let path = tmp_path("grpc-deadline-precolumns");
    let _g = TempPath(path.clone());
    let db = quiesced_db(&path);
    seed_people(&db, 3);

    // Hold the producer BEFORE it publishes columns, so the first-event wait trips the deadline.
    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let hold = std::sync::Arc::new(CapLatch::new(arrived_tx));
    let mut read_hook = TestHook::default();
    read_hook.pre_columns_hold = Some(std::sync::Arc::clone(&hold));
    let svc = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        read_hook,
        WriterHook::default(),
    )
    .expect("start hooked service");
    let baseline_snap = db.storage().open_read_txn_count();
    let adapter = grpc_adapter(&svc);

    let query_handle = next_query_handle();
    let mut req = grpc_run(
        "MATCH (p:Person) RETURN p.name AS name",
        proto::ExecutionMode::Read,
    );
    req.get_mut().query_handle = Some(proto::wire_query_handle_to_proto(&query_handle));
    req.metadata_mut().insert(
        "grpc-timeout",
        tonic::metadata::MetadataValue::from_static("100m"), // 100 ms
    );
    // The deferred dispatch (first stream poll) stalls before columns; the first-event wait times out
    // → the stream's FIRST item is a DeadlineExceeded Status (no Header ever emitted).
    let mut stream = run_stream(&adapter, req)
        .await
        .expect("run returns a deferred stream");
    let error = stream
        .next()
        .await
        .expect("a terminal item")
        .expect_err("a deadline before columns is a DeadlineExceeded Status, never a Header");
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert_eq!(
        svc.query_terminal_for_test(&crate::query_registry::QueryHandle::from_wire(query_handle)),
        Some(crate::query_registry::QueryTerminalOutcome::Reason(
            grax_wire::WireTerminalReason::Deadline
        ))
    );
    assert!(
        stream.next().await.is_none(),
        "the errored stream then ends"
    );
    arrived_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the producer stalled at the pre-columns hold (before delivering columns)");

    // The blocking producer still holds its permit/snapshot at the (uncancellable) hold; releasing it
    // lets the producer finish and reclaim admission.
    hold.open();
    assert!(
        wait_until(
            || svc.active_reads() == 0 && db.storage().open_read_txn_count() == baseline_snap
        ),
        "the deadline-tripped read reclaims its admission once the producer finishes"
    );

    drop(svc);
}

// ---- 5. A pre-commit (queue-wait) deadline rolls back and never applies ---------------------------

#[tokio::test]
async fn grpc_precommit_deadline_rolls_back_and_never_applies() {
    let path = tmp_path("grpc-precommit-deadline");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let baseline = node_count(&db);

    // A sentinel write holds the single writer at the entry latch so the deadline-bound target QUEUES;
    // when the target is finally dequeued its deadline has already expired → definitely never executed.
    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let entry = std::sync::Arc::new(Latch::new(arrived_tx));
    let hook = WriterHook {
        entry_latch: Some(std::sync::Arc::clone(&entry)),
        ..WriterHook::default()
    };
    let svc = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        hook,
    )
    .expect("start hooked service");
    let adapter = grpc_adapter(&svc);

    let mut sentinel = run_stream(
        &adapter,
        grpc_run("CREATE (:GrpcSentinelPre)", proto::ExecutionMode::Write),
    )
    .await
    .expect("sentinel stream");
    // The first poll dispatches the sentinel write onto the writer lane (held at the entry latch).
    assert!(
        poll_next_once(&mut sentinel).is_pending(),
        "sentinel dispatched"
    );
    arrived_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the sentinel holds the writer at entry");

    let mut target_req = grpc_run("CREATE (:GrpcMustNotLandPre)", proto::ExecutionMode::Write);
    target_req.metadata_mut().insert(
        "grpc-timeout",
        tonic::metadata::MetadataValue::from_static("5m"), // 5 ms
    );
    let mut target = run_stream(&adapter, target_req)
        .await
        .expect("target stream");
    // The first poll submits the target write; it QUEUES behind the held sentinel.
    assert!(
        poll_next_once(&mut target).is_pending(),
        "the deadline-bound target queues behind the held sentinel"
    );
    // Let the queued target's deadline expire, then release the writer.
    std::thread::sleep(Duration::from_millis(40));
    entry.open();

    // The sentinel commits; the target sees an expired deadline at the queue-wait check and is a
    // DeadlineExceeded Status — definitely never executed.
    let _sentinel = sentinel
        .next()
        .await
        .expect("a sentinel terminal")
        .expect("the sentinel commits");
    let error = target
        .next()
        .await
        .expect("a target terminal item")
        .expect_err("the queued target's expired deadline is a DeadlineExceeded Status");
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);

    assert_eq!(
        node_count(&db),
        baseline + 1,
        "only the sentinel landed; the deadline-tripped target never executed"
    );
    drop(adapter);
    drop(svc);
    drop(db);
    let reopened = TemporaryDatabase::create(&path, |path| Database::open(path)).expect("reopen");
    assert_eq!(
        node_count(&reopened),
        baseline + 1,
        "reopen confirms the deadline-tripped target never applied"
    );
}

// ---- 6. A client disconnect during commit preserves the definitive outcome -----------------------

#[tokio::test]
async fn grpc_disconnect_during_commit_preserves_definitive_outcome() {
    const MARKER: &str = "GrpcDisconnectCommitMarker";
    let path = tmp_path("grpc-disconnect-commit");
    let _g = TempPath(path.clone());
    let (db, plan) = open_gated_backend(&path);
    let baseline = node_count(&db);
    let session = crate::querylog_capture::begin_session();

    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let pre_drive = std::sync::Arc::new(Latch::new(arrived_tx));
    let (completed_tx, completed_rx) = std::sync::mpsc::channel::<()>();
    let hook = WriterHook {
        pre_drive_latch: Some(std::sync::Arc::clone(&pre_drive)),
        completed: Some(completed_tx),
        ..WriterHook::default()
    };
    let svc = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        hook,
    )
    .expect("start hooked service");
    let adapter = grpc_adapter(&svc);

    let mut stream = run_stream(
        &adapter,
        grpc_run(&format!("CREATE (:{MARKER})"), proto::ExecutionMode::Write),
    )
    .await
    .expect("run returns a deferred stream");
    // The first poll dispatches the write onto the writer lane, awaiting its terminal.
    assert!(
        poll_next_once(&mut stream).is_pending(),
        "the write is dispatched, awaiting its terminal"
    );
    arrived_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the writer parks pre-drive");

    // Arm only after the pre-drive arrival, then release the drive into the neutral barrier.
    plan.arm_blocked_commit();
    pre_drive.open();
    if !wait_until(|| plan.blocked_commit_arrivals() > 0) {
        plan.release_blocked_commit();
        panic!("the write never reached the in-commit page-write barrier");
    }

    // Client disconnect: dropping the stream drops the deferred dispatch future, firing the write's
    // cancel-on-drop — but the only pre-commit check is already behind us, so the commit completes and
    // the sender observes disconnect.
    drop(stream);
    plan.release_blocked_commit();
    completed_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the disconnected in-flight writer job completes");
    assert_eq!(svc.active_writes(), 0, "the writer returned to idle");

    // The server recorded the DEFINITIVE outcome: committed, delivered=false — never `OutcomeUnknown`.
    let captured = session.events();
    let querylog = marker_querylog(&captured, MARKER);
    let request_id = querylog
        .get("request_id")
        .expect("the write query-log carries a request_id");
    let outcome = write_outcome_for_request(&captured, request_id);
    assert_eq!(outcome.get("status").map(String::as_str), Some("committed"));
    assert_eq!(outcome.get("delivered").map(String::as_str), Some("false"));

    // Only reopened data is authoritative once the client is gone: the row landed.
    drop(adapter);
    drop(svc);
    drop(db);
    let reopened = TemporaryDatabase::create(&path, |path| Database::open(path))
        .expect("reopen after disconnected commit");
    assert_eq!(
        node_count(&reopened),
        baseline + 1,
        "reopened data proves the disconnected in-flight commit landed"
    );
}

// ---- 7. fsync completion is not bounded by the transport deadline --------------------------------

#[tokio::test]
async fn grpc_fsync_completion_is_not_bounded_by_transport_deadline() {
    let path = tmp_path("grpc-fsync-deadline");
    let _g = TempPath(path.clone());
    let (db, plan) = open_gated_backend(&path);
    let baseline = node_count(&db);

    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let pre_drive = std::sync::Arc::new(Latch::new(arrived_tx));
    let hook = WriterHook {
        pre_drive_latch: Some(std::sync::Arc::clone(&pre_drive)),
        ..WriterHook::default()
    };
    let svc = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        hook,
    )
    .expect("start hooked service");
    let adapter = grpc_adapter(&svc);

    // Progressive grpc-timeout: keep the deadline live through the pre-commit check (proven by the
    // commit's own arrival at the barrier), then let it expire while the durable commit is in flight.
    // A too-small timeout that expires before the pre-commit check simply retries with a larger one.
    let mut timeout_ms = 50u64;
    let mut proven = false;
    for _attempt in 0..8u32 {
        pre_drive.rearm();
        let attempt_start = Instant::now();
        let mut req = grpc_run("CREATE (:GrpcFsync)", proto::ExecutionMode::Write);
        req.metadata_mut().insert(
            "grpc-timeout",
            tonic::metadata::MetadataValue::try_from(format!("{timeout_ms}m"))
                .expect("valid timeout"),
        );
        // The deferred write dispatches on the first stream poll (finding-1: execution runs during body
        // streaming, so on the REAL listener it is OUTSIDE tonic's GrpcTimeout race; here, direct-drive,
        // the deadline is enforced ONLY by the writer lane). A terminal item observed while busy-polling
        // is CAPTURED so it is not lost/re-polled.
        let mut stream = run_stream(&adapter, req)
            .await
            .expect("run returns a deferred stream");
        assert!(
            poll_next_once(&mut stream).is_pending(),
            "the write is dispatched"
        );

        // Wait for the pre-drive park OR an early terminal (gate-origin timeout).
        let mut parked = false;
        let mut early: Option<Result<proto::RowBatch, tonic::Status>> = None;
        wait_until(|| {
            if arrived_rx.try_recv().is_ok() {
                parked = true;
                return true;
            }
            match poll_next_once(&mut stream) {
                Poll::Ready(item) => {
                    early = item;
                    true
                }
                Poll::Pending => false,
            }
        });
        if !parked {
            let err = early
                .expect("a gate-origin terminal item")
                .expect_err("a gate-origin timeout is a failure Status");
            assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
            assert_eq!(
                node_count(&db),
                baseline,
                "no mutation on the gate-origin-timeout attempt"
            );
            timeout_ms *= 2;
            continue;
        }

        // Parked pre-drive with a live deadline: arm the barrier, release the drive.
        plan.arm_blocked_commit();
        pre_drive.open();

        // Wait for the commit's arrival at the barrier (the pre-commit check passed) OR an early
        // terminal (a commit-precheck timeout → retry larger).
        let mut reached_commit = false;
        wait_until(|| {
            if plan.blocked_commit_arrivals() >= 1 {
                reached_commit = true;
                return true;
            }
            match poll_next_once(&mut stream) {
                Poll::Ready(item) => {
                    early = item;
                    true
                }
                Poll::Pending => false,
            }
        });
        if !reached_commit {
            plan.release_blocked_commit();
            let err = early
                .expect("a commit-precheck terminal item")
                .expect_err("a commit-precheck timeout is a failure Status");
            assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
            assert_eq!(
                node_count(&db),
                baseline,
                "no durable mutation on the precheck-timeout attempt"
            );
            timeout_ms *= 2;
            continue;
        }

        // The pre-commit check passed and the commit is blocked at the barrier. Let the transport
        // deadline expire while the commit is in flight, then release: the commit must NOT be
        // interrupted or turned into a DeadlineExceeded.
        while attempt_start.elapsed() < Duration::from_millis(timeout_ms) {
            std::hint::spin_loop();
        }
        plan.release_blocked_commit();
        // A committed write yields one terminal batch (WriteResult or, if detail can't encode,
        // Committed) — never a DeadlineExceeded Status.
        let terminal = stream
            .next()
            .await
            .expect("a committed terminal item")
            .expect("an in-flight durable commit is never turned into a transport timeout");
        assert!(
            matches!(
                terminal.body,
                Some(proto::row_batch::Body::WriteResult(_))
                    | Some(proto::row_batch::Body::Committed(_))
            ),
            "the committed write yields a terminal WriteResult/Committed, got {:?}",
            terminal.body
        );
        proven = true;
        break;
    }
    assert!(
        proven,
        "never reached an in-flight commit with a live pre-commit deadline (after retries)"
    );

    assert_eq!(
        node_count(&db),
        baseline + 1,
        "the write is durably committed despite the transport deadline expiring during fsync"
    );
    drop(adapter);
    drop(svc);
    drop(db);
    let reopened = TemporaryDatabase::create(&path, |path| grax::Database::open(path))
        .expect("reopen the committed database");
    assert_eq!(
        node_count(&reopened),
        baseline + 1,
        "reopen shows the durably committed row"
    );
}

// ---- 8. The response batch + its reservation are retained until yielded, released on drop --------

#[tokio::test]
async fn grpc_response_batch_reservation_lifetime() {
    // EXACTLY ONE engine batch: N < SERVER_READ_BATCH_ROWS (1024) so the drive emits a single batch and
    // NO second batch can ever be queued in the channel to mask an early release of the retained batch.
    // A small adapter response cap splits that one batch across several protobuf Rows messages, so after
    // the FIRST Rows message rows genuinely REMAIN unyielded in the retained batch (ADR-058).
    const N: u64 = 800;
    const MAX_MESSAGE_BYTES: usize = 256;
    const SLOW: Duration = Duration::from_millis(250);
    let path = tmp_path("grpc-reservation-lifetime");
    let _g = TempPath(path.clone());
    let db = quiesced_db(&path);
    seed_people(&db, N);
    let config = ServerConfig {
        max_read_concurrency: 1,
        max_inflight_reads: 1,
        batch_channel_capacity: 1,
        slow_client_timeout: SLOW,
        ..ServerConfig::default()
    };
    let svc = ExecutionService::start(db.clone(), config).expect("start service");
    let baseline_output = svc
        .governor()
        .in_use_by(grax_core::MemoryOwner::OutputChannel);
    let baseline_snap = db.storage().open_read_txn_count();
    let adapter = GrpcAdapter::new(
        svc.clone(),
        GrpcConfig {
            max_response_message_bytes: MAX_MESSAGE_BYTES,
            ..GrpcConfig::default()
        },
    );

    // Independently measure this config's channel-slot-only charge via a zero-row control: once its
    // producer exits, the live handle owns the slot reservation but NO retained RowBatch payload.
    let mut control = svc
        .execute_read("MATCH (p:Person) RETURN p LIMIT 0".into(), HashMap::new())
        .await
        .expect("zero-row control starts");
    assert!(
        wait_until(
            || svc.active_reads() == 0 && db.storage().open_read_txn_count() == baseline_snap
        ),
        "the zero-row control producer finishes while its handle retains admission"
    );
    let slot_only = svc
        .governor()
        .in_use_by(grax_core::MemoryOwner::OutputChannel)
        .checked_sub(baseline_output)
        .expect("the live control cannot reduce OutputChannel below baseline");
    assert!(slot_only > 0, "capacity 1 reserves a nonzero channel slot");
    assert!(control
        .next_batch()
        .await
        .expect("clean control terminal")
        .is_none());
    assert!(
        wait_until(|| svc
            .governor()
            .in_use_by(grax_core::MemoryOwner::OutputChannel)
            == baseline_output),
        "consuming the control terminal returns OutputChannel to baseline"
    );
    drop(control);

    // An ENTITY read (Person nodes) so the single batch carries a nonzero name reservation on top of
    // the slot; the small cap forces that one batch to split into multiple Rows messages.
    let mut request = grpc_run("MATCH (p:Person) RETURN p", proto::ExecutionMode::Read);
    // The stream is left unread for as long as the test looks at it: it must not be released.
    let progress = Arc::new(Progress::default());
    progress.hold(true);
    request.extensions_mut().insert(progress);
    let response = adapter.run(request).await.expect("the entity read admits");
    // The producer emits exactly ONE batch (N < 1024), so nothing else can be queued behind it.
    let mut stream = response.into_inner();
    // Header, then the FIRST of several Rows messages for the single retained batch. Because the batch
    // splits, rows REMAIN unyielded in `current`, so its OutputChannel name reservation is genuinely
    // still held (not merely the trailing post-last-row retention).
    assert!(matches!(
        next_ok(&mut stream).await.body,
        Some(proto::row_batch::Body::Header(_))
    ));
    assert!(matches!(
        next_ok(&mut stream).await.body,
        Some(proto::row_batch::Body::Rows(_))
    ));
    // The retained batch keeps OutputChannel STRICTLY ABOVE the slot-only charge — retained payload
    // that no queued second batch could account for (there is no second batch).
    assert!(
        svc.governor()
            .in_use_by(grax_core::MemoryOwner::OutputChannel)
            > baseline_output + slot_only,
        "the current batch + its name reservation are retained above the slot-only charge while rows remain"
    );

    // Dropping the stream releases the retained batch (and the handle lease) back to baseline.
    drop(stream);
    // The producer holds its database share until just before it returns its permit.
    assert!(
        wait_until(|| svc.active_reads() == 0),
        "dropping the stream ends the producer"
    );
    assert!(
        wait_until(|| svc
            .governor()
            .in_use_by(grax_core::MemoryOwner::OutputChannel)
            == baseline_output),
        "dropping the stream releases the retained batch reservation"
    );

    drop(svc);
}

// ---- 9. A single oversize value returns ResponseBufferOverflow -----------------------------------

#[tokio::test]
async fn grpc_single_oversize_value_returns_response_buffer_overflow() {
    let path = tmp_path("grpc-oversize-value");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let config = ServerConfig {
        max_batch_bytes: 64, // the effective per-message cap
        ..ServerConfig::default()
    };
    let svc = ExecutionService::start(db.clone(), config).expect("start service");
    let adapter = grpc_adapter(&svc);

    // A single string value far larger than the 64-byte effective per-message cap.
    let request = GrpcRequest::new(proto::RunRequest {
        format_version: WIRE_VERSION.0,
        statement: "RETURN $p AS v".to_owned(),
        parameters: vec![proto::Parameter {
            name: "p".to_owned(),
            value: Some(proto::Value {
                kind: Some(proto::value::Kind::StringValue("x".repeat(4096))),
            }),
        }],
        mode: proto::ExecutionMode::Read as i32,
        query_handle: Some(proto::wire_query_handle_to_proto(&next_query_handle())),
        ..Default::default()
    });
    let response = adapter
        .run(request)
        .await
        .expect("the read admits and delivers columns");
    let mut stream = response.into_inner();
    assert!(matches!(
        next_ok(&mut stream).await.body,
        Some(proto::row_batch::Body::Header(_))
    ));
    // The single oversize row cannot fit its own bounded message → a ResponseBufferOverflow Status.
    let status = stream
        .next()
        .await
        .expect("a terminal item")
        .expect_err("a single oversize value overflows");
    assert_eq!(
        status.code(),
        tonic::Code::ResourceExhausted,
        "ResponseBufferOverflow maps to ResourceExhausted"
    );
    // The stable code is confirmed via the sanitized details payload.
    let detail = proto::ErrorDetail::decode(status.details()).expect("decode ErrorDetail");
    let code = proto::ErrorCode::try_from(detail.code).expect("known error code");
    assert_eq!(
        proto::proto_error_code_to_wire(code).expect("lossless"),
        WireErrorCode::ResponseBufferOverflow,
    );
    assert!(stream.next().await.is_none(), "the errored stream ends");

    // The producer holds its database share until just before it returns its permit.
    assert!(
        wait_until(|| svc.active_reads() == 0),
        "the abandoned read ends its producer"
    );
    drop(svc);
}

// ---- 10. Correlation: exactly one access event, joined by request id, no statement/params --------

#[tokio::test]
async fn grpc_correlation_emits_one_access_event() {
    const MARKER: &str = "GrpcCorrelationMarker192";
    const ERR_STMT_MARKER: &str = "GrpcCorrelationErrStmt";
    let path = tmp_path("grpc-correlation");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let session = crate::querylog_capture::begin_session();
    let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
    let adapter = grpc_adapter(&svc);

    // Find the single access event for `request_id` and assert the D12 fields common to both cases.
    fn access_for(captured: &[CapturedEvent], request_id: &str) -> CapturedEvent {
        let matching: Vec<CapturedEvent> = captured
            .iter()
            .filter(|event| {
                event.get(TARGET_KEY).is_some_and(|t| t == TARGET_ACCESS)
                    && event.get("request_id").is_some_and(|id| id == request_id)
            })
            .cloned()
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "exactly one access event for {request_id}: {matching:?}"
        );
        let event = matching.into_iter().next().unwrap();
        assert_eq!(
            event.get("rpc").map(String::as_str),
            Some("Run"),
            "rpc field"
        );
        assert_eq!(
            event.get("transport").map(String::as_str),
            Some("grpc"),
            "transport field"
        );
        assert!(event.contains_key("latency_us"), "latency field is present");
        event
    }

    // ---- SUCCESS: a read whose statement carries a unique LABEL marker (labels survive normalization,
    //      only literals are redacted), so its query-log line is isolable and joins by request id. -----
    let response = adapter
        .run(grpc_run(
            &format!("MATCH (n:{MARKER}) RETURN n"),
            proto::ExecutionMode::Read,
        ))
        .await
        .expect("the read runs");
    let ok_id = response
        .metadata()
        .get("x-request-id")
        .expect("x-request-id metadata is present on the success response")
        .to_str()
        .expect("ascii request id")
        .to_owned();
    assert!(!ok_id.is_empty(), "the correlation id is non-empty");
    // Drive the stream to completion, then drop → the deferred success access event fires exactly once.
    let mut stream = response.into_inner();
    while let Some(item) = stream.next().await {
        item.expect("stream item ok");
    }
    drop(stream);

    // ---- ERROR: an unsupported format version → a pre-execution adapter error mapping to the stable
    //      Grax code UnsupportedVersion (gRPC FailedPrecondition). ------------------------------------
    let bad = proto::RunRequest {
        format_version: WIRE_VERSION.0 + 1,
        statement: format!("RETURN 1 AS {ERR_STMT_MARKER}"),
        parameters: vec![],
        mode: proto::ExecutionMode::Read as i32,
        ..Default::default()
    };
    let err_status = match adapter.run(GrpcRequest::new(bad)).await {
        Err(status) => status,
        Ok(_) => panic!("an unsupported format version must be rejected"),
    };
    assert_eq!(
        err_status.code(),
        tonic::Code::FailedPrecondition,
        "UnsupportedVersion maps to FailedPrecondition"
    );
    let err_id = err_status
        .metadata()
        .get("x-request-id")
        .expect("x-request-id metadata is present on the error Status")
        .to_str()
        .expect("ascii request id")
        .to_owned();
    assert_ne!(
        err_id, ok_id,
        "the two requests have distinct correlation ids"
    );

    let captured = session.events();

    // Success event: gRPC status Ok, NO Grax code, lane read, and no statement/param leak.
    let ok_status = (tonic::Code::Ok as i32).to_string();
    let ok_event = access_for(&captured, &ok_id);
    assert_eq!(
        ok_event.get("status").map(String::as_str),
        Some(ok_status.as_str()),
        "the success gRPC status is Ok"
    );
    assert_eq!(
        ok_event.get("code").map(String::as_str),
        Some("None"),
        "the success event carries no stable Grax code"
    );
    assert_eq!(
        ok_event.get("lane").map(String::as_str),
        Some("read"),
        "the success lane is read"
    );
    for (field, value) in &ok_event {
        assert!(
            !field.contains(MARKER) && !value.contains(MARKER),
            "the success access event leaked the statement marker: {field}={value:?}"
        );
    }
    // The query-log line for the success statement joins the access event by the same request id.
    let querylog = marker_querylog(&captured, MARKER);
    assert_eq!(
        querylog.get("request_id").map(String::as_str),
        Some(ok_id.as_str()),
        "the query-log line joins the access event by request_id"
    );

    // Error event: gRPC status FailedPrecondition, the STABLE Grax code UnsupportedVersion, lane none,
    // and no statement/param leak.
    let err_grpc_status = (tonic::Code::FailedPrecondition as i32).to_string();
    let err_event = access_for(&captured, &err_id);
    assert_eq!(
        err_event.get("status").map(String::as_str),
        Some(err_grpc_status.as_str()),
        "the error gRPC status is FailedPrecondition"
    );
    assert!(
        err_event
            .get("code")
            .is_some_and(|c| c.contains("UnsupportedVersion")),
        "the error event carries the stable Grax code (present on error): {:?}",
        err_event.get("code")
    );
    assert_eq!(
        err_event.get("lane").map(String::as_str),
        Some("none"),
        "a pre-execution error reports no lane"
    );
    for (field, value) in &err_event {
        assert!(
            !field.contains("RETURN")
                && !value.contains("RETURN")
                && !field.contains(ERR_STMT_MARKER)
                && !value.contains(ERR_STMT_MARKER),
            "the error access event leaked statement text: {field}={value:?}"
        );
    }

    drop(svc);
}

// ---- BLOCKING-1 (reviewer): response caps enforced on Header / Schema / Health -------------------
// (The Complete shape is unit-tested directly in `grpc.rs::tests`, being structurally unreachable via
// a real read — a Complete is always smaller than the Header/Rows that precede it.)

/// Assert a Status is a sanitized, correlated `ResponseBufferOverflow`.
fn assert_overflow_status(status: &tonic::Status) {
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert_eq!(
        status.message(),
        ErrorCode::ResponseBufferOverflow.public_message(),
        "the overflow message is the sanitized public message"
    );
    let detail = proto::ErrorDetail::decode(status.details()).expect("decode ErrorDetail");
    let code = proto::ErrorCode::try_from(detail.code).expect("known error code");
    assert_eq!(
        proto::proto_error_code_to_wire(code).expect("lossless"),
        WireErrorCode::ResponseBufferOverflow,
    );
    assert!(
        status.metadata().get("x-request-id").is_some(),
        "the overflow Status is correlated with x-request-id"
    );
}

#[tokio::test]
async fn grpc_response_caps_enforced_on_header_schema_health() {
    // (Header) A read whose long column alias exceeds a tiny EFFECTIVE Run cap
    // (min(max_response_message_bytes, service.max_batch_bytes())) → the Header itself overflows.
    {
        let path = tmp_path("grpc-cap-header");
        let _g = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let config = ServerConfig {
            max_batch_bytes: 8,
            ..ServerConfig::default()
        };
        // Hold the producer immediately after it publishes the columns. Without this rendezvous the
        // trivial `RETURN 1` may finish and truthfully win the terminal arbiter with `Clean` before
        // the transport has a chance to reject the Header. That scheduling-dependent outcome does
        // not exercise the assertion below, which specifically proves that a response-cap failure
        // wins over a still-live producer and is never mislabeled as Disconnect.
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let hold = Arc::new(CapLatch::new(arrived_tx));
        let mut read_hook = TestHook::default();
        read_hook.latch = Some(Arc::clone(&hold));
        let svc = ExecutionService::start_with_test_hooks(
            db.clone(),
            config,
            read_hook,
            WriterHook::default(),
        )
        .expect("start hooked service");
        let _open_hold = OpenCapLatchOnDrop(Arc::clone(&hold));
        let adapter = grpc_adapter(&svc); // default 10 MiB response cap; effective = min(10MiB, 8) = 8
        let query_handle = next_query_handle();
        let mut request = grpc_run(
            "RETURN 1 AS a_column_alias_far_longer_than_eight_bytes",
            proto::ExecutionMode::Read,
        );
        request.get_mut().query_handle = Some(proto::wire_query_handle_to_proto(&query_handle));
        let response = adapter
            .run(request)
            .await
            .expect("the read admits and delivers columns");
        let mut stream = response.into_inner();
        let status = stream
            .next()
            .await
            .expect("an item")
            .expect_err("the Header over the tiny cap overflows, never an oversized frame");
        assert_overflow_status(&status);
        assert!(stream.next().await.is_none(), "the errored stream ends");
        arrived_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the producer is still live at the post-columns hold");
        let query_handle = QueryHandle::from_wire(query_handle);
        assert_eq!(
            svc.query_terminal_for_test(&query_handle),
            Some(QueryTerminalOutcome::Error(
                ErrorCode::ResponseBufferOverflow
            )),
            "server response-cap failure is an Error outcome, never Disconnect"
        );
        hold.open();
        assert!(
            wait_until(|| {
                svc.active_reads() == 0
                    && svc.query_state_for_test(&query_handle) == QueryEntryState::Retained
            }),
            "the response-cap-overflowed read releases its claim before service/database cleanup"
        );
        drop(svc);
    }
    // (Schema) A seeded schema whose response exceeds a tiny response-message cap → overflow.
    {
        let path = tmp_path("grpc-cap-schema");
        let _g = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed_people(&db, 1); // interns the Person label + name propkey → a non-trivial schema
        let write = db.storage().begin_write().expect("begin schema expansion");
        write
            .intern_label("AResponseCapExpansionLabel")
            .expect("intern long label");
        write.commit().expect("commit schema expansion");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let adapter = GrpcAdapter::new(
            svc.clone(),
            GrpcConfig {
                max_response_message_bytes: proto::committed_row_batch_encoded_len(),
                ..GrpcConfig::default()
            },
        );
        let status = adapter
            .schema(GrpcRequest::new(proto::AdminRequest {
                format_version: WIRE_VERSION.0,
            }))
            .await
            .expect_err("the schema over the tiny cap overflows");
        assert_overflow_status(&status);
        drop(svc);
    }
    // (Health) S3a-d's six live capability facts make health a genuinely variable-size response.
    // The dedicated health ceiling bounds it internally, while this deliberately tiny configured
    // whole-message cap remains an additional gRPC transport backstop and must reject it.
    {
        let path = tmp_path("grpc-cap-health");
        let _g = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let adapter = GrpcAdapter::new(
            svc.clone(),
            GrpcConfig {
                max_response_message_bytes: proto::committed_row_batch_encoded_len(),
                ..GrpcConfig::default()
            },
        );
        let status = adapter
            .health(GrpcRequest::new(proto::AdminRequest {
                format_version: WIRE_VERSION.0,
            }))
            .await
            .expect_err("live capability health exceeds the tiny gRPC outer cap");
        assert_overflow_status(&status);
        drop(svc);
    }
}

// ---- BLOCKING-2 (reviewer): a read whose deadline expires WHILE QUEUED for the permit reclaims ----
// Distinct from `grpc_deadline_before_read_columns_reclaims_admission` (which holds the permit and
// trips in the first-event handshake): here the read never acquires the permit at all.

#[tokio::test]
async fn grpc_deadline_while_queued_for_permit_reclaims_admission() {
    let path = tmp_path("grpc-deadline-queued");
    let _g = TempPath(path.clone());
    let db = quiesced_db(&path);
    seed_people(&db, 3);

    // Hold read A before columns (holding the ONLY execution permit + its snapshot).
    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let hold = std::sync::Arc::new(CapLatch::new(arrived_tx));
    let mut read_hook = TestHook::default();
    read_hook.pre_columns_hold = Some(std::sync::Arc::clone(&hold));
    let config = ServerConfig {
        max_read_concurrency: 1, // one permit — A holds it, B must queue
        max_inflight_reads: 2,   // but two inflight slots — B can admit and queue
        ..ServerConfig::default()
    };
    let svc = ExecutionService::start_with_test_hooks(
        db.clone(),
        config,
        read_hook,
        WriterHook::default(),
    )
    .expect("start hooked service");
    let baseline_snap = db.storage().open_read_txn_count();
    let adapter = grpc_adapter(&svc);

    // A: no deadline; parks pre-columns holding the only permit.
    let mut a_stream = run_stream(
        &adapter,
        grpc_run(
            "MATCH (p:Person) RETURN p.name AS name",
            proto::ExecutionMode::Read,
        ),
    )
    .await
    .expect("A stream");
    // The first poll dispatches A: it acquires the only permit and stalls at the pre-columns hold.
    assert!(
        poll_next_once(&mut a_stream).is_pending(),
        "A dispatched, awaiting columns"
    );
    arrived_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("A holds the only execution permit at the pre-columns hold");

    // B: a short deadline; admits (the 2nd inflight slot) then QUEUES for the permit A holds.
    let mut b_req = grpc_run(
        "MATCH (p:Person) RETURN p.name AS name",
        proto::ExecutionMode::Read,
    );
    b_req.metadata_mut().insert(
        "grpc-timeout",
        tonic::metadata::MetadataValue::from_static("100m"), // 100 ms
    );
    let mut b_stream = run_stream(&adapter, b_req).await.expect("B stream");
    // The first poll admits B (the 2nd inflight slot) and queues it for the permit A holds.
    assert!(
        poll_next_once(&mut b_stream).is_pending(),
        "B admitted and is queued for the execution permit"
    );
    assert!(
        svc.read_queue_depth() >= 1,
        "B is queued for the permit (held by A), not yet executing"
    );

    // B's deadline expires WHILE QUEUED — before it ever acquires the permit or opens a snapshot →
    // DeadlineExceeded, with its admission (inflight slot + queue) reclaimed.
    let b_err = b_stream
        .next()
        .await
        .expect("a B terminal item")
        .expect_err("B's queued deadline is a DeadlineExceeded Status");
    assert_eq!(b_err.code(), tonic::Code::DeadlineExceeded);
    assert!(
        wait_until(|| svc.read_queue_depth() == 0),
        "the queue-timed-out read left the admission queue"
    );
    assert_eq!(
        svc.active_reads(),
        1,
        "only A holds a permit; the queued B never acquired one"
    );
    assert_eq!(
        db.storage().open_read_txn_count(),
        baseline_snap + 1,
        "B opened no snapshot while queued (only A's snapshot is open)"
    );

    // Release A → all admission reclaims.
    hold.open();
    drop(a_stream);
    assert!(
        wait_until(
            || svc.active_reads() == 0 && db.storage().open_read_txn_count() == baseline_snap
        ),
        "releasing A reclaims all admission"
    );
    drop(svc);
}

// ---- BLOCKING-2 (reviewer): D7 deadline enforcement in the three previously-missing places ---------

/// (a) A read that STALLS mid-stream (producer held after columns, no batch) must still hit its
/// deadline: the RunStream's armed timer wakes the stream at expiry → a terminal `Reason(Deadline)`,
/// never a hang or a clean EOF.
#[tokio::test]
async fn grpc_read_deadline_fires_on_mid_stream_stall() {
    let path = tmp_path("grpc-midstream-deadline");
    let _g = TempPath(path.clone());
    let db = quiesced_db(&path);
    seed_people(&db, 3);

    // Hold the producer AFTER it publishes columns (in-drive), so the handle returns but the stream
    // then stalls waiting for a first batch that never comes.
    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let latch = std::sync::Arc::new(CapLatch::new(arrived_tx));
    let mut read_hook = TestHook::default();
    read_hook.latch = Some(std::sync::Arc::clone(&latch));
    let svc = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        read_hook,
        WriterHook::default(),
    )
    .expect("start hooked service");
    let baseline_snap = db.storage().open_read_txn_count();
    let adapter = grpc_adapter(&svc);

    let query_handle = next_query_handle();
    let mut req = grpc_run(
        "MATCH (p:Person) RETURN p.name AS name",
        proto::ExecutionMode::Read,
    );
    req.get_mut().query_handle = Some(proto::wire_query_handle_to_proto(&query_handle));
    req.metadata_mut().insert(
        "grpc-timeout",
        tonic::metadata::MetadataValue::from_static("100m"),
    );
    // The first poll dispatches: columns publish before the latch → the handle returns as the Header,
    // and the producer then stalls at the in-drive latch (after columns, no batch).
    let mut stream = run_stream(&adapter, req)
        .await
        .expect("run returns a deferred stream");
    assert!(matches!(
        next_ok(&mut stream).await.body,
        Some(proto::row_batch::Body::Header(_))
    ));
    arrived_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the producer stalled at the in-drive latch (after columns, no batch)");
    // The next poll waits for a batch that never comes; the armed timer wakes the stream at expiry
    // and projects the authority's winning Deadline reason through the existing terminal carrier.
    let batch = next_ok(&mut stream).await;
    latch.open();
    let Some(proto::row_batch::Body::Terminal(terminal)) = batch.body else {
        panic!("a mid-stream deadline must produce a terminal envelope");
    };
    let envelope =
        proto::proto_to_terminal_envelope(&terminal).expect("decode the projected terminal");
    assert_eq!(
        envelope.handle,
        Some(query_handle.clone()),
        "the terminal carries the admitted query handle"
    );
    assert_eq!(
        envelope.effective_deadline,
        Some(grax_wire::WireEffectiveDeadline {
            timeout_ms: 100,
            clamped: false,
        }),
        "the terminal carries the effective gRPC deadline policy"
    );
    assert_eq!(
        envelope.body,
        WireTerminalBody::Reason {
            reason: grax_wire::WireTerminalReason::Deadline,
            stats: grax_wire::WireTerminalStats { rows_returned: 0 },
        },
        "the mid-stream deadline has a truthful terminal reason"
    );
    assert_eq!(
        svc.query_terminal_for_test(&crate::query_registry::QueryHandle::from_wire(query_handle)),
        Some(crate::query_registry::QueryTerminalOutcome::Reason(
            grax_wire::WireTerminalReason::Deadline
        ))
    );
    assert!(stream.next().await.is_none(), "the terminal stream ends");

    // The deadline dropped the handle (cancels the producer); the already-open latch lets it finish.
    drop(stream);
    assert!(
        wait_until(
            || svc.active_reads() == 0 && db.storage().open_read_txn_count() == baseline_snap
        ),
        "the deadline-tripped stream reclaims admission once the producer finishes"
    );
    drop(svc);
}

/// Owner cancellation and internal administrative termination both win before a producer's delayed
/// Clean publication. Their gRPC terminals preserve the distinct reason through the same shared
/// projector HTTP uses while retaining the one existing `Cancelled` external-code family.
#[tokio::test]
async fn grpc_read_cause_terminals_preserve_owner_and_administrative_reasons() {
    type Claim = fn(&Arc<ExecutionService>, &QueryHandle);
    let cases: [(&str, grax_wire::WireTerminalReason, Claim); 2] = [
        (
            "owner-cancel",
            grax_wire::WireTerminalReason::Cancelled,
            |service, handle| {
                service
                    .cancel_query(handle)
                    .expect("owner cancels live query");
            },
        ),
        (
            "administrative-termination",
            grax_wire::WireTerminalReason::AdministrativeTermination,
            |service, handle| {
                assert_eq!(
                    service
                        .administratively_terminate_query_for_test(handle)
                        .expect("live administrative target"),
                    Some(QueryTerminalClaimResult::Won)
                );
            },
        ),
    ];

    for (tag, reason, claim) in cases {
        let path = tmp_path(&format!("grpc-{tag}-terminal"));
        let _path = TempPath(path.clone());
        let db = TemporaryDatabase::create(&path, |path| Database::create(path))
            .expect("create database");
        seed_people(&db, 1);
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let hold = Arc::new(CapLatch::new(arrived_tx));
        let mut read_hook = TestHook::default();
        read_hook.pre_terminal_hold = Some(Arc::clone(&hold));
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
        )
        .expect("start service");
        let _open_hold = OpenCapLatchOnDrop(Arc::clone(&hold));
        let adapter = grpc_adapter(&service);
        let query_handle = next_query_handle();
        let handle = QueryHandle::from_wire(query_handle.clone());
        let mut request = grpc_run(
            "MATCH (p:Person) RETURN p.name AS name",
            proto::ExecutionMode::Read,
        );
        request.get_mut().query_handle = Some(proto::wire_query_handle_to_proto(&query_handle));
        let mut stream = run_stream(&adapter, request)
            .await
            .expect("run returns a deferred stream");
        assert!(matches!(
            next_ok(&mut stream).await.body,
            Some(proto::row_batch::Body::Header(_))
        ));
        assert!(matches!(
            next_ok(&mut stream).await.body,
            Some(proto::row_batch::Body::Rows(_))
        ));
        arrived_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("producer parks before its own clean terminal");

        claim(&service, &handle);
        hold.open();

        let batch = next_ok(&mut stream).await;
        let Some(proto::row_batch::Body::Terminal(terminal)) = batch.body else {
            panic!("{tag}: expected a terminal envelope");
        };
        let envelope =
            proto::proto_to_terminal_envelope(&terminal).expect("decode projected terminal");
        assert_eq!(envelope.handle, Some(query_handle), "{tag}: handle");
        assert_eq!(
            envelope.effective_deadline,
            Some(grax_wire::WireEffectiveDeadline {
                timeout_ms: 30_000,
                clamped: false,
            }),
            "{tag}: effective default deadline"
        );
        assert_eq!(
            envelope.body,
            WireTerminalBody::Reason {
                reason,
                stats: grax_wire::WireTerminalStats { rows_returned: 1 },
            },
            "{tag}: the winning reason survives gRPC projection"
        );
        assert_eq!(
            service.query_terminal_for_test(&handle),
            Some(QueryTerminalOutcome::Reason(reason)),
            "{tag}: the terminal matches authority"
        );
        assert!(stream.next().await.is_none(), "{tag}: terminal then EOF");
    }
}

/// A control cause that wins while a read-class dispatch has a completed-but-unpublished result
/// must wake the terminal waiter before that stale success can escape.
#[tokio::test]
async fn grpc_dispatch_cause_winner_prevents_stale_success() {
    type Claim = fn(&Arc<ExecutionService>, &QueryHandle);
    let cases: [(&str, grax_wire::WireTerminalReason, Claim); 2] = [
        (
            "owner-cancel",
            grax_wire::WireTerminalReason::Cancelled,
            |service, handle| {
                service
                    .cancel_query(handle)
                    .expect("owner cancels the live dispatch");
            },
        ),
        (
            "administrative-termination",
            grax_wire::WireTerminalReason::AdministrativeTermination,
            |service, handle| {
                assert_eq!(
                    service
                        .administratively_terminate_query_for_test(handle)
                        .expect("live administrative target"),
                    Some(QueryTerminalClaimResult::Won)
                );
            },
        ),
    ];

    for (tag, reason, claim) in cases {
        let path = tmp_path(&format!("grpc-dispatch-{tag}-wins"));
        let _path = TempPath(path.clone());
        let db = TemporaryDatabase::create(&path, |path| Database::create(path))
            .expect("create database");
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
        let hold = Arc::new(CapLatch::new(arrived_tx));
        let mut read_hook = TestHook::default();
        read_hook.dispatch_pre_terminal_hold = Some(Arc::clone(&hold));
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
        )
        .expect("start service");
        let _open_hold = OpenCapLatchOnDrop(Arc::clone(&hold));
        let adapter = grpc_adapter(&service);
        let query_handle = next_query_handle();
        let handle = QueryHandle::from_wire(query_handle.clone());
        let mut request = grpc_run(
            "EXPLAIN MATCH (p:Person) RETURN p.name AS name",
            proto::ExecutionMode::Auto,
        );
        request.get_mut().query_handle = Some(proto::wire_query_handle_to_proto(&query_handle));
        let mut stream = run_stream(&adapter, request)
            .await
            .expect("run returns a deferred stream");

        assert!(
            poll_next_once(&mut stream).is_pending(),
            "{tag}: dispatch waits at its pre-publication hold"
        );
        arrived_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("dispatch computed success before terminal publication");
        claim(&service, &handle);
        hold.open();

        let status = stream
            .next()
            .await
            .expect("cause winner resolves the stream")
            .expect_err("a stale successful dispatch result must not escape");
        assert_eq!(
            status.code(),
            tonic::Code::Cancelled,
            "{tag}: external code family"
        );
        assert_eq!(
            service.query_terminal_for_test(&handle),
            Some(QueryTerminalOutcome::Reason(reason)),
            "{tag}: the cause remains terminal truth"
        );
        assert!(stream.next().await.is_none(), "{tag}: error then EOF");
    }
}

/// Default and clamped policy snapshots remain present on a gRPC read's otherwise-clean terminal.
#[tokio::test]
async fn grpc_clean_terminals_project_default_and_clamped_effective_deadlines() {
    let cases = [
        ("default", None, 30_000, false),
        ("clamped", Some(300_001), 300_000, true),
    ];

    for (tag, requested_deadline, timeout_ms, clamped) in cases {
        let path = tmp_path(&format!("grpc-clean-deadline-{tag}"));
        let _path = TempPath(path.clone());
        let db = TemporaryDatabase::create(&path, |path| Database::create(path))
            .expect("create database");
        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let adapter = grpc_adapter(&service);
        let query_handle = next_query_handle();
        let mut request = grpc_run("RETURN 1 AS value", proto::ExecutionMode::Read);
        request.get_mut().query_handle = Some(proto::wire_query_handle_to_proto(&query_handle));
        request.get_mut().requested_deadline =
            requested_deadline.map(|timeout_ms| proto::RequestedDeadline { timeout_ms });
        let mut stream = run_stream(&adapter, request)
            .await
            .expect("run returns a stream");

        loop {
            let batch = next_ok(&mut stream).await;
            let Some(proto::row_batch::Body::Terminal(terminal)) = batch.body else {
                continue;
            };
            let envelope =
                proto::proto_to_terminal_envelope(&terminal).expect("decode clean terminal");
            assert_eq!(
                envelope.effective_deadline,
                Some(grax_wire::WireEffectiveDeadline {
                    timeout_ms,
                    clamped,
                }),
                "{tag}: normalized deadline is retained through clean completion"
            );
            assert!(matches!(envelope.body, WireTerminalBody::Clean { .. }));
            break;
        }
        assert!(stream.next().await.is_none(), "{tag}: terminal then EOF");
    }
}

/// A timer that wakes after the producer has already won Clean must not fabricate a deadline
/// terminal. This is the gRPC analogue of Pass 10's NDJSON late-poll loser proof.
#[tokio::test]
async fn grpc_late_deadline_loser_preserves_clean_terminal() {
    let path = tmp_path("grpc-late-deadline-loser");
    let _path = TempPath(path.clone());
    let db =
        TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create database");
    seed_people(&db, 1);
    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel();
    let hold = Arc::new(CapLatch::new(arrived_tx));
    let mut read_hook = TestHook::default();
    read_hook.pre_terminal_hold = Some(Arc::clone(&hold));
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        read_hook,
        WriterHook::default(),
    )
    .expect("start service");
    let _open_hold = OpenCapLatchOnDrop(Arc::clone(&hold));
    let adapter = grpc_adapter(&service);
    let query_handle = next_query_handle();
    let handle = QueryHandle::from_wire(query_handle.clone());
    let mut request = grpc_run(
        "MATCH (p:Person) RETURN p.name AS name",
        proto::ExecutionMode::Read,
    );
    request.get_mut().query_handle = Some(proto::wire_query_handle_to_proto(&query_handle));
    request.metadata_mut().insert(
        "grpc-timeout",
        tonic::metadata::MetadataValue::from_static("100m"),
    );
    let mut stream = run_stream(&adapter, request)
        .await
        .expect("run returns a deferred stream");
    assert!(matches!(
        next_ok(&mut stream).await.body,
        Some(proto::row_batch::Body::Header(_))
    ));
    assert!(matches!(
        next_ok(&mut stream).await.body,
        Some(proto::row_batch::Body::Rows(_))
    ));
    arrived_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("producer parks before clean terminal");
    hold.open();
    assert!(
        wait_until(|| {
            service.query_terminal_for_test(&handle) == Some(QueryTerminalOutcome::Clean)
        }),
        "the producer claims Clean before the client polls again"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;

    let batch = next_ok(&mut stream).await;
    let Some(proto::row_batch::Body::Terminal(terminal)) = batch.body else {
        panic!("the delayed poll must still receive a terminal");
    };
    let envelope = proto::proto_to_terminal_envelope(&terminal).expect("decode clean terminal");
    assert_eq!(
        envelope.body,
        WireTerminalBody::Clean {
            stats: grax_wire::WireTerminalStats { rows_returned: 1 },
        },
        "the expired timer lost to Clean and cannot fabricate Deadline"
    );
    assert!(stream.next().await.is_none(), "clean terminal then EOF");
}

/// (b) A read-class EXPLAIN whose deadline expires (i) during the permit wait and (ii) during the
/// terminal wait each returns `DeadlineExceeded`; per D7 the background dispatch task keeps its
/// admission until it finishes on its own (never force-cancelled).
#[tokio::test]
async fn grpc_explain_deadline_during_permit_and_terminal_wait() {
    // (i) Permit wait: a plain read holds the only permit; the EXPLAIN queues and times out.
    {
        let path = tmp_path("grpc-explain-permit-deadline");
        let _g = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed_people(&db, 3);
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let hold = std::sync::Arc::new(CapLatch::new(arrived_tx));
        let mut read_hook = TestHook::default();
        read_hook.pre_columns_hold = Some(std::sync::Arc::clone(&hold));
        let config = ServerConfig {
            max_read_concurrency: 1,
            max_inflight_reads: 2,
            ..ServerConfig::default()
        };
        let svc = ExecutionService::start_with_test_hooks(
            db.clone(),
            config,
            read_hook,
            WriterHook::default(),
        )
        .expect("start hooked service");
        let adapter = grpc_adapter(&svc);
        let mut a_stream = run_stream(
            &adapter,
            grpc_run(
                "MATCH (p:Person) RETURN p.name AS name",
                proto::ExecutionMode::Read,
            ),
        )
        .await
        .expect("A stream");
        assert!(poll_next_once(&mut a_stream).is_pending(), "A dispatched");
        arrived_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("A holds the only execution permit");
        let query_handle = next_query_handle();
        let mut explain = grpc_run(
            "EXPLAIN MATCH (p:Person) RETURN p.name",
            proto::ExecutionMode::Auto,
        );
        explain.get_mut().query_handle = Some(proto::wire_query_handle_to_proto(&query_handle));
        explain.metadata_mut().insert(
            "grpc-timeout",
            tonic::metadata::MetadataValue::from_static("100m"),
        );
        // The deferred dispatch queues for the permit A holds; its deadline expires there → the
        // stream's first item is DeadlineExceeded.
        let mut explain_stream = run_stream(&adapter, explain).await.expect("EXPLAIN stream");
        let err = explain_stream
            .next()
            .await
            .expect("a terminal item")
            .expect_err("the EXPLAIN's permit-wait deadline must be DeadlineExceeded");
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(
            svc.query_terminal_for_test(&crate::query_registry::QueryHandle::from_wire(
                query_handle
            )),
            Some(crate::query_registry::QueryTerminalOutcome::Reason(
                grax_wire::WireTerminalReason::Deadline
            ))
        );
        hold.open();
        drop(explain_stream);
        drop(a_stream);
        drop(adapter);
        while svc.active_reads() != 0 {
            tokio::task::yield_now().await;
        }
        drop(svc);
    }
    // (ii) Terminal wait: the EXPLAIN acquires the permit but its dispatch drive is held; the terminal
    // wait times out while the background task retains admission until released.
    {
        let path = tmp_path("grpc-explain-terminal-deadline");
        let _g = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed_people(&db, 3);
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let hold = std::sync::Arc::new(CapLatch::new(arrived_tx));
        let mut read_hook = TestHook::default();
        read_hook.dispatch_drive_hold = Some(std::sync::Arc::clone(&hold));
        let svc = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
        )
        .expect("start hooked service");
        let adapter = grpc_adapter(&svc);
        let query_handle = next_query_handle();
        let mut req = grpc_run(
            "EXPLAIN MATCH (p:Person) RETURN p.name",
            proto::ExecutionMode::Auto,
        );
        req.get_mut().query_handle = Some(proto::wire_query_handle_to_proto(&query_handle));
        req.metadata_mut().insert(
            "grpc-timeout",
            tonic::metadata::MetadataValue::from_static("100m"),
        );
        // The deferred dispatch acquires the permit; its drive is held, so the terminal wait times out
        // → the stream's first item is DeadlineExceeded, while the background task retains admission.
        let mut explain_stream = run_stream(&adapter, req).await.expect("EXPLAIN stream");
        let err = explain_stream
            .next()
            .await
            .expect("a terminal item")
            .expect_err("the EXPLAIN's terminal-wait deadline must be DeadlineExceeded");
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(
            svc.query_terminal_for_test(&crate::query_registry::QueryHandle::from_wire(
                query_handle
            )),
            Some(crate::query_registry::QueryTerminalOutcome::Reason(
                grax_wire::WireTerminalReason::Deadline
            ))
        );
        arrived_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the dispatch reached its drive hold (admission charged)");
        // The timed-out dispatch's background (uncancellable) task retains its permit until released.
        assert_eq!(
            svc.active_reads(),
            1,
            "the timed-out dispatch keeps its admission until it finishes on its own"
        );
        hold.open();
        assert!(
            wait_until(|| svc.active_reads() == 0),
            "the background dispatch finishes and releases its admission"
        );
        drop(explain_stream);
        drop(adapter);
        drop(svc);
    }
}

/// (c) `Schema` races the governed admin read against the deadline: on a held admin read whose deadline
/// expires, it returns `DeadlineExceeded` while the owned admin task retains its resources until it
/// actually completes (D7).
#[tokio::test]
async fn grpc_schema_deadline_race() {
    let path = tmp_path("grpc-schema-deadline");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    seed_people(&db, 1);
    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let hold = std::sync::Arc::new(CapLatch::new(arrived_tx));
    let mut read_hook = TestHook::default();
    read_hook.admin_drive_hold = Some(std::sync::Arc::clone(&hold));
    let svc = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        read_hook,
        WriterHook::default(),
    )
    .expect("start hooked service");
    let adapter = grpc_adapter(&svc);

    let mut req = GrpcRequest::new(proto::AdminRequest {
        format_version: WIRE_VERSION.0,
    });
    req.metadata_mut().insert(
        "grpc-timeout",
        tonic::metadata::MetadataValue::from_static("100m"),
    );
    let err = adapter
        .schema(req)
        .await
        .expect_err("the Schema deadline race is DeadlineExceeded");
    assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
    arrived_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the governed admin read reached its drive hold (admission charged)");
    // The owned admin task retains its resources until it actually completes (uncancellable).
    assert_eq!(
        svc.active_reads(),
        1,
        "the timed-out Schema's background admin read keeps its permit until it finishes"
    );
    hold.open();
    assert!(
        wait_until(|| svc.active_reads() == 0),
        "the background admin read finishes and releases its admission"
    );
    drop(svc);
}

// ---- S3a-c: zero canonical requested deadline is rejected before dispatch --------------------------

/// A `Run` whose canonical requested deadline is zero is rejected before dispatch: no admission,
/// snapshot, queue entry, or response stream. Sub-millisecond gRPC metadata now canonicalizes by
/// checked ceiling to one millisecond, so the old scheduling-sensitive `1n` expiry proxy is obsolete.
#[tokio::test]
async fn grpc_run_zero_requested_deadline_reclaims_nothing_and_emits_no_header() {
    let path = tmp_path("grpc-run-already-expired");
    let _g = TempPath(path.clone());
    // A quiesced scheduler, parked after its first tick, so no background snapshot can move the
    // open-read-transaction count between the baseline and the final comparison.
    let db = quiesced_db(&path);
    seed_people(&db, 3);
    let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
    let baseline_snap = db.storage().open_read_txn_count();
    let adapter = grpc_adapter(&svc);

    let mut req = grpc_run(
        "MATCH (p:Person) RETURN p.name AS name",
        proto::ExecutionMode::Read,
    );
    req.get_mut().requested_deadline = Some(proto::RequestedDeadline { timeout_ms: 0 });
    // Policy-invalid input is a pre-dispatch InvalidArgument Status, never a stream.
    let err = match adapter.run(req).await {
        Err(status) => status,
        Ok(_) => {
            panic!("a zero requested deadline must be pre-dispatch InvalidArgument, never a stream")
        }
    };
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    // No admission, no snapshot, no queue entry — nothing was dispatched.
    assert_eq!(svc.active_reads(), 0, "no read was admitted");
    assert_eq!(svc.read_queue_depth(), 0, "no read was queued");
    assert_eq!(
        db.storage().open_read_txn_count(),
        baseline_snap,
        "no snapshot was opened"
    );
    drop(svc);
}

/// A `Schema` whose deadline is ALREADY EXPIRED is rejected BEFORE starting the governed admin task —
/// no snapshot is opened, no admin read runs (`tokio::time::timeout` would otherwise poll the inner
/// admin future first, so the explicit pre-check is required).
#[tokio::test]
async fn grpc_schema_already_expired_deadline_starts_no_task() {
    let path = tmp_path("grpc-schema-already-expired");
    let _g = TempPath(path.clone());
    let db = quiesced_db(&path);
    seed_people(&db, 1);
    let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
    let baseline_snap = db.storage().open_read_txn_count();
    let adapter = grpc_adapter(&svc);

    let mut req = GrpcRequest::new(proto::AdminRequest {
        format_version: WIRE_VERSION.0,
    });
    req.metadata_mut().insert(
        "grpc-timeout",
        tonic::metadata::MetadataValue::from_static("1n"), // 1 ns — expired before the pre-check
    );
    let err = adapter
        .schema(req)
        .await
        .expect_err("an already-expired Schema deadline is DeadlineExceeded");
    assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
    // No admin task started: no snapshot opened, no active read.
    assert_eq!(svc.active_reads(), 0, "no admin read was started");
    assert_eq!(
        db.storage().open_read_txn_count(),
        baseline_snap,
        "no counted snapshot was opened"
    );
    drop(svc);
}

// ---- BLOCKING-1 (reviewer): `run` never awaits execution inside the GrpcTimeout-raced response future

/// Finding-1 STRUCTURAL guarantee: `GrpcAdapter::run` returns its `Response` in a SINGLE poll — it never
/// suspends to await execution. Tonic's transport `GrpcTimeout` (verified against the vendored
/// `tonic-0.14.6` sources at `transport/server/mod.rs:1238` + `transport/service/grpc_timeout.rs:41-62`)
/// races the client `grpc-timeout` ONLY against a still-`Pending` response future, then DROPS it on
/// expiry. Because `run` resolves in one poll (execution is DEFERRED to the `RunStream` body), that race
/// can never drop a committing write → a committed write is never falsely reported `DeadlineExceeded`
/// (D7). Here we prove `run` is `Ready` on the first poll even for a write carrying a client
/// `grpc-timeout`, and that draining the stream still commits the write durably (the writer lane, not
/// any transport timer, is the sole deadline enforcer). Expiry DURING commit is covered separately by
/// `grpc_fsync_completion_is_not_bounded_by_transport_deadline`.
#[tokio::test]
async fn grpc_run_response_future_resolves_without_awaiting_execution() {
    let path = tmp_path("grpc-run-no-race-commit");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
    let baseline = node_count(&db);
    let adapter = grpc_adapter(&svc);

    let mut req = grpc_run("CREATE (:GrpcNoRaceCommit)", proto::ExecutionMode::Write);
    req.metadata_mut().insert(
        "grpc-timeout",
        // A comfortable client deadline: the point here is the STRUCTURAL guarantee (run resolves in one
        // poll), so the write commits well within it. The "deadline expires DURING commit" case is
        // covered by `grpc_fsync_completion_is_not_bounded_by_transport_deadline`.
        tonic::metadata::MetadataValue::from_static("30S"),
    );
    // The response future is READY on the FIRST poll: no execution is awaited inside it, so tonic's
    // GrpcTimeout (which only races a Pending response future) can never drop the committing write.
    let mut run_fut = adapter.run(req);
    let response = match poll_once(&mut run_fut) {
        Poll::Ready(result) => result.expect("run returns a deferred stream, not an error"),
        Poll::Pending => {
            panic!(
                "run must NOT suspend to await execution (finding-1 deferral keeps the commit \
                    out of tonic's GrpcTimeout race)"
            )
        }
    };

    // Draining the stream drives + commits the write during BODY streaming; the write commits durably
    // and yields a terminal (never a false DeadlineExceeded), independent of any transport timer.
    let mut stream = response.into_inner();
    let terminal = next_ok(&mut stream).await;
    assert!(
        matches!(
            terminal.body,
            Some(proto::row_batch::Body::WriteResult(_))
                | Some(proto::row_batch::Body::Committed(_))
        ),
        "the committed write yields a terminal WriteResult/Committed, got {:?}",
        terminal.body
    );
    assert_eq!(
        node_count(&db),
        baseline + 1,
        "the write committed durably during body streaming (writer lane is the sole deadline enforcer)"
    );
    drop(svc);
}

// ---- 20.3-Q19: plain-write commit-truth via Q16a edges 3/4/5/6 ---------------------------------

/// For every dequeued `PlainWrite`,
/// the same Q16a arbiter that won dequeue supplies all terminal authority. Three isolated fresh
/// fixtures prove the exact edge traces and effects:
///   Row A — pre-pipeline expired deadline wins edge 3 (`PrecommitControl`), no storage touch.
///   Row B — begun-pipeline cancellation with no commit entry wins edge 5 (`FinishDequeued`).
///   Row C — authoritative commit entry forces edge 4 (`CommitEntry`) then edge 6 (`FinishCommitted`);
///            late token cancellation while the commit is blocked at the neutral barrier cannot
///            interrupt commit or replace the real result.
#[tokio::test(flavor = "current_thread")]
async fn plain_write_arbitration_distinguishes_precommit_from_irrevocable_commit() {
    struct LatchRelease(Arc<Latch>);
    impl Drop for LatchRelease {
        fn drop(&mut self) {
            self.0.open();
        }
    }
    struct BarrierRelease(grax_storage::FaultPlan);
    impl Drop for BarrierRelease {
        fn drop(&mut self) {
            self.0.release_blocked_commit();
        }
    }

    // ---- Row A: pre-pipeline expired deadline wins edge 3 ----------------------------------------
    {
        let path = tmp_path("q19_row_a");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let baseline = node_count(&db);

        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let entry_latch = Arc::new(Latch::new(arrived_tx));
        let (q19_tx, q19_rx) = std::sync::mpsc::channel::<Q19PlainArbitrationEvent>();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();

        let lane = WriterLane::new_with_hook(
            db.clone(),
            &cfg(8),
            claim(&db),
            WriterHook {
                entry_latch: Some(Arc::clone(&entry_latch)),
                q19_event: Some(q19_tx),
                completed: Some(done_tx),
                ..WriterHook::default()
            },
        )
        .expect("build lane");
        // Declared AFTER `lane` (panic-safe RAII: drops before lane on unwind, opens latch before
        // lane drop joins the parked writer thread).
        let _latch_release = LatchRelease(Arc::clone(&entry_latch));

        // Already-expired deadline: created from an instant already in the past.
        let expired = Deadline::at_instant(Instant::now() - Duration::from_millis(5));
        let token = CancellationToken::new();

        let mut fut = Box::pin(lane.execute_write(
            "CREATE (:Q19EarlyA)".to_string(),
            no_params(),
            token,
            Some(expired),
        ));
        assert!(
            poll_once(&mut fut).is_pending(),
            "[Row A] one poll must enqueue and dequeue"
        );
        arrived_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("[Row A] entry latch arrival: dequeue and active+1 already happened");
        // Writer is parked BEFORE the control check. No event yet, no node, future still Pending.
        assert!(q19_rx.try_recv().is_err(), "[Row A] no event yet");
        assert_eq!(node_count(&db), baseline, "[Row A] no node yet");

        // Open the latch: the expired deadline fires the pre-pipeline check (edge 3).
        entry_latch.open();
        let result = fut.await;
        assert!(
            matches!(result, Err(ServerWriteError::DeadlineExceeded)),
            "[Row A] expected DeadlineExceeded, got {result:?}"
        );
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("[Row A] completion hook");
        assert_eq!(
            node_count(&db),
            baseline,
            "[Row A] no node committed (edge 3 is pre-storage)"
        );

        // Exact event trace: only PrecommitControl, no FinishDequeued/CommitEntry/FinishCommitted.
        let events: Vec<_> = q19_rx.try_iter().collect();
        assert_eq!(
            events,
            vec![Q19PlainArbitrationEvent::PrecommitControl],
            "[Row A] expected exactly [PrecommitControl]"
        );

        lane.close().expect("lane close");
    }

    // ---- Row B: begun-pipeline cancellation, no commit entry, wins edge 5 -----------------------
    {
        let path = tmp_path("q19_row_b");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let baseline = node_count(&db);

        let (pre_drive_tx, pre_drive_rx) = std::sync::mpsc::channel::<()>();
        let pre_drive_latch = Arc::new(Latch::new(pre_drive_tx));
        let (q19_tx, q19_rx) = std::sync::mpsc::channel::<Q19PlainArbitrationEvent>();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();

        let lane = WriterLane::new_with_hook(
            db.clone(),
            &cfg(8),
            claim(&db),
            WriterHook {
                pre_drive_latch: Some(Arc::clone(&pre_drive_latch)),
                q19_event: Some(q19_tx),
                completed: Some(done_tx),
                ..WriterHook::default()
            },
        )
        .expect("build lane");
        let _latch_release = LatchRelease(Arc::clone(&pre_drive_latch));

        let token = CancellationToken::new();
        let mut fut = Box::pin(lane.execute_write(
            "CREATE (:Q19DriveAbortB)".to_string(),
            no_params(),
            token.clone(),
            None,
        ));
        assert!(
            poll_once(&mut fut).is_pending(),
            "[Row B] one poll enqueues"
        );
        pre_drive_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("[Row B] pre_drive latch arrival: gate acquired, not yet committed");
        assert!(q19_rx.try_recv().is_err(), "[Row B] no event while parked");
        assert_eq!(node_count(&db), baseline, "[Row B] no node yet");

        // Cancel while parked at pre_drive: the drive will see a cancelled token on its first
        // into_batch check and return a drive-origin cancellation error, so commit is never entered.
        token.cancel();
        pre_drive_latch.open();
        let result = fut.await;
        // Drive-origin cancellation: nested `Query(Exec(Traverse(Cancelled)))`, code == Cancelled.
        assert_eq!(
            result.as_ref().err().map(|e| e.code()),
            Some(grax_core::ErrorCode::Cancelled),
            "[Row B] expected drive-origin Cancelled, got {result:?}"
        );
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("[Row B] completion hook");
        assert_eq!(
            node_count(&db),
            baseline,
            "[Row B] no node: commit was never entered"
        );

        let events: Vec<_> = q19_rx.try_iter().collect();
        assert_eq!(
            events,
            vec![Q19PlainArbitrationEvent::FinishDequeued],
            "[Row B] expected exactly [FinishDequeued]; CommitEntry must be absent"
        );

        lane.close().expect("lane close");
    }

    // ---- Row C: commit entry reached; late cancel cannot interrupt; edge 4 + edge 6 ------------
    {
        let path = tmp_path("q19_row_c");
        let _guard = TempPath(path.clone());
        let (db, plan) = open_gated_backend(&path);
        let baseline = node_count(&db);

        let (pre_drive_tx, pre_drive_rx) = std::sync::mpsc::channel::<()>();
        let pre_drive_latch = Arc::new(Latch::new(pre_drive_tx));
        let (q19_tx, q19_rx) = std::sync::mpsc::channel::<Q19PlainArbitrationEvent>();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();

        let lane = WriterLane::new_with_hook(
            db.clone(),
            &cfg(8),
            claim(&db),
            WriterHook {
                pre_drive_latch: Some(Arc::clone(&pre_drive_latch)),
                q19_event: Some(q19_tx),
                completed: Some(done_tx),
                ..WriterHook::default()
            },
        )
        .expect("build gated lane");
        let _latch_release = LatchRelease(Arc::clone(&pre_drive_latch));
        let _barrier_release = BarrierRelease(plan.clone());

        let token = CancellationToken::new();
        let mut fut = Box::pin(lane.execute_write(
            "CREATE (:Q19CommittedC)".to_string(),
            no_params(),
            token.clone(),
            None,
        ));
        assert!(
            poll_once(&mut fut).is_pending(),
            "[Row C] one poll enqueues"
        );
        pre_drive_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("[Row C] pre_drive latch arrival: gate acquired");

        // Arm the neutral barrier before opening the latch: the writer will reach the barrier and
        // block there — proving commit is in flight and edge 4 has already fired.
        plan.arm_blocked_commit();
        pre_drive_latch.open();

        // Wait for a real arrival at the barrier: proves storage's final controls passed, the entry
        // callback returned (edge 4 fired), the underlying storage transaction was taken, and commit
        // is in flight. CommitEntry event is not yet sent here (deferred until drive returns).
        let arrived = wait_until(|| plan.blocked_commit_arrivals() > 0);
        assert!(
            arrived,
            "[Row C] timed out waiting for backend page-write arrival"
        );
        assert!(
            poll_once(&mut fut).is_pending(),
            "[Row C] future must stay Pending while backend is blocked"
        );
        assert_eq!(
            node_count(&db),
            baseline,
            "[Row C] no node yet (commit in flight)"
        );

        // Cancel while the commit is blocked at the barrier: this CANNOT produce edge 3/5 or a
        // terminal — edge 4 already won and commit is irrevocable.
        token.cancel();
        assert!(
            poll_once(&mut fut).is_pending(),
            "[Row C] future must remain Pending after cancel (commit in flight)"
        );
        assert!(
            q19_rx.try_recv().is_err(),
            "[Row C] no event yet (drive not returned)"
        );

        // Release the barrier: commit completes. Despite the cancelled token, the write succeeds.
        plan.release_blocked_commit();
        let result = fut.await;
        assert!(
            matches!(result, Ok(StatementOutcome::Write { .. })),
            "[Row C] expected Write success despite late cancel, got {result:?}"
        );
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("[Row C] completion hook");
        assert_eq!(
            node_count(&db),
            baseline + 1,
            "[Row C] node committed durably; late cancel cannot undo it"
        );

        // Exact event trace: CommitEntry then FinishCommitted; never PrecommitControl or FinishDequeued.
        let events: Vec<_> = q19_rx.try_iter().collect();
        assert_eq!(
            events,
            vec![
                Q19PlainArbitrationEvent::CommitEntry,
                Q19PlainArbitrationEvent::FinishCommitted
            ],
            "[Row C] expected exactly [CommitEntry, FinishCommitted]"
        );

        lane.close().expect("lane close");
    }
}

/// The aggregate F-R2 owner (`WriterUnwindOwner`) holds every writer resource in the
/// correct field-drop order and publishes through Q16b on every exit path. This test forces a
/// caught drive panic (inner, inside `catch_unwind`) to seal a Q16b publisher via edge 5, then
/// forces an intentional outer panic after sealing but before `release_active`. The two
/// `WriterUnwindProbe` fields act as pause-points inside the unwind, proving the generated
/// field-drop order: write slot (gate permit released) → active count → publisher (fallback
/// response sent) → claim/payload fields → registration (lifecycle entry removed) LAST.
///
/// Proofs:
/// 1. Gate is free at `before_tail` (oracle: a new write transaction opens successfully).
/// 2. `active_writes` is still 1 after the write slot drops; `active_writes` reaches 0 before
///    the publisher drops (BINDING #3: active release before response publish).
/// 3. The publisher's final-inner `Drop` fires and delivers `Err(Panicked)` before the
///    registration drops.
/// 4. The lifecycle registration count reaches 0 only AFTER the publisher drop probe is released.
/// 5. The outer panic is join-visible (`WriterJoinError`); no `write_outcome` trace or completion
///    hook appears (the explicit normal tail was bypassed).
#[tokio::test(flavor = "current_thread")]
async fn writer_unwind_owner_drops_transaction_active_publisher_before_registration() {
    use crate::lifecycle::{Lifecycle, WorkClass, WorkKind};
    use std::sync::atomic::AtomicBool;

    struct LatchRelease(Arc<Latch>);
    impl Drop for LatchRelease {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    let path = tmp_path("q20_unwind_owner");
    let _guard = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let session = crate::querylog_capture::begin_session();

    // ---- Channels / latches ---------------------------------------------------------------
    let (before_tail_tx, before_tail_rx) = std::sync::mpsc::channel::<()>();
    let before_tail_latch = Arc::new(Latch::new(before_tail_tx));

    let (after_write_tx, after_write_rx) = std::sync::mpsc::channel::<()>();
    let after_write_latch = Arc::new(Latch::new(after_write_tx));

    let (after_pub_tx, after_pub_rx) = std::sync::mpsc::channel::<()>();
    let after_pub_latch = Arc::new(Latch::new(after_pub_tx));

    let (q19_tx, q19_rx) = std::sync::mpsc::channel::<Q19PlainArbitrationEvent>();

    let hook = WriterHook {
        panic_at_drive: Arc::new(AtomicBool::new(true)),
        before_tail_latch: Some(Arc::clone(&before_tail_latch)),
        panic_before_tail: Arc::new(AtomicBool::new(true)),
        after_write_drop_latch: Some(Arc::clone(&after_write_latch)),
        after_publisher_drop_latch: Some(Arc::clone(&after_pub_latch)),
        q19_event: Some(q19_tx),
        ..WriterHook::default()
    };

    // Real lifecycle registration: the test observes the lifecycle count reaching 0 as proof that
    // `registration` (the last owner field) has actually dropped.
    let lifecycle = Lifecycle::new();
    let cancel = CancellationToken::new();
    let (registration, handoff) = lifecycle
        .register_work_with_handoff(WorkKind::PlainWrite, cancel.clone())
        .expect("register write");

    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(8), claim(&db), hook).expect("build lane");

    // RAII latch openers declared AFTER lane: on any assertion failure they drop (and open) before
    // the lane's Drop joins the writer thread, preventing the test from hanging.
    let _open_before_tail = LatchRelease(Arc::clone(&before_tail_latch));
    let _open_after_write = LatchRelease(Arc::clone(&after_write_latch));
    let _open_after_pub = LatchRelease(Arc::clone(&after_pub_latch));

    // ---- Enqueue the registered write ---------------------------------------------------
    let mut fut = Box::pin(lane.execute_write_registered(
        "CREATE (:Q20UnwindOwner)".to_string(),
        no_params(),
        cancel,
        None,
        registration,
        handoff,
    ));
    assert!(
        poll_once(&mut fut).is_pending(),
        "first poll must enqueue and suspend at response_rx.await"
    );

    // ---- Wait for before_tail (inner panic caught; edge 5; publisher sealed) -------------
    before_tail_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("before_tail arrival: panic caught, FinishDequeued won, publisher sealed");

    // State at before_tail: active=1, lifecycle=1, future Pending.
    assert!(
        poll_once(&mut fut).is_pending(),
        "future must be Pending at before_tail"
    );
    assert_eq!(lane.active_writes(), 1, "active must be 1 at before_tail");
    assert_eq!(
        lifecycle.registered_work_count(WorkClass::Writer),
        1,
        "lifecycle registration must be 1 at before_tail"
    );
    // No write_outcome event yet.
    assert!(
        session.events().iter().all(|e| e
            .get(TARGET_KEY)
            .map(|t| t != TARGET_WRITE_OUTCOME)
            .unwrap_or(true)),
        "no write_outcome event before before_tail"
    );
    // Q19 oracle: inner panic fired before drive — only FinishDequeued, never CommitEntry.
    assert_eq!(
        q19_rx.try_iter().collect::<Vec<_>>(),
        vec![Q19PlainArbitrationEvent::FinishDequeued],
        "expected exactly [FinishDequeued] at before_tail"
    );
    // Gate oracle: release_write already ran; a new write transaction must open immediately.
    {
        let proof_write = db
            .storage()
            .begin_write_controlled(&CancellationToken::new(), None)
            .expect("gate must be free at before_tail");
        drop(proof_write); // roll back
    }

    // ---- Trigger outer panic → wait for after_write_drop checkpoint --------------------
    before_tail_latch.open(); // writer resumes → panic_before_tail fires → unwind begins

    // First probe: write field has dropped (was None, no-op), active field not yet reached.
    after_write_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("after_write_drop probe arrival");
    assert_eq!(
        lane.active_writes(),
        1,
        "active must still be 1 after write drop (active field not yet reached in drop order)"
    );
    assert!(
        poll_once(&mut fut).is_pending(),
        "future must still be Pending after write drop (publisher not yet reached)"
    );
    assert_eq!(
        lifecycle.registered_work_count(WorkClass::Writer),
        1,
        "lifecycle registration must still be 1 after write drop"
    );

    // ---- Release write probe → active drops, publisher drops, response fires ------------
    after_write_latch.open();

    // Second probe: active field dropped, publisher's final-inner Drop fired and sent response.
    after_pub_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("after_publisher_drop probe arrival: active and publisher have dropped");
    assert_eq!(
        lane.active_writes(),
        0,
        "active must be 0 after publisher drop (ActiveWriteGuard has decremented)"
    );
    assert_eq!(
        lifecycle.registered_work_count(WorkClass::Writer),
        1,
        "lifecycle registration must still be 1 at the publisher-drop checkpoint"
    );
    // Publisher Drop sent the response; the future resolves to Err(Panicked).
    let terminal = match poll_once(&mut fut) {
        std::task::Poll::Ready(r) => r,
        std::task::Poll::Pending => {
            panic!("future must resolve after publisher Drop delivered the response")
        }
    };
    assert!(
        matches!(terminal, Err(ServerWriteError::Panicked)),
        "expected Err(Panicked) from the outer-panic path, got {terminal:?}"
    );
    // No write_outcome: the outer panic bypassed the explicit normal tail.
    assert!(
        session.events().iter().all(|e| e
            .get(TARGET_KEY)
            .map(|t| t != TARGET_WRITE_OUTCOME)
            .unwrap_or(true)),
        "write_outcome must be absent when the outer panic bypasses the normal tail"
    );

    // ---- Release publisher probe → registration drops → lifecycle count reaches 0 ------
    after_pub_latch.open();

    // Wait for lifecycle registration count to reach 0 (registration is the last owner field).
    let drained = wait_until(|| lifecycle.registered_work_count(WorkClass::Writer) == 0);
    assert!(
        drained,
        "lifecycle Writer count must reach 0 after registration (the last owner field) drops"
    );

    // The outer panic is join-visible: WriterJoinError (never a clean Ok).
    let join_result = lane.close();
    assert!(
        matches!(join_result, Err(crate::writer::WriterJoinError)),
        "lane.close() must return Err(WriterJoinError) for the outer panic, got {join_result:?}"
    );
    // Final check: no write_outcome trace exists at all.
    assert!(
        session.events().iter().all(|e| e
            .get(TARGET_KEY)
            .map(|t| t != TARGET_WRITE_OUTCOME)
            .unwrap_or(true)),
        "no write_outcome trace must appear on the outer-panic path"
    );
}

// ---- 20.3-Q22: definitive outcome enqueue covers queue-control and dequeued paths ------- -------

/// For every explicitly
/// completed writer terminal (queue-control winner and dequeued), exactly one `grax_server::write_outcome`
/// event emits from Q16b's cached terminal before registration drops. A queue-control winner with a
/// dropped receiver emits with delivered=false, status/code from terminal truth. The focused proof
/// drives two uniquely-correlated real registered jobs: a sentinel that holds the writer (dequeued,
/// completes normally), and a queue-control target whose cancellation wins while the receiver is
/// already gone, proving both paths emit exactly one outcome each.
#[tokio::test(flavor = "current_thread")]
async fn writer_definitive_outcome_covers_queue_control_dequeue_and_receiver_loss() {
    use crate::lifecycle::{Lifecycle, WorkClass, WorkKind};

    let path = tmp_path("q22_definitive_outcome");
    let _guard = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let session = crate::querylog_capture::begin_session();

    // ---- Coordination channels -----------------------------------------------------------
    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry_latch = Arc::new(Latch::new(entry_tx));

    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry_latch)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(8), claim(&db), hook).expect("build lane");

    // Real lifecycle registrations for both jobs.
    let lifecycle = Lifecycle::new();
    let (sentinel_reg, sentinel_handoff) = lifecycle
        .register_work_with_handoff(WorkKind::PlainWrite, CancellationToken::new())
        .expect("register sentinel");
    let qc_token = CancellationToken::new();
    let (qc_reg, qc_handoff) = lifecycle
        .register_work_with_handoff(WorkKind::PlainWrite, qc_token.clone())
        .expect("register queue-control target");

    // ---- Phase 1: Sentinel dequeued, parked at entry latch, proven -----
    let parsed_sentinel = parse_statement("CREATE (:Q22Sentinel)").expect("parse sentinel");
    let mut sentinel = Box::pin(lane.execute_write_parsed_registered(
        "CREATE (:Q22Sentinel)".to_string(),
        parsed_sentinel,
        no_params(),
        CancellationToken::new(),
        None,
        Some("q22-sentinel"),
        sentinel_reg,
        sentinel_handoff,
    ));
    assert!(
        poll_once(&mut sentinel).is_pending(),
        "[Sentinel] one poll enqueues and dequeues"
    );
    entry_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("[Sentinel] entry latch arrival: dequeued + active+1");
    assert_eq!(
        lifecycle.registered_work_count(WorkClass::Writer),
        2,
        "[Sentinel] both registrations active"
    );

    // ---- Phase 2: Queue-control target submitted and polled once -----
    let parsed_target = parse_statement("CREATE (:Q22QCTarget)").expect("parse target");
    let mut target = Box::pin(lane.execute_write_parsed_registered(
        "CREATE (:Q22QCTarget)".to_string(),
        parsed_target,
        no_params(),
        qc_token.clone(),
        None,
        Some("q22-qc-target"),
        qc_reg,
        qc_handoff,
    ));
    // One poll: the target enqueues.
    assert!(
        poll_once(&mut target).is_pending(),
        "[Target] one poll enqueues"
    );

    // ---- Phase 3: Drop the target future FIRST to drop its receiver -----
    drop(target);

    // ---- Phase 4: Cancel the target token SECOND -----
    // At this point the receiver is already dropped. When queue-control's callback fires (either
    // immediately or later), the send will fail with ReceiverDropped.
    qc_token.cancel();

    // Brief yield to let the queue-control callback run if it hasn't already.
    std::thread::sleep(Duration::from_millis(50));

    // ---- Phase 5: Release sentinel, receive its outcome -----
    entry_latch.open();
    let sentinel_result = sentinel.await;
    assert!(
        matches!(sentinel_result, Ok(StatementOutcome::Write { .. })),
        "[Sentinel] expected Write success: {sentinel_result:?}"
    );

    // Close the lane.
    lane.close().expect("lane close");

    assert_eq!(
        lifecycle.registered_work_count(WorkClass::Writer),
        0,
        "[Final] both registrations released"
    );

    // ---- Verify outcomes -----
    let captured = session.events();
    let sentinel_outcome = write_outcome_for_request(&captured, "q22-sentinel");
    assert_eq!(
        sentinel_outcome.get("status").map(String::as_str),
        Some("committed"),
        "[Sentinel outcome] status"
    );
    assert_eq!(
        sentinel_outcome.get("code").map(String::as_str),
        Some("None"),
        "[Sentinel outcome] code"
    );
    assert_eq!(
        sentinel_outcome.get("delivered").map(String::as_str),
        Some("true"),
        "[Sentinel outcome] delivered"
    );

    // The queue-control target emits with status=failed(Cancelled), delivered=false.
    let target_outcome = write_outcome_for_request(&captured, "q22-qc-target");
    assert_eq!(
        target_outcome.get("status").map(String::as_str),
        Some("failed"),
        "[Target outcome] status"
    );
    assert!(
        target_outcome
            .get("code")
            .is_some_and(|c| c.contains("Cancelled")),
        "[Target outcome] code contains Cancelled: {:?}",
        target_outcome.get("code")
    );
    assert_eq!(
        target_outcome.get("delivered").map(String::as_str),
        Some("false"),
        "[Target outcome] delivered (receiver was dropped)"
    );

    // Verify exactly two write_outcome events exist (one for each job).
    let write_outcomes: Vec<_> = captured
        .iter()
        .filter(|e| e.get(TARGET_KEY).is_some_and(|t| t == TARGET_WRITE_OUTCOME))
        .collect();
    assert_eq!(
        write_outcomes.len(),
        2,
        "expected exactly 2 write_outcome events: {:?}",
        write_outcomes
    );
}

// ---- 20.3-Q23: real join log — slot 8 seals/flushes/joins after Q22 outcome and writer join -----

/// A started service owns exactly one
/// bounded log controller distinct from any host sink; D7 slot 8 seals, flushes, and joins that
/// controller only after Q22's correlated writer-outcome event and slot-7's writer join, and before
/// slot-9's backend/claim release.
#[tokio::test(flavor = "current_thread")]
async fn real_join_log_runs_after_writer_outcome_and_join_before_backend_release() {
    use std::io::{self, Write};
    use std::sync::mpsc;

    use grax::log::{BoundedLogController, LogConfig};

    use crate::lifecycle::Lifecycle;
    use crate::service::QueryMode;

    // ---- Fixture types -----------------------------------------------------------------------

    /// Snapshot written from inside the controller writer's terminal `flush` while claim is live.
    struct Snapshot {
        completed_seen: bool,
        exited_seen: bool,
        outcome_count: usize,
        claim_active: bool,
    }

    struct ControllerFlushProbe {
        completed_rx: mpsc::Receiver<()>,
        exited_rx: mpsc::Receiver<()>,
        db: grax::Database,
        token: crate::querylog_capture::CaptureToken,
        request_id: String,
    }

    struct TrackedTestWriterState {
        flush_count: usize,
        snapshot: Option<Snapshot>,
    }

    struct TrackedTestWriter {
        state: Arc<Mutex<TrackedTestWriterState>>,
        probe: Option<ControllerFlushProbe>,
    }

    impl Write for TrackedTestWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            let mut st = self.state.lock().unwrap();
            if let Some(probe) = &self.probe {
                let completed_seen = probe.completed_rx.try_recv().is_ok();
                let exited_seen = probe.exited_rx.try_recv().is_ok();
                let captured = probe.token.events();
                let outcome_count = captured
                    .iter()
                    .filter(|e| {
                        e.get(TARGET_KEY).is_some_and(|t| t == TARGET_WRITE_OUTCOME)
                            && e.get("request_id")
                                .is_some_and(|id| id == probe.request_id.as_str())
                    })
                    .count();
                let claim_active = probe.db.is_serving();
                st.snapshot = Some(Snapshot {
                    completed_seen,
                    exited_seen,
                    outcome_count,
                    claim_active,
                });
            }
            st.flush_count += 1;
            Ok(())
        }
    }

    // ---- Setup: host sink and service controller (two independent writers) -------------------

    let path = tmp_path("q23_real_join_log");
    let _guard = TempPath(path.clone());
    let db =
        TemporaryDatabase::create(&path, |path| grax::Database::create(path)).expect("create db");

    // Host sink — independent writer state, proves service slot 8 does not touch it.
    let host_state = Arc::new(Mutex::new(TrackedTestWriterState {
        flush_count: 0,
        snapshot: None,
    }));
    let host_writer = TrackedTestWriter {
        state: Arc::clone(&host_state),
        probe: None,
    };
    let host_sink =
        grax::log::LogSink::with_writer(&db.governor().clone(), LogConfig::default(), host_writer)
            .expect("create host sink");
    let host_channel = host_sink.writer();
    // Write one host record before starting the service (ChannelWriter implements Write).
    let _ = io::Write::write_all(&mut host_channel.clone(), b"host-record-1");
    assert_eq!(
        host_state.lock().unwrap().flush_count,
        0,
        "host not flushed before service start"
    );

    // Controller writer and coordination channels.
    let (completed_tx, completed_rx) = mpsc::channel::<()>();
    let (exited_tx, exited_rx) = mpsc::channel::<()>();
    let ctrl_state = Arc::new(Mutex::new(TrackedTestWriterState {
        flush_count: 0,
        snapshot: None,
    }));
    let request_id = "q23-real-join-log".to_string();
    let session = crate::querylog_capture::begin_session();

    let ctrl_writer = TrackedTestWriter {
        state: Arc::clone(&ctrl_state),
        probe: Some(ControllerFlushProbe {
            completed_rx,
            exited_rx,
            db: db.clone(),
            token: session.token(),
            request_id: request_id.clone(),
        }),
    };
    let governor = db.governor().clone();
    let controller =
        BoundedLogController::with_writer(&governor, LogConfig::default(), ctrl_writer)
            .expect("create controller");

    // ---- Start service with injected controller ----------------------------------------------

    let writer_hook = WriterHook {
        completed: Some(completed_tx),
        exited: Some(exited_tx),
        ..WriterHook::default()
    };
    let lifecycle = Lifecycle::new();
    let service = ExecutionService::start_with_test_hooks_and_controller(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        writer_hook,
        lifecycle,
        controller,
    )
    .expect("start service with controller");

    assert!(db.is_serving(), "claim active before shutdown");
    assert_eq!(
        ctrl_state.lock().unwrap().flush_count,
        0,
        "no early flush before shutdown"
    );

    // ---- Submit a real write with the correlated request_id ---------------------------------

    let mut lane_out = None;
    service
        .execute_query(
            QueryMode::Write,
            "CREATE (:Q23RealJoinLog)".to_owned(),
            no_params(),
            Some(request_id.as_str()),
            &mut lane_out,
        )
        .await
        .expect("write committed");

    // ---- Shutdown: slot 7 joins writer, slot 8 seals/flushes/joins controller ---------------

    service.shutdown();

    // ---- Post-shutdown assertions -----------------------------------------------------------

    // Slot 8 completed exactly once.
    let st = ctrl_state.lock().unwrap();
    assert_eq!(
        st.flush_count, 1,
        "controller flushed exactly once (slot 8)"
    );

    // Slot-8 snapshot: Q22 outcome present, writer signals seen, claim still active at flush time.
    let snap = st.snapshot.as_ref().expect("snapshot written during flush");
    assert!(
        snap.completed_seen,
        "WriterHook::completed signal present before flush"
    );
    assert!(
        snap.exited_seen,
        "WriterHook::exited signal present before flush"
    );
    assert_eq!(
        snap.outcome_count, 1,
        "exactly one Q22 write_outcome before flush"
    );
    assert!(
        snap.claim_active,
        "db claim still active inside slot-8 flush (slot 9 not yet run)"
    );
    drop(st);

    // Post-shutdown: claim released by slot 9.
    assert!(!db.is_serving(), "slot 9 released the claim after slot 8");

    // Barrier order: JoinWriter → JoinLog → ReleaseBackend all completed.
    let barriers = service.shutdown_coordinator().barriers();
    let join_writer = barriers
        .iter()
        .find(|b| b.step == crate::lifecycle::ShutdownStep::JoinWriter)
        .expect("JoinWriter barrier");
    let join_log = barriers
        .iter()
        .find(|b| b.step == crate::lifecycle::ShutdownStep::JoinLog)
        .expect("JoinLog barrier");
    let release_backend = barriers
        .iter()
        .find(|b| b.step == crate::lifecycle::ShutdownStep::ReleaseBackend)
        .expect("ReleaseBackend barrier");
    use crate::lifecycle::ShutdownStepOutcome;
    assert_eq!(
        join_writer.outcome,
        ShutdownStepOutcome::Completed,
        "JoinWriter completed"
    );
    assert_eq!(
        join_log.outcome,
        ShutdownStepOutcome::Completed,
        "JoinLog completed"
    );
    assert_eq!(
        release_backend.outcome,
        ShutdownStepOutcome::Completed,
        "ReleaseBackend completed"
    );

    // Host sink was never touched by service slot 8 — still zero flushes.
    assert_eq!(
        host_state.lock().unwrap().flush_count,
        0,
        "service slot 8 did not flush the independent host sink"
    );
    // Shut down the host sink explicitly and confirm it independently flushes.
    drop(host_channel);
    host_sink.shutdown();
    assert_eq!(
        host_state.lock().unwrap().flush_count,
        1,
        "host sink flushed once on its own explicit shutdown"
    );
}

// ---- 20.3-Q24: log failure singleflight — BoundedLogJoinError → Failed, later slots complete ---

/// A real `BoundedLogJoinError`
/// from slot-8's `flush_and_join` maps to `ShutdownResult::Failed` at `JoinLog`; all earlier and
/// later slots (including `ReleaseBackend`) still complete; a repeat `shutdown()` call returns the
/// same cached result without re-running slot 8 (singleflight).
#[test]
fn log_failure_maps_to_coordinator_failed_with_later_slots_completing() {
    use std::io::{self, Write};

    use grax::log::{BoundedLogController, BoundedLogJoinError, LogConfig};

    use crate::lifecycle::{
        Lifecycle, ShutdownFailure, ShutdownFailureCause, ShutdownStep, ShutdownStepOutcome,
    };

    struct FailingFlushWriter;
    impl Write for FailingFlushWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "q24 injected flush failure",
            ))
        }
    }

    let path = tmp_path("q24_log_failure");
    let _guard = TempPath(path.clone());
    let db =
        TemporaryDatabase::create(&path, |path| grax::Database::create(path)).expect("create db");
    let governor = db.governor().clone();
    let controller =
        BoundedLogController::with_writer(&governor, LogConfig::default(), FailingFlushWriter)
            .expect("create controller");

    let service = ExecutionService::start_with_test_hooks_and_controller(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        WriterHook::default(),
        Lifecycle::new(),
        controller,
    )
    .expect("service starts with failing-flush controller");
    assert!(db.is_serving(), "claim active before shutdown");

    let result = service.shutdown();

    // The exact error string from BoundedLogJoinError::Flush display.
    let expected_error = crate::lifecycle::ShutdownActionError::new(
        BoundedLogJoinError::Flush(io::ErrorKind::BrokenPipe).to_string(),
    );
    assert_eq!(
        result,
        crate::lifecycle::ShutdownResult::Failed(ShutdownFailure {
            step: ShutdownStep::JoinLog,
            cause: ShutdownFailureCause::Action(expected_error.clone()),
        }),
        "BoundedLogJoinError::Flush maps to ShutdownResult::Failed at JoinLog"
    );

    let barriers = service.shutdown_coordinator().barriers();
    assert_eq!(
        barriers.len(),
        ShutdownStep::ALL.len(),
        "all nine barriers recorded"
    );
    let steps: Vec<_> = barriers.iter().map(|b| b.step).collect();
    assert_eq!(steps, ShutdownStep::ALL.to_vec(), "canonical slot order");

    // JoinLog (index 7) is Failed with the exact converted error.
    assert_eq!(barriers[7].step, ShutdownStep::JoinLog);
    assert_eq!(
        barriers[7].outcome,
        ShutdownStepOutcome::Failed(expected_error),
        "slot-8 barrier records the exact converted error"
    );

    // All slots before JoinLog (indices 0–6) completed.
    for barrier in &barriers[..7] {
        assert_eq!(
            barrier.outcome,
            ShutdownStepOutcome::Completed,
            "slot {:?} must complete before JoinLog",
            barrier.step
        );
    }

    // ReleaseBackend (index 8) still completed and released the claim.
    assert_eq!(barriers[8].step, ShutdownStep::ReleaseBackend);
    assert_eq!(
        barriers[8].outcome,
        ShutdownStepOutcome::Completed,
        "ReleaseBackend still runs after JoinLog failure"
    );
    assert!(
        !db.is_serving(),
        "slot 9 released the claim despite slot-8 failure"
    );

    // Singleflight: repeat call returns the same cached Failed result, barriers unchanged.
    let snapshot = barriers.clone();
    let repeat = service.shutdown();
    assert_eq!(
        repeat, result,
        "second shutdown returns same cached Failed result"
    );
    assert_eq!(
        service.shutdown_coordinator().barriers(),
        snapshot,
        "barriers unchanged on repeated shutdown"
    );
}

// ---- 20.3-Q25: read backend release cell — db clone released before active-service claim ------

/// The read executor's `Database`
/// clone is wrapped in an explicitly releasable `DatabaseCell`; `release()` drops the clone while
/// the executor and service remain allocated and the active-service claim is still held; the claim
/// is released only afterward by the guard cells during real shutdown.
#[test]
fn read_backend_cell_is_released_before_active_service_claim() {
    let path = tmp_path("q25_read_backend_cell");
    let _guard = TempPath(path.clone());
    let db =
        TemporaryDatabase::create(&path, |path| grax::Database::create(path)).expect("create db");

    let service = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");
    assert!(db.is_serving(), "claim active after start");

    let read_db_cell = service.read_executor_db_cell();
    assert!(!read_db_cell.is_released(), "cell starts non-empty");

    // Simulate what Q27's extended slot 9 will call: release the read executor's db clone.
    read_db_cell.release();
    assert!(read_db_cell.is_released(), "cell empty after release");

    // Active-service claim is orthogonal: still held after the db-clone release.
    assert!(
        db.is_serving(),
        "claim still held after read backend db release"
    );

    // Full shutdown releases the guard cells (slot 9) and the claim.
    let result = service.shutdown();
    assert_eq!(result, crate::lifecycle::ShutdownResult::Stopped);
    assert!(!db.is_serving(), "claim released after full shutdown");
}

// ---- 20.3-Q26: service backend release cell — db clone released before active-service claim ----

/// The service's `Database` clone is wrapped in `DatabaseCell`; `scheduler_id()` and `state()`
/// remain readable after release; claim still held; full shutdown completes `Stopped`.
#[test]
fn service_backend_cell_is_released_before_active_service_claim() {
    let path = tmp_path("q26_service_backend_cell");
    let _guard = TempPath(path.clone());
    let db =
        TemporaryDatabase::create(&path, |path| grax::Database::create(path)).expect("create db");

    let service = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");
    assert!(db.is_serving(), "claim active after start");

    let svc_db_cell = service.db_cell();
    assert!(!svc_db_cell.is_released(), "cell starts non-empty");
    let expected_id = service.scheduler_id();

    svc_db_cell.release();
    assert!(svc_db_cell.is_released(), "cell empty after release");
    assert_eq!(
        service.scheduler_id(),
        expected_id,
        "cached scheduler ID readable after release"
    );
    assert_eq!(
        service.state(),
        crate::service::ServiceState::Running,
        "lifecycle state readable after db release"
    );
    assert!(db.is_serving(), "claim still held after service db release");

    let result = service.shutdown();
    assert_eq!(result, crate::lifecycle::ShutdownResult::Stopped);
    assert!(!db.is_serving(), "claim released after full shutdown");
}

// ---- 20.3-Q27: slot 9 releases db cells then guards via real default coordinator -------------

/// D7 slot 9, driven by the real `default_shutdown_coordinator`, releases both
/// `DatabaseCell`s (read executor's then service's) before releasing the `ActiveServiceGuard`
/// shares; claim is fully gone after shutdown.
#[test]
fn slot9_releases_db_cells_then_guards_via_real_default_coordinator() {
    let path = tmp_path("q27_slot9_release_order");
    let _guard = TempPath(path.clone());
    let db =
        TemporaryDatabase::create(&path, |path| grax::Database::create(path)).expect("create db");

    let service = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");
    assert!(db.is_serving(), "claim active after start");

    let read_db_cell = service.read_executor_db_cell();
    let svc_db_cell = service.db_cell();
    assert!(!read_db_cell.is_released(), "read db cell starts non-empty");
    assert!(
        !svc_db_cell.is_released(),
        "service db cell starts non-empty"
    );

    let result = service.shutdown();
    assert_eq!(result, crate::lifecycle::ShutdownResult::Stopped);

    assert!(
        read_db_cell.is_released(),
        "read db cell released by slot 9"
    );
    assert!(
        svc_db_cell.is_released(),
        "service db cell released by slot 9"
    );
    assert!(!db.is_serving(), "claim released after full shutdown");
}

// ---- 20.3-Q28: full reopen oracle — stale clone rejected, fresh open succeeds ---------------

/// After full shutdown, a stale pre-shutdown `db.clone()` is rejected with
/// `SchedulerStopped`; a genuine `Database::open` succeeds and the second service shuts down.
#[test]
fn full_reopen_oracle_stale_clone_rejected_then_fresh_open_succeeds() {
    use grax::Error as GraxErr;

    let path = tmp_path("q28_full_reopen");
    let _guard = TempPath(path.clone());
    let db =
        TemporaryDatabase::create(&path, |path| grax::Database::create(path)).expect("create db");
    let stale = db.clone();

    let service =
        ExecutionService::start(db.clone(), ServerConfig::default()).expect("first start");
    let result = service.shutdown();
    assert_eq!(result, crate::lifecycle::ShutdownResult::Stopped);
    assert!(!db.is_serving(), "claim released");

    // Stale clone rejected: has_ever_started_service() && scheduler not Running.
    // Verify the precise state check_scheduler_live relies on.
    assert!(
        db.has_ever_started_service(),
        "stale db: has_ever_started_service is true"
    );
    assert_eq!(
        db.scheduler_state(),
        grax::SchedulerState::Stopped,
        "stale db: scheduler is Stopped (joined by D7 slot 5)"
    );
    let err = ExecutionService::start(stale, ServerConfig::default())
        .map(|_| ())
        .expect_err("stale clone must be rejected");
    assert!(
        matches!(err, GraxErr::SchedulerStopped),
        "stale clone rejected with SchedulerStopped, got: {err:?}"
    );

    drop(db);

    // Genuine fresh open — new scheduler, claim available.
    let fresh =
        TemporaryDatabase::create(&path, |path| grax::Database::open(path)).expect("fresh open");
    // Fresh handle: scheduler is Running, has never started a service.
    assert_eq!(
        fresh.scheduler_state(),
        grax::SchedulerState::Running,
        "fresh handle: scheduler is Running"
    );
    assert!(
        !fresh.has_ever_started_service(),
        "fresh handle: has_ever_started_service is false"
    );
    let service2 =
        ExecutionService::start(fresh.clone(), ServerConfig::default()).expect("second start");
    assert!(fresh.is_serving(), "claim active on second service");
    let result2 = service2.shutdown();
    assert_eq!(result2, crate::lifecycle::ShutdownResult::Stopped);
    assert!(!fresh.is_serving(), "claim released after second shutdown");
}

// ---- 20.3-Q29: real resource singleflight — concurrent shutdowns observe WaiterParked --------

/// Concurrent `service.shutdown()` callers all receive `ShutdownResult::Stopped`; at least
/// one concurrent caller genuinely parks as a waiter while the first runs D7 (observed via
/// `TestEvent::WaiterParked`); barriers show each slot ran exactly once; repeat call returns the
/// cached result unchanged.
#[test]
fn concurrent_shutdown_callers_all_receive_same_stopped_result() {
    use std::sync::Barrier;
    use std::thread;

    use crate::lifecycle::{Lifecycle, ShutdownStepOutcome, TestEvent};

    let path = tmp_path("q29_concurrent_shutdown");
    let _guard = TempPath(path.clone());
    let db =
        TemporaryDatabase::create(&path, |path| grax::Database::create(path)).expect("create db");

    // Hook-wired lifecycle so WaiterParked events are observable.
    let (events_tx, events_rx) = std::sync::mpsc::channel::<TestEvent>();
    let lifecycle = Lifecycle::new_with_test_event_sender(events_tx);

    // Writer entry latch: holds one write parked at the slot-4 FinishCommits drain boundary so
    // concurrent shutdown callers have time to pile up in the singleflight waiter queue.
    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let entry_latch = Arc::new(Latch::new(arrived_tx));
    let writer_hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry_latch)),
        ..WriterHook::default()
    };

    let service = Arc::new(
        ExecutionService::start_with_test_hooks_and_lifecycle(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            writer_hook,
            lifecycle,
        )
        .expect("start service"),
    );
    assert!(db.is_serving(), "claim active before shutdown");

    // Submit a write that parks at the entry latch, blocking slot 4 until we release it.
    // Latch is not opened yet; we poll the future once so it registers and enters the lane.
    let write_fut = service.execute_write("CREATE (:Q29Block)".to_string(), no_params());
    let mut write_fut = Box::pin(write_fut);
    assert!(
        poll_once(&mut write_fut).is_pending(),
        "one poll must enqueue the write"
    );
    arrived_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("writer entry latch arrival");

    // Spawn N concurrent shutdown callers, all released together.
    const N: usize = 4;
    let launch = Arc::new(Barrier::new(N));
    let mut handles = Vec::with_capacity(N);
    for _ in 0..N {
        let svc = Arc::clone(&service);
        let bar = Arc::clone(&launch);
        handles.push(thread::spawn(move || {
            bar.wait();
            svc.shutdown()
        }));
    }

    // Drain events until we see WaiterParked: proves at least one concurrent caller is waiting
    // while the first is blocked in slot 4 with the held writer.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for WaiterParked: at least one concurrent caller must park"
        );
        match events_rx.try_recv() {
            Ok(TestEvent::WaiterParked) => break,
            Ok(_) | Err(std::sync::mpsc::TryRecvError::Empty) => {
                std::thread::yield_now();
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                panic!(
                    "events channel disconnected before WaiterParked: singleflight not observed"
                );
            }
        }
    }

    // Release the held write so slot 4 can drain and shutdown completes.
    entry_latch.open();

    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    for result in &results {
        assert_eq!(
            *result,
            crate::lifecycle::ShutdownResult::Stopped,
            "concurrent caller"
        );
    }

    // Each of the nine D7 slots ran exactly once.
    let barriers = service.shutdown_coordinator().barriers();
    assert_eq!(
        barriers.len(),
        crate::lifecycle::ShutdownStep::ALL.len(),
        "nine barriers"
    );
    let steps: Vec<_> = barriers.iter().map(|b| b.step).collect();
    assert_eq!(
        steps,
        crate::lifecycle::ShutdownStep::ALL.to_vec(),
        "canonical slot order"
    );
    for b in &barriers {
        assert_eq!(
            b.outcome,
            ShutdownStepOutcome::Completed,
            "slot {:?} once",
            b.step
        );
    }

    // Repeat call returns the same cached result; barriers unchanged.
    let snapshot = barriers.clone();
    assert_eq!(
        service.shutdown(),
        crate::lifecycle::ShutdownResult::Stopped
    );
    assert_eq!(
        service.shutdown_coordinator().barriers(),
        snapshot,
        "barriers unchanged"
    );
    assert!(!db.is_serving(), "claim released");
}

// ---- 20.3-C3+C4: the exact commit test — one write before, one write after the commit point ----

/// Shutdown places one write before the storage commit point
/// and one write after it (past-commit-point write: the commit is blocked at the neutral barrier,
/// mid-commit/fsync). Shutdown cancels/rolls back the former and waits for the latter; a genuine
/// `Database::open()` reopen proves exactly one mutation landed.
///
/// The two writes cannot be literally concurrent under the single dedicated writer thread: write B
/// (`Committing`) is driven first and held mid-commit at the neutral barrier, occupying that thread.
/// Write A (`Precommit`) is then submitted; with the writer thread busy, A's job cannot be physically
/// dequeued and sits registered in the writer lane's bounded submission queue -- exactly the "still
/// queued" state Q17's queue-control arbitration cancels promptly, without waiting for physical
/// dequeue. Shutdown's slot 3 (`CancelWork`) wins that race for A; slot 4 (`FinishCommits`) waits out
/// B, which is uncancellable past commit entry.
#[tokio::test]
async fn shutdown_finishes_inflight_commit_but_cancels_precommit_work() {
    use crate::lifecycle::{Lifecycle, TestEvent, WorkClass};

    let path = tmp_path("c3c4_commit_precommit");
    let _guard = TempPath(path.clone());

    let (db, plan) = open_gated_backend(&path);
    let baseline = node_count(&db);

    struct GateRelease(grax_storage::FaultPlan);
    impl Drop for GateRelease {
        fn drop(&mut self) {
            self.0.release_blocked_commit();
        }
    }

    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let pre_drive = Arc::new(Latch::new(arrived_tx));
    let hook = WriterHook {
        pre_drive_latch: Some(Arc::clone(&pre_drive)),
        ..WriterHook::default()
    };
    let (lifecycle_tx, lifecycle_rx) = std::sync::mpsc::channel::<TestEvent>();
    let lifecycle = Lifecycle::new_with_test_event_sender(lifecycle_tx);

    let service = ExecutionService::start_with_test_hooks_and_lifecycle(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        hook,
        lifecycle,
    )
    .expect("service starts");

    // Panic-safe outer barrier release. Declared *after* `service` so it drops *before* it: dropping
    // the service synchronously joins the writer thread, which cannot finish while parked on the
    // armed barrier, so the release must already have happened when unwinding reaches that join.
    let _outer_release = GateRelease(plan.clone());

    // Enqueue write B (Committing) and wait for it to park at the pre-drive latch.
    let mut committing_fut =
        Box::pin(service.execute_write("CREATE (:CommittingWrite)".into(), no_params()));
    assert!(
        poll_once(&mut committing_fut).is_pending(),
        "committing write enqueued"
    );
    arrived_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("writer parks at pre-drive latch");

    // Arm the barrier AFTER pre-drive arrival (begin_write is past; only the commit itself blocks).
    plan.arm_blocked_commit();
    pre_drive.open();
    let reached_commit = wait_until(|| plan.blocked_commit_arrivals() >= 1);
    if !reached_commit {
        plan.release_blocked_commit();
        panic!("write never reached the armed commit page-write barrier");
    }

    // Write B is now past the pre-commit check, inside commit/fsync, holding the storage's
    // exclusive write transaction AND occupying the single dedicated writer thread. Enqueue write A
    // (Precommit): with the writer thread busy on B, A's job cannot be physically dequeued at all --
    // it sits registered in the writer lane's own bounded submission queue. That registration is
    // exactly what makes A cancellable: Q16a's queue-control arbitration lets a cancellation win a
    // still-queued job promptly, without waiting for physical dequeue (`20.3-Q17-queued-writer-cancel`).
    let mut precommit_fut =
        Box::pin(service.execute_write("CREATE (:PrecommitCancel)".into(), no_params()));
    assert!(
        poll_once(&mut precommit_fut).is_pending(),
        "precommit write enqueued"
    );

    // Start service shutdown: slot 3 CancelWork wins A's queue-control race (cancelled without ever
    // reaching the neutral barrier); slot 4 FinishCommits waits out B (past commit entry, uncancellable).
    let shutdown_result = std::thread::scope(|scope| {
        let _inner_release = GateRelease(plan.clone());

        let svc_for_shutdown = Arc::clone(&service);
        let shutdown = scope.spawn(move || svc_for_shutdown.shutdown());

        // Wait for slot 4 (FinishCommits) to genuinely park — proves B is blocking D7. CancelWork
        // (slot 3) strictly precedes this, so A's queue-control cancellation has already resolved.
        loop {
            match lifecycle_rx.recv_timeout(std::time::Duration::from_secs(10)) {
                Ok(TestEvent::ClassWaitParked(WorkClass::Writer)) => break,
                Ok(_) => continue,
                Err(_) => panic!("timed out waiting for ClassWaitParked(Writer)"),
            }
        }

        // Release the barrier: B's commit unblocks, finishes, and slot 4 drains.
        plan.release_blocked_commit();

        shutdown.join().expect("shutdown thread must not panic")
    });

    // A: cancelled, not committed.
    let precommit_result = precommit_fut.await;
    assert!(
        matches!(precommit_result, Err(ServerWriteError::Cancelled)),
        "precommit write was cancelled by shutdown, got: {precommit_result:?}"
    );

    // B: returns the definitive committed result (not Cancelled).
    let committing_outcome = committing_fut.await.expect("write must commit, not cancel");
    assert!(
        matches!(
            committing_outcome,
            grax_core::StatementOutcome::Write { .. }
        ),
        "past-commit-point write returns committed outcome, got: {committing_outcome:?}"
    );

    assert_eq!(
        shutdown_result,
        crate::lifecycle::ShutdownResult::Stopped,
        "shutdown completed Stopped after the committing write finished"
    );
    assert_eq!(
        service.query_registry_counts_for_test(),
        (0, 2),
        "shutdown leaves both accepted writes retired with no active-capacity leak"
    );
    for handle in service.retained_query_handles_for_test() {
        assert!(service.expire_retained_query_for_test(&handle));
        assert_eq!(
            service.query_state_for_test(&handle),
            QueryEntryState::Absent
        );
    }
    assert_eq!(service.query_registry_counts_for_test(), (0, 0));

    drop(service);
    drop(db);

    // Genuine reopen: exactly one mutation landed (B only; A was never applied). Checked both by
    // aggregate count AND by label -- proving specifically that B's row exists and A's does not,
    // not merely that some other row could account for the count.
    let db2 = TemporaryDatabase::create(&path, |path| grax::Database::open(path)).expect("reopen");
    assert_eq!(
        node_count(&db2),
        baseline + 1,
        "exactly the past-commit-point write is durable; the precommit write was not applied"
    );
    let committing_present = db2
        .session()
        .run("MATCH (n:CommittingWrite) RETURN n", HashMap::new())
        .expect("reopen read for CommittingWrite");
    assert_eq!(
        committing_present.rows.len(),
        1,
        "the past-commit-point write's row is present after reopen"
    );
    let precommit_absent = db2
        .session()
        .run("MATCH (n:PrecommitCancel) RETURN n", HashMap::new())
        .expect("reopen read for PrecommitCancel");
    assert_eq!(
        precommit_absent.rows.len(),
        0,
        "the cancelled precommit write's row is absent after reopen"
    );
}

// ---- 20.3-L1: seven-case lifecycle table -------------------------------------------------------

#[cfg(test)]
#[derive(Debug, Clone, Copy)]
enum LifecycleCase {
    Queued,
    Admitted,
    ActiveRead,
    FullChannel,
    Precommit,
    Committing,
    ResponseLost,
}

/// Case 1 — Queued: write submitted AFTER Draining → AdmissionClosed (never registered).
async fn run_lifecycle_queued_case(path: TemporaryPath) {
    let _guard = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let service = Arc::new(
        ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service"),
    );
    let svc = Arc::clone(&service);
    let shutdown_thread = std::thread::spawn(move || svc.shutdown());

    // Yield until admission is sealed (Draining).
    loop {
        let s = service.state();
        if s == crate::service::ServiceState::Draining
            || s == crate::service::ServiceState::Stopping
            || s == crate::service::ServiceState::Stopped
        {
            break;
        }
        tokio::task::yield_now().await;
    }

    let write_result = service
        .execute_write("CREATE (:L1Queued)".into(), no_params())
        .await;
    assert!(
        matches!(write_result, Err(ServerWriteError::AdmissionClosed)),
        "[{:?}] expected AdmissionClosed, got: {write_result:?}",
        LifecycleCase::Queued
    );

    let result = shutdown_thread.join().expect("shutdown joins");
    assert_eq!(
        result,
        crate::lifecycle::ShutdownResult::Stopped,
        "[{:?}] shutdown must be Stopped",
        LifecycleCase::Queued
    );
}

/// Case 2 — Admitted: registered reader at semaphore-wait → Cancelled on shutdown.
async fn run_lifecycle_admitted_case(path: TemporaryPath) {
    let _guard = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let (blocker_tx, blocker_rx) = std::sync::mpsc::channel::<()>();
    let blocker_latch = Arc::new(CapLatch::new(blocker_tx));
    // Panic-safe: opens the blocker latch on any exit (including the deadline assertion below
    // panicking), so the uncancellable blocked read never outlives the test and hangs runtime
    // teardown. `open()` is idempotent, so this is harmless alongside the explicit open below.
    struct CapLatchRelease(Arc<CapLatch>);
    impl Drop for CapLatchRelease {
        fn drop(&mut self) {
            self.0.open();
        }
    }
    let _latch_release = CapLatchRelease(Arc::clone(&blocker_latch));
    let mut blocker_hook = TestHook::default();
    blocker_hook.latch = Some(Arc::clone(&blocker_latch));

    let config = ServerConfig {
        max_read_concurrency: 1,
        ..ServerConfig::default()
    };
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        config,
        blocker_hook,
        WriterHook::default(),
    )
    .expect("start service");

    let svc_b = Arc::clone(&service);
    let blocker_task = tokio::spawn(async move {
        svc_b
            .execute_read("RETURN 1 AS n".into(), no_params())
            .await
    });
    loop {
        if blocker_rx.try_recv().is_ok() {
            break;
        }
        tokio::task::yield_now().await;
    }
    // Baseline captured AFTER the blocker holds its permit+admission reservations, so the later
    // post-cancellation comparison isolates the target's own contribution.
    let baseline_query = service.governor().in_use_by(grax_core::MemoryOwner::Query);
    let baseline_output = service
        .governor()
        .in_use_by(grax_core::MemoryOwner::OutputChannel);

    let svc_t = Arc::clone(&service);
    let target_task = tokio::spawn(async move {
        svc_t
            .execute_read("RETURN 2 AS n".into(), no_params())
            .await
    });
    // Deterministic barrier: `read_queue_depth()` counts admitted+reserved reads not yet holding an
    // execution permit (including the FIFO front waiter) — exactly the "admitted, queued at the
    // semaphore" state this case proves. `max_read_concurrency: 1` and the blocker already holding
    // the only permit guarantee the target can only reach `read_queue_depth() == 1`, never acquire.
    // An async yield loop (not the sync `wait_until` busy-wait) is required here: the target task is
    // spawned on this same current-thread runtime and only makes progress when this task yields.
    let admitted_deadline = Instant::now() + Duration::from_secs(10);
    while service.read_queue_depth() != 1 {
        assert!(
            Instant::now() < admitted_deadline,
            "[{:?}] target never reached the admitted/queued-at-semaphore state",
            LifecycleCase::Admitted
        );
        tokio::task::yield_now().await;
    }

    // Shutdown on OS thread with its own runtime — slot 3 CancelWork fires the target's token.
    let svc_shutdown = Arc::clone(&service);
    let shutdown_thread = std::thread::spawn(move || svc_shutdown.shutdown());

    // Target exits with Cancelled (token fired by CancelWork, semaphore select! exits).
    let target_result = target_task.await.expect("target task joins");
    assert!(
        matches!(target_result, Err(ServerReadError::Cancelled)),
        "[{:?}] admitted reader must be Cancelled",
        LifecycleCase::Admitted
    );

    // Resource baseline (A9): the cancelled admitted read releases its admission-queue slot and its
    // `Query`/`OutputChannel` admission-lease reservations (reserved at admission, before the
    // execution permit), leaving only the still-active blocker's contribution.
    assert!(
        wait_until(|| {
            service.read_queue_depth() == 0
                && service.governor().in_use_by(grax_core::MemoryOwner::Query) == baseline_query
                && service
                    .governor()
                    .in_use_by(grax_core::MemoryOwner::OutputChannel)
                    == baseline_output
        }),
        "[{:?}] cancelled admitted read releases its queue slot and admission-lease reservations",
        LifecycleCase::Admitted
    );

    // Release latch so blocker\'s blocking closure exits and slot 6 can drain.
    blocker_latch.open();
    let _ = blocker_task.await;

    let report = shutdown_thread.join().expect("shutdown joins");
    assert_eq!(
        report,
        crate::lifecycle::ShutdownResult::Stopped,
        "[{:?}] Stopped",
        LifecycleCase::Admitted
    );
}

/// Case 3 — ActiveRead: reader has permit, parked inside spawn_blocking → Cancelled on shutdown.
async fn run_lifecycle_active_read_case(path: TemporaryPath) {
    use crate::lifecycle::{Lifecycle, ShutdownStep, ShutdownStepOutcome, TestEvent};

    let _guard = TempPath(path.clone());
    let db = quiesced_db(&path);
    // Seed nodes so the traverse engine processes multiple rows and checks the cancel token.
    {
        let w = db.storage().begin_write().expect("seed write");
        let label = w.intern_label("L1ActiveRead").expect("intern");
        for _ in 0..5 {
            let _ = w
                .create_node(vec![label], Default::default())
                .expect("node");
        }
        w.commit().expect("commit seed");
    }

    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let latch = Arc::new(CapLatch::new(arrived_tx));
    let mut hook = TestHook::default();
    hook.latch = Some(Arc::clone(&latch));

    let (events_tx, events_rx) = std::sync::mpsc::channel::<TestEvent>();
    let lifecycle = Lifecycle::new_with_test_event_sender(events_tx);
    let service = ExecutionService::start_with_test_hooks_and_lifecycle(
        db.clone(),
        ServerConfig::default(),
        hook,
        WriterHook::default(),
        lifecycle,
    )
    .expect("start service");
    let baseline_snap = db.storage().open_read_txn_count();
    let baseline_query = service.governor().in_use_by(grax_core::MemoryOwner::Query);
    let baseline_output = service
        .governor()
        .in_use_by(grax_core::MemoryOwner::OutputChannel);

    let svc = Arc::clone(&service);
    let read_task = tokio::spawn(async move {
        svc.execute_read("MATCH (n:L1ActiveRead) RETURN n".into(), no_params())
            .await
    });
    // Yield until latch entry (blocking closure parked AFTER columns — drive not yet started).
    loop {
        if arrived_rx.try_recv().is_ok() {
            break;
        }
        tokio::task::yield_now().await;
    }

    let svc_shutdown = Arc::clone(&service);
    let shutdown_thread = std::thread::spawn(move || svc_shutdown.shutdown());

    // Wait for CancelWork barrier (not just Draining) before releasing the latch.
    // CancelWork fires AFTER CloseAdmission, so Draining is insufficient.
    loop {
        match events_rx.try_recv() {
            Ok(TestEvent::BarrierRecorded(b))
                if b.step == ShutdownStep::CancelWork
                    && b.outcome == ShutdownStepOutcome::Completed =>
            {
                break
            }
            _ => tokio::task::yield_now().await,
        }
    }
    latch.open(); // drive starts, traverse checks cancelled token → Err(Cancelled)

    let mut handle = read_task
        .await
        .expect("read task joins")
        .expect("handle after columns");
    // Drain: traverse engine observed cancel between rows → Terminal(Err(Cancelled)).
    loop {
        match handle.next_batch().await {
            Ok(Some(_)) => {}
            Ok(None) => panic!(
                "[{:?}] clean EOF unexpected; expected Cancelled",
                LifecycleCase::ActiveRead
            ),
            Err(e) if e.code() == grax_core::ErrorCode::Cancelled => break,
            Err(other) => panic!(
                "[{:?}] unexpected error: {other:?}",
                LifecycleCase::ActiveRead
            ),
        }
    }
    drop(handle);

    // Resource baseline (A6): the cancelled active read releases its execution permit, admission
    // queue slot, open snapshot, and `Query`/`OutputChannel` admission-lease reservations back to
    // the pre-read baseline.
    assert!(
        wait_until(|| {
            service.active_reads() == 0
                && service.read_queue_depth() == 0
                && db.storage().open_read_txn_count() == baseline_snap
                && service
                    .governor()
                    .in_use_by(grax_core::MemoryOwner::Query)
                    == baseline_query
                && service
                    .governor()
                    .in_use_by(grax_core::MemoryOwner::OutputChannel)
                    == baseline_output
        }),
        "[{:?}] cancelled active read releases permit, queue slot, snapshot, and admission-lease reservations",
        LifecycleCase::ActiveRead
    );

    let report = shutdown_thread.join().expect("shutdown joins");
    assert_eq!(
        report,
        crate::lifecycle::ShutdownResult::Stopped,
        "[{:?}] Stopped",
        LifecycleCase::ActiveRead
    );
}

/// Case 4 — FullChannel: producer blocked in retry loop (channel full) → Cancelled on shutdown.
async fn run_lifecycle_full_channel_case(path: TemporaryPath) {
    use crate::lifecycle::{Lifecycle, ShutdownStep, ShutdownStepOutcome, TestEvent};

    let _guard = TempPath(path.clone());
    let db = quiesced_db(&path);
    {
        let w = db.storage().begin_write().expect("seed write");
        let label = w.intern_label("L1FullChan").expect("intern");
        // Seed 1025 rows: 2+ batches (SERVER_READ_BATCH_ROWS=1024).
        for _ in 0..1025 {
            let _ = w
                .create_node(vec![label], Default::default())
                .expect("node");
        }
        w.commit().expect("commit seed");
    }

    let (full_tx, full_rx) = std::sync::mpsc::channel::<()>();
    let full_hold = Arc::new(CapLatch::new(full_tx));
    let mut hook = TestHook::default();
    hook.full_channel_hold = Some(Arc::clone(&full_hold));

    let (events_tx, events_rx) = std::sync::mpsc::channel::<TestEvent>();
    let lifecycle = Lifecycle::new_with_test_event_sender(events_tx);
    let config = ServerConfig {
        batch_channel_capacity: 1,
        ..ServerConfig::default()
    };
    let service = ExecutionService::start_with_test_hooks_and_lifecycle(
        db.clone(),
        config,
        hook,
        WriterHook::default(),
        lifecycle,
    )
    .expect("start service");
    let baseline_snap = db.storage().open_read_txn_count();
    let baseline_query = service.governor().in_use_by(grax_core::MemoryOwner::Query);
    let baseline_output = service
        .governor()
        .in_use_by(grax_core::MemoryOwner::OutputChannel);

    let svc = Arc::clone(&service);
    let read_task = tokio::spawn(async move {
        svc.execute_read("MATCH (n:L1FullChan) RETURN n".into(), no_params())
            .await
    });

    // Wait for producer to be parked in the Full retry loop.
    loop {
        if full_rx.try_recv().is_ok() {
            break;
        }
        tokio::task::yield_now().await;
    }

    let svc_shutdown = Arc::clone(&service);
    let shutdown_thread = std::thread::spawn(move || svc_shutdown.shutdown());

    // Wait for CancelWork barrier before releasing the full_hold.
    loop {
        match events_rx.try_recv() {
            Ok(TestEvent::BarrierRecorded(b))
                if b.step == ShutdownStep::CancelWork
                    && b.outcome == ShutdownStepOutcome::Completed =>
            {
                break
            }
            _ => tokio::task::yield_now().await,
        }
    }
    full_hold.open(); // retry loop checks cancel.is_cancelled() → exits

    let mut handle = read_task
        .await
        .expect("read task joins")
        .expect("full-channel handle");
    loop {
        match handle.next_batch().await {
            Ok(Some(_)) => {}
            Ok(None) => panic!(
                "[{:?}] unexpected EOF; expected Cancelled",
                LifecycleCase::FullChannel
            ),
            Err(e) if e.code() == grax_core::ErrorCode::Cancelled => break,
            Err(other) => panic!(
                "[{:?}] expected Cancelled, got: {other:?}",
                LifecycleCase::FullChannel
            ),
        }
    }
    drop(handle);

    // Resource baseline (A6): the cancelled full-channel read releases its execution permit,
    // admission queue slot, open snapshot, and `Query`/`OutputChannel` admission-lease/channel
    // reservations back to baseline.
    assert!(
        wait_until(|| {
            service.active_reads() == 0
                && service.read_queue_depth() == 0
                && db.storage().open_read_txn_count() == baseline_snap
                && service
                    .governor()
                    .in_use_by(grax_core::MemoryOwner::Query)
                    == baseline_query
                && service
                    .governor()
                    .in_use_by(grax_core::MemoryOwner::OutputChannel)
                    == baseline_output
        }),
        "[{:?}] cancelled full-channel read releases permit, queue slot, snapshot, and channel reservation",
        LifecycleCase::FullChannel
    );

    let report = shutdown_thread.join().expect("shutdown joins");
    assert_eq!(
        report,
        crate::lifecycle::ShutdownResult::Stopped,
        "[{:?}] shutdown must be Stopped",
        LifecycleCase::FullChannel
    );
}

/// Case 5 — Precommit: write queued at gate → Cancelled on shutdown (mirrors C3).
async fn run_lifecycle_precommit_case(path: TemporaryPath) {
    let _guard = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let service =
        ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
    let baseline = node_count(&db);

    let held = db.storage().begin_write().expect("hold write gate");

    let mut write_fut =
        Box::pin(service.execute_write("CREATE (:L1Precommit)".into(), no_params()));
    assert!(poll_once(&mut write_fut).is_pending(), "write enqueued");
    assert!(
        wait_until(|| db.storage().write_waiter_count() >= 1),
        "[{:?}] write must queue at gate",
        LifecycleCase::Precommit
    );

    let svc_shutdown = Arc::clone(&service);
    let shutdown_thread = std::thread::spawn(move || svc_shutdown.shutdown());

    assert!(
        wait_until(|| db.storage().write_waiter_count() == 0),
        "[{:?}] cancelled write must leave gate queue",
        LifecycleCase::Precommit
    );
    drop(held);

    let write_result = write_fut.await;
    assert!(
        matches!(write_result, Err(ServerWriteError::Cancelled)),
        "[{:?}] precommit write must be Cancelled, got: {write_result:?}",
        LifecycleCase::Precommit
    );

    let report = shutdown_thread.join().expect("shutdown joins");
    assert_eq!(
        report,
        crate::lifecycle::ShutdownResult::Stopped,
        "[{:?}] shutdown must be Stopped",
        LifecycleCase::Precommit
    );

    // Reopen (A11, mirrors C3): the gate-wait-cancelled precommit write is definitely absent.
    drop(service);
    drop(db);
    let db2 = TemporaryDatabase::create(&path, |path| grax::Database::open(path)).expect("reopen");
    assert_eq!(
        node_count(&db2),
        baseline,
        "[{:?}] precommit write must not be applied; reopen confirms absence",
        LifecycleCase::Precommit
    );
    let precommit_absent = db2
        .session()
        .run("MATCH (n:L1Precommit) RETURN n", no_params())
        .expect("reopen read for L1Precommit");
    assert_eq!(
        precommit_absent.rows.len(),
        0,
        "[{:?}] the cancelled precommit write's row is specifically absent after reopen",
        LifecycleCase::Precommit
    );
}

/// Case 6 — Committing: past-commit-point write finishes; reopen confirms presence (mirrors C4).
async fn run_lifecycle_committing_case(path: TemporaryPath) {
    use crate::lifecycle::{Lifecycle, TestEvent, WorkClass};

    let _guard = TempPath(path.clone());
    let (db, plan) = open_gated_backend(&path);
    let baseline = node_count(&db);

    struct GateRelease(grax_storage::FaultPlan);
    impl Drop for GateRelease {
        fn drop(&mut self) {
            self.0.release_blocked_commit();
        }
    }
    let _outer_release = GateRelease(plan.clone());

    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let pre_drive = Arc::new(Latch::new(arrived_tx));
    let hook = WriterHook {
        pre_drive_latch: Some(Arc::clone(&pre_drive)),
        ..WriterHook::default()
    };
    let (lifecycle_tx, lifecycle_rx) = std::sync::mpsc::channel::<TestEvent>();
    let lifecycle = Lifecycle::new_with_test_event_sender(lifecycle_tx);

    let service = ExecutionService::start_with_test_hooks_and_lifecycle(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        hook,
        lifecycle,
    )
    .expect("service starts");

    let mut write_fut =
        Box::pin(service.execute_write("CREATE (:L1Committing)".into(), no_params()));
    assert!(poll_once(&mut write_fut).is_pending(), "write enqueued");
    arrived_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("pre-drive latch");

    plan.arm_blocked_commit();
    pre_drive.open();
    assert!(
        wait_until(|| plan.blocked_commit_arrivals() >= 1),
        "[{:?}] commit page write must arrive",
        LifecycleCase::Committing
    );

    let shutdown_result = std::thread::scope(|scope| {
        let _inner_release = GateRelease(plan.clone());
        let svc_for_shutdown = Arc::clone(&service);
        let shutdown = scope.spawn(move || svc_for_shutdown.shutdown());
        loop {
            match lifecycle_rx.recv_timeout(std::time::Duration::from_secs(10)) {
                Ok(TestEvent::ClassWaitParked(WorkClass::Writer)) => break,
                Ok(_) => continue,
                Err(_) => panic!(
                    "[{:?}] timed out waiting for ClassWaitParked(Writer)",
                    LifecycleCase::Committing
                ),
            }
        }
        plan.release_blocked_commit();
        shutdown.join().expect("shutdown thread must not panic")
    });

    let write_outcome = write_fut.await.expect("[Committing] write must commit");
    assert!(
        matches!(write_outcome, grax_core::StatementOutcome::Write { .. }),
        "[{:?}] past-commit write must return committed outcome",
        LifecycleCase::Committing
    );
    assert_eq!(shutdown_result, crate::lifecycle::ShutdownResult::Stopped);

    drop(service);
    drop(db);
    let db2 = TemporaryDatabase::create(&path, |path| grax::Database::open(path)).expect("reopen");
    assert_eq!(
        node_count(&db2),
        baseline + 1,
        "[{:?}] committing write must be durable",
        LifecycleCase::Committing
    );
}

/// Case 7 — ResponseLost: receiver dropped before terminal → write_outcome delivered=false (mirrors Q22).
async fn run_lifecycle_response_lost_case(path: TemporaryPath) {
    use crate::lifecycle::{Lifecycle, WorkKind};

    let _guard = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let session = crate::querylog_capture::begin_session();

    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry_latch = Arc::new(Latch::new(entry_tx));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry_latch)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(8), claim(&db), hook).expect("build lane");
    let lifecycle = Lifecycle::new();

    // Sentinel: parks the writer thread at the entry latch.
    let sentinel_parsed = parse_statement("CREATE (:L1Sentinel)").expect("parse");
    let (sentinel_reg, sentinel_handoff) = lifecycle
        .register_work_with_handoff(WorkKind::PlainWrite, CancellationToken::new())
        .expect("register sentinel");
    let mut sentinel = Box::pin(lane.execute_write_parsed_registered(
        "CREATE (:L1Sentinel)".into(),
        sentinel_parsed,
        no_params(),
        CancellationToken::new(),
        None,
        Some("l1-sentinel"),
        sentinel_reg,
        sentinel_handoff,
    ));
    assert!(poll_once(&mut sentinel).is_pending(), "sentinel enqueued");
    // Wait for sentinel to arrive at entry latch (writer OS thread runs independently).
    assert!(
        wait_until(|| entry_rx.try_recv().is_ok()),
        "sentinel at entry latch"
    );

    // Target: submit, drop its future immediately (drops the oneshot receiver).
    let target_token = CancellationToken::new();
    let target_parsed = parse_statement("CREATE (:L1ResponseLost)").expect("parse");
    let (target_reg, target_handoff) = lifecycle
        .register_work_with_handoff(WorkKind::PlainWrite, target_token.clone())
        .expect("register target");
    let target_fut = lane.execute_write_parsed_registered(
        "CREATE (:L1ResponseLost)".into(),
        target_parsed,
        no_params(),
        target_token.clone(),
        None,
        Some("l1-response-lost"),
        target_reg,
        target_handoff,
    );
    let mut target_fut = Box::pin(target_fut);
    assert!(poll_once(&mut target_fut).is_pending(), "target enqueued");
    drop(target_fut); // drops the oneshot receiver

    // Cancel: queue-control fires, send fails with ReceiverDropped → delivered=false.
    target_token.cancel();

    // Release sentinel so the writer thread can process target and then sentinel.
    entry_latch.open();
    sentinel.await.expect("sentinel commits");

    // Read the write_outcome event for the target.
    let captured = session.events();
    let outcome = write_outcome_for_request(&captured, "l1-response-lost");
    assert_eq!(
        outcome.get("delivered").map(String::as_str),
        Some("false"),
        "[{:?}] response-lost must have delivered=false",
        LifecycleCase::ResponseLost
    );
    assert_eq!(
        outcome.get("status").map(String::as_str),
        Some("failed"),
        "[{:?}] response-lost must have status=failed",
        LifecycleCase::ResponseLost
    );
    assert!(
        outcome.get("code").is_some_and(|c| c.contains("Cancelled")),
        "[{:?}] response-lost code must contain Cancelled: {:?}",
        LifecycleCase::ResponseLost,
        outcome.get("code")
    );
    // 22a-s21: poll rather than assert immediately — `sentinel.await` resolves on the oneshot response
    // (`process_job`'s tail step 2), which precedes `drop(owner)` (step 4, registration last) on the
    // dedicated writer thread; the two threads race under ordinary libtest parallelism. Mirrors the
    // identical "registration is the last owner field" checkpoint at line ~4648 in this file.
    assert!(
        wait_until(|| lifecycle.registered_work_count(crate::lifecycle::WorkClass::Writer) == 0),
        "[{:?}] all writer registrations must have dropped",
        LifecycleCase::ResponseLost
    );
}

// ---- 20.3-L1: final assembly — seven-case lifecycle table test ---------------------------------

/// The canonical seven-case lifecycle table proves exactly the required terminal for
/// each of: queued, admitted, active-read, full-channel, precommit, committing, response-lost.
#[tokio::test]
async fn lifecycle_shutdown_table_queued_admitted_active_read_full_channel_precommit_committing_response_lost(
) {
    run_lifecycle_queued_case(tmp_path("l1-queued")).await;
    run_lifecycle_admitted_case(tmp_path("l1-admitted")).await;
    run_lifecycle_active_read_case(tmp_path("l1-active-read")).await;
    run_lifecycle_full_channel_case(tmp_path("l1-full-channel")).await;
    run_lifecycle_precommit_case(tmp_path("l1-precommit")).await;
    run_lifecycle_committing_case(tmp_path("l1-committing")).await;
    run_lifecycle_response_lost_case(tmp_path("l1-response-lost")).await;
}

// ---- S3a-c Story 7: direct-entry terminal publication ------------------------------------------

/// AC10 across the PUBLIC direct entry points. `execute_read`/`execute_write` register a query
/// themselves and, unlike the controlled adapter path, can return before any unwind owner exists —
/// so their post-registration failures must claim their own terminal or the winner would be missing
/// entirely.
#[tokio::test]
async fn direct_service_entry_points_publish_exactly_one_terminal_outcome() {
    let path = tmp_path("direct-terminal-winner");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let service = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");

    // The direct entry points mint their own handle, so each execution is identified by the entry it
    // newly leaves in the registry.
    let new_winner = |before: &[QueryHandle]| {
        let after = service.retained_query_handles_for_test();
        let mut fresh: Vec<QueryHandle> = after
            .into_iter()
            .filter(|handle| !before.contains(handle))
            .collect();
        assert_eq!(fresh.len(), 1, "exactly one query retired per execution");
        let handle = fresh.pop().expect("the retired handle");
        service
            .query_terminal_for_test(&handle)
            .expect("a retired query published a terminal winner")
    };

    let before = service.retained_query_handles_for_test();
    service
        .execute_write("CREATE (:TerminalWinner)".to_owned(), HashMap::new())
        .await
        .expect("clean write");
    assert_eq!(new_winner(&before), QueryTerminalOutcome::Clean);

    let before = service.retained_query_handles_for_test();
    let write_error = service
        .execute_write("THIS IS NOT VALID @".to_owned(), HashMap::new())
        .await
        .expect_err("write parse failure");
    assert_eq!(
        new_winner(&before),
        QueryTerminalOutcome::Error(write_error.code())
    );

    let before = service.retained_query_handles_for_test();
    let mut read = service
        .execute_read(
            "MATCH (n:TerminalWinner) RETURN n".to_owned(),
            HashMap::new(),
        )
        .await
        .expect("clean read starts");
    while read.next_batch().await.expect("read batches").is_some() {}
    drop(read);
    assert_eq!(new_winner(&before), QueryTerminalOutcome::Clean);

    let before = service.retained_query_handles_for_test();
    let read_error = service
        .execute_read("THIS IS NOT VALID @".to_owned(), HashMap::new())
        .await
        .err()
        .expect("read parse failure");
    assert_eq!(
        new_winner(&before),
        QueryTerminalOutcome::Error(read_error.code())
    );

    // A lifecycle rejection returns BEFORE the work registration exists, which is the exit the
    // controlled adapter path cannot reach on these entry points.
    assert_eq!(
        service.shutdown(),
        crate::lifecycle::ShutdownResult::Stopped
    );
    let before = service.retained_query_handles_for_test();
    let closed = service
        .execute_read("MATCH (n) RETURN n".to_owned(), HashMap::new())
        .await
        .err()
        .expect("admission is closed after shutdown");
    assert_eq!(
        new_winner(&before),
        QueryTerminalOutcome::Error(closed.code())
    );

    let before = service.retained_query_handles_for_test();
    let closed_write = service
        .execute_write("CREATE (:Rejected)".to_owned(), HashMap::new())
        .await
        .expect_err("admission is closed after shutdown");
    assert_eq!(
        new_winner(&before),
        QueryTerminalOutcome::Error(closed_write.code())
    );
}

// ---- S3a-c Story 14 (Pass 9): commit-critical terminal truth --------------------------------------
//
// Stories 8/9 already implement the commit-entry (`writer.rs:2037-2069`) and pre-dispatch-engine
// (`writer.rs:2176-2220`) `close_control` closures; Stories 10-13 already implement each cause's own
// claim path. What no existing test proves is the two together, end-to-end, on both sides of the
// win/lose boundary: a real production cause producer racing the real writer thread's actual closure
// instant, through the real `ExecutionService`. The PlainWrite tests' oracle is reopened on-disk
// durability; the Dispatch tests' oracle is a live `db.indexes()` read (no reopen), matching Story
// 9's own established convention for that boundary (see each test's own doc comment for its exact
// oracle). Administrative termination (Story 13, Pass 8) is the deterministic representative cause
// used throughout — it is synchronously injectable at an exact instant from the test thread,
// isolating the boundary race (this pass's only unproven fact) from the cause mechanism itself
// (already proven).

/// The labels currently carrying an index, read directly off `db` (mirrors
/// `http::phase5_tests::index_labels`, duplicated here rather than shared because that helper is
/// private to a different `#[cfg(test)]` module).
fn index_labels(db: &Database) -> Vec<String> {
    db.indexes()
        .expect("list indexes")
        .value()
        .iter()
        .map(|index| index.label.clone())
        .collect()
}

/// Panic-safe RAII latch release: a failed assertion between parking a writer job and releasing its
/// latch must never leave that job — and the single writer thread it holds — parked through test
/// teardown. Every Story 14 test below declares this guard immediately after its `service` starts
/// (never before, and never merely relying on an incidental `Arc` clone held by a spawned task), so
/// reverse local-drop order opens the latch strictly BEFORE `service` itself is dropped and joins the
/// writer thread — mirroring `fsync_durability_scenario`'s own local `OpenLatchOnDrop`/
/// `ReleaseBarrierOnDrop` idiom, promoted here to module scope for reuse across all four tests.
/// `open()` is idempotent, so a redundant open on the normal (already-released) path is harmless.
struct OpenLatchOnDrop(Arc<Latch>);
impl Drop for OpenLatchOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

/// The `FaultPlan` counterpart of [`OpenLatchOnDrop`]: releases an armed blocked-commit barrier on
/// any exit path, including a mid-assertion panic, so a parked commit can never strand the writer
/// thread through teardown.
struct ReleaseBarrierOnDrop(grax_storage::FaultPlan);
impl Drop for ReleaseBarrierOnDrop {
    fn drop(&mut self) {
        self.0.release_blocked_commit();
    }
}

/// Story 14, boundary 1 (PlainWrite commit entry), precommit side: administrative termination that
/// wins BEFORE Story 8's commit-entry closure refuses the durable commit. Upgrades Pass 5's own
/// synthetic-claim proof (`http::phase5_tests::
/// a_terminal_claimed_before_commit_entry_refuses_the_durable_write`) to the real Pass 8 production
/// causer, reached through the real `ExecutionService::execute_query_controlled` entry point.
#[tokio::test]
async fn administrative_termination_before_commit_entry_rolls_back_the_write() {
    let path = tmp_path("p9-commit-entry-admin-precommit");
    let _g = TempPath(path.clone());
    let db =
        TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create database");
    let baseline = node_count(&db);
    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let latch = Arc::new(Latch::new(arrived_tx));
    let writer_hook = WriterHook {
        pre_drive_latch: Some(Arc::clone(&latch)),
        ..WriterHook::default()
    };
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        writer_hook,
    )
    .expect("start service");
    // Declared AFTER `service` so reverse local-drop order opens the latch BEFORE `service` is
    // dropped and joins its writer thread — a failed assertion below can never strand the parked job.
    let _open_latch = OpenLatchOnDrop(Arc::clone(&latch));

    let handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([91; 16]));
    let cancel = CancellationToken::new();
    let registration = service
        .register_query(handle.clone(), cancel.clone())
        .expect("register administrative target");
    let deadline = service
        .normalize_query_deadline(None)
        .expect("default deadline normalizes");
    let control = ExecutionControl::registered(cancel, deadline, registration);

    let query_service = Arc::clone(&service);
    let query = tokio::task::spawn(async move {
        let mut lane_out: Option<&'static str> = None;
        query_service
            .execute_query_controlled(
                QueryMode::Write,
                "CREATE (:AdminPrecommit14)".to_string(),
                no_params(),
                None,
                &mut lane_out,
                control,
            )
            .await
    });

    tokio::task::spawn_blocking(move || {
        arrived_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the write parks at the writer's pre-drive latch");
    })
    .await
    .expect("arrival waiter does not panic");

    assert_eq!(
        service.administratively_terminate_query_for_test(&handle),
        Ok(Some(QueryTerminalClaimResult::Won)),
        "control is still open while the job is parked before its drive"
    );
    latch.open();

    let result = query.await.expect("query task did not panic");
    let error = match result {
        Err(e) => e,
        Ok(_) => panic!("a refused commit entry cannot report success"),
    };
    // Cancelling the query's real token (unlike Pass 5's own synthetic `claim_cause`-only proof,
    // Story 13's `administratively_terminate` also cancels it) can be observed either by the drive's
    // own cooperative traversal check OR by `commit_with_fallible_entry`'s pre-entry token check OR by
    // the `close_control` refusal inside `on_commit_entry` — all three are "never committed" outcomes
    // that stay `code()`-correct (`map_drive_error`'s doc comment), so the assertion here is the
    // invariant Story 14 owns (a definitive Cancelled failure, never success), not one specific nested
    // shape.
    assert!(
        matches!(error, ServerQueryError::Write(_)),
        "a refused commit must surface as a write-domain error, got {error:?}"
    );
    assert_eq!(
        error.code(),
        ErrorCode::Cancelled,
        "administrative termination reuses the existing Cancelled execution error, got {error:?}"
    );
    assert_eq!(
        service.query_terminal_for_test(&handle),
        Some(QueryTerminalOutcome::Reason(
            grax_wire::WireTerminalReason::AdministrativeTermination
        )),
        "the writer's own error claim lost to the cause that won before the boundary"
    );

    assert_eq!(service.shutdown(), ShutdownResult::Stopped);
    drop(service);
    drop(db);
    let reopened = TemporaryDatabase::create(&path, |path| Database::open(path)).expect("reopen");
    assert_eq!(
        node_count(&reopened),
        baseline,
        "a commit-entry refusal must leave no durable mutation"
    );
}

/// Story 14, boundary 1 (PlainWrite commit entry), post-entry side: administrative termination
/// attempted AFTER Story 8's commit-entry closure has already succeeded — while the commit is
/// genuinely in flight, blocked at the neutral barrier, exactly as
/// `disconnect_during_commit_scenario` reaches, but here through a real `ExecutionService` with a
/// live `QueryRegistration` so the racing cause has something to (fail to) claim. The attempt is
/// refused (`Ok(None)`, control already closed), the commit completes, and the terminal outcome is
/// the writer's own `Clean` — never overwritten by the losing administrative attempt.
#[tokio::test]
async fn administrative_termination_after_commit_entry_cannot_interrupt_fsync() {
    let path = tmp_path("p9-commit-entry-admin-postentry");
    let _g = TempPath(path.clone());
    let (db, plan) = open_gated_backend(&path);
    let baseline = node_count(&db);

    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let pre_drive = Arc::new(Latch::new(arrived_tx));
    let writer_hook = WriterHook {
        pre_drive_latch: Some(Arc::clone(&pre_drive)),
        ..WriterHook::default()
    };
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        writer_hook,
    )
    .expect("start gated service");
    // Both declared AFTER `service` so reverse local-drop order releases the (possibly-armed) barrier
    // and opens the latch BEFORE `service` is dropped and joins its writer thread — structurally,
    // not merely because a spawned query task happens to hold another `Arc` to the service.
    let _release_gate = ReleaseBarrierOnDrop(plan.clone());
    let _open_pre_drive = OpenLatchOnDrop(Arc::clone(&pre_drive));

    let handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([92; 16]));
    let cancel = CancellationToken::new();
    let registration = service
        .register_query(handle.clone(), cancel.clone())
        .expect("register administrative target");
    let deadline = service
        .normalize_query_deadline(None)
        .expect("default deadline normalizes");
    let control = ExecutionControl::registered(cancel, deadline, registration);

    let query_service = Arc::clone(&service);
    let query = tokio::task::spawn(async move {
        let mut lane_out: Option<&'static str> = None;
        query_service
            .execute_query_controlled(
                QueryMode::Write,
                "CREATE (:AdminPostEntry14)".to_string(),
                no_params(),
                None,
                &mut lane_out,
                control,
            )
            .await
    });

    tokio::task::spawn_blocking({
        let arrived_rx = arrived_rx;
        move || {
            arrived_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("the write parks after gate acquisition and before drive");
        }
    })
    .await
    .expect("arrival waiter does not panic");

    // Arm only after the pre-drive arrival, then release: the drive reaches and blocks at the
    // neutral barrier, which is strictly AFTER `on_commit_entry`/`close_control` already ran
    // (`grax-storage/src/db.rs`'s `commit_with_fallible_entry` calls `on_commit_entry()` before taking
    // the transaction it commits).
    plan.arm_blocked_commit();
    pre_drive.open();
    let reached_commit = wait_until(|| plan.blocked_commit_arrivals() > 0);
    if !reached_commit {
        plan.release_blocked_commit();
        panic!("the write never reached the armed in-commit page-write barrier");
    }

    assert_eq!(
        service.administratively_terminate_query_for_test(&handle),
        Ok(None),
        "control is already closed once the real commit-entry callback has succeeded"
    );
    plan.release_blocked_commit();

    let result = query.await.expect("query task did not panic");
    result.expect(
        "a post-entry-refused administrative attempt cannot turn a durable commit into a failure",
    );
    assert_eq!(
        service.query_terminal_for_test(&handle),
        Some(QueryTerminalOutcome::Clean),
        "the writer's own Clean claim is the truth; the losing administrative attempt never claimed"
    );

    drop(service);
    drop(db);
    let reopened = TemporaryDatabase::create(&path, |path| Database::open(path))
        .expect("reopen after in-flight administrative attempt");
    assert_eq!(
        node_count(&reopened),
        baseline + 1,
        "reopened data proves the commit-in-flight write landed despite the losing attempt"
    );
}

/// Story 14, boundary 2 (Dispatch/DDL pre-engine closure), precommit side: administrative termination
/// wins strictly AFTER the DDL dispatch job has been dequeued (won Q16a `Dequeued`, transferring
/// ownership to the writer thread) but BEFORE it reaches Story 9's pre-engine `close_control` —
/// parked at `entry_latch`, exactly the rendezvous Story 9's own
/// `dispatch_closes_terminal_control_at_its_uncancellable_dequeue_boundary` Row 1 uses. This is the
/// only park point that actually exercises `close_control`'s refusal: terminating any earlier (e.g.
/// merely queued behind a sentinel) instead cancels the token while Q17's queue-control callback is
/// still armed, which wins the DISTINCT queue-control edge and discards the job before it ever
/// dequeues — never reaching, and so never proving, the pre-engine closure this test owns. The
/// dispatch engine is never entered — no index is created — and the delivered error reuses
/// `Cancelled`.
#[tokio::test]
async fn administrative_termination_before_dispatch_closure_never_enters_the_engine() {
    let path = tmp_path("p9-dispatch-admin-precommit");
    let _g = TempPath(path.clone());
    let db =
        TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create database");
    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let latch = Arc::new(Latch::new(arrived_tx));
    let writer_hook = WriterHook {
        entry_latch: Some(Arc::clone(&latch)),
        ..WriterHook::default()
    };
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        writer_hook,
    )
    .expect("start service");
    // Declared AFTER `service` so reverse local-drop order opens the latch — releasing the single
    // writer thread it holds — BEFORE `service` is dropped and joins that thread.
    let _open_latch = OpenLatchOnDrop(Arc::clone(&latch));

    let handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([93; 16]));
    let cancel = CancellationToken::new();
    let registration = service
        .register_query(handle.clone(), cancel.clone())
        .expect("register administrative target");
    let deadline = service
        .normalize_query_deadline(None)
        .expect("default deadline normalizes");
    let control = ExecutionControl::registered(cancel, deadline, registration);
    let dispatch_service = Arc::clone(&service);
    let dispatch = tokio::task::spawn(async move {
        let mut lane_out: Option<&'static str> = None;
        dispatch_service
            .execute_query_controlled(
                QueryMode::Write,
                "CREATE INDEX ON :P9DispatchPrecommit(name)".to_string(),
                no_params(),
                None,
                &mut lane_out,
                control,
            )
            .await
    });

    tokio::task::spawn_blocking(move || {
        arrived_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the dispatch job parks at the writer's entry latch, past dequeue")
    })
    .await
    .expect("arrival waiter does not panic");

    // Past dequeue, `close_control` has not yet run — the job is parked before any kind-specific
    // processing at all (`on_entry` fires first, per-job, at the very start of `process_job`).
    assert_eq!(
        service.administratively_terminate_query_for_test(&handle),
        Ok(Some(QueryTerminalClaimResult::Won)),
        "control is still open while the job is parked after dequeue, before its own processing"
    );
    latch.open();

    let result = dispatch.await.expect("dispatch task did not panic");
    let error = match result {
        Err(e) => e,
        Ok(_) => panic!("a refused dispatch job cannot report success"),
    };
    assert!(
        matches!(error, ServerQueryError::Write(ServerWriteError::Cancelled)),
        "administrative termination reuses the existing Cancelled execution error, got {error:?}"
    );
    assert_eq!(
        service.query_terminal_for_test(&handle),
        Some(QueryTerminalOutcome::Reason(
            grax_wire::WireTerminalReason::AdministrativeTermination
        ))
    );

    assert_eq!(service.shutdown(), ShutdownResult::Stopped);
    let labels = index_labels(&db);
    assert!(
        !labels.contains(&"P9DispatchPrecommit".to_owned()),
        "a refused dispatch job must never enter the engine, so it registers no index: {labels:?}"
    );
}

/// Story 14, boundary 2 (Dispatch/DDL pre-engine closure), post-entry side: administrative
/// termination is attempted at the exact instant Story 9's `close_control` has already succeeded but
/// the opaque dispatch engine has not yet been entered (`WriterHook::post_dispatch_close_latch`,
/// which fires only on that non-refused branch). The attempt is refused (`Ok(None)`), the engine
/// drains normally, and the delivered index is durably created.
#[tokio::test]
async fn administrative_termination_after_dispatch_closure_cannot_prevent_the_drain() {
    let path = tmp_path("p9-dispatch-admin-postentry");
    let _g = TempPath(path.clone());
    let db =
        TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create database");
    let (closed_tx, closed_rx) = std::sync::mpsc::channel::<()>();
    let closed_latch = Arc::new(Latch::new(closed_tx));
    let writer_hook = WriterHook {
        post_dispatch_close_latch: Some(Arc::clone(&closed_latch)),
        ..WriterHook::default()
    };
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        writer_hook,
    )
    .expect("start service");
    // Declared AFTER `service` so reverse local-drop order opens the latch BEFORE `service` is
    // dropped and joins its writer thread.
    let _open_closed = OpenLatchOnDrop(Arc::clone(&closed_latch));

    let handle = QueryHandle::from_wire(WireQueryHandle::from_bytes([94; 16]));
    let cancel = CancellationToken::new();
    let registration = service
        .register_query(handle.clone(), cancel.clone())
        .expect("register administrative target");
    let deadline = service
        .normalize_query_deadline(None)
        .expect("default deadline normalizes");
    let control = ExecutionControl::registered(cancel, deadline, registration);
    let dispatch_service = Arc::clone(&service);
    let dispatch = tokio::task::spawn(async move {
        let mut lane_out: Option<&'static str> = None;
        dispatch_service
            .execute_query_controlled(
                QueryMode::Write,
                "CREATE INDEX ON :P9DispatchDrained(name)".to_string(),
                no_params(),
                None,
                &mut lane_out,
                control,
            )
            .await
    });

    tokio::task::spawn_blocking(move || {
        closed_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the dispatch job parks after closing control, before engine entry")
    })
    .await
    .expect("arrival waiter does not panic");

    assert_eq!(
        service.administratively_terminate_query_for_test(&handle),
        Ok(None),
        "control is already closed before the opaque engine is entered"
    );
    // The decisive checkpoint: control is closed and the engine has NOT run yet.
    assert!(
        !index_labels(&db).contains(&"P9DispatchDrained".to_owned()),
        "the engine has genuinely not run yet: closure happens BEFORE the drain, not after it"
    );
    closed_latch.open();

    let result = dispatch.await.expect("dispatch task did not panic");
    result.expect("a post-closure-refused administrative attempt cannot prevent a clean drain");
    assert_eq!(
        service.query_terminal_for_test(&handle),
        Some(QueryTerminalOutcome::Clean)
    );

    assert_eq!(service.shutdown(), ShutdownResult::Stopped);
    let labels = index_labels(&db);
    assert!(
        labels.contains(&"P9DispatchDrained".to_owned()),
        "the clean dispatch really did drain to a durable registration: {labels:?}"
    );
}

// ---- write-coalescing Story 2: process_batch behavior -----------------------------------------
//
// These reuse `writer_lane_serialization`'s own recipe for getting a real multi-member batch to
// form deterministically, without any artificial test-only seam into `drain_coalescible_batch`
// itself: submit a throwaway sentinel job, wait for it to park at the entry latch (so it alone
// forms a batch of 1 and runs via the unmodified `process_job`), submit every REAL test member
// while the sentinel is still parked (they queue up, untouched, since the writer thread is busy),
// then release the sentinel. When the writer thread next loops back to `recv()`, ALL the queued
// real members are already sitting in the channel, so `drain_coalescible_batch`'s `try_recv` loop
// captures every one of them into ONE `process_batch` call — proved directly via
// `write_gate_turns().foreground`, which increases by exactly 2 (one for the sentinel alone, one
// for the whole coalesced batch) rather than 1 + member count.

/// N independently-submitted writes, genuinely coalesced into one physical commit, each getting
/// its own correctly-attributed result with no cross-contamination.
#[tokio::test]
async fn write_coalescing_batch_members_each_get_their_own_correct_result() {
    let path = tmp_path("coalesce-basic");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let (atx, arx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(atx));
    let start_log = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        start_log: Some(Arc::clone(&start_log)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");

    let mut sentinel = Box::pin(lane.execute_write(
        "CREATE (:Sentinel)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut sentinel).is_pending());
    arx.recv().expect("sentinel parked at the entry latch");
    let turns_before = db.storage().write_gate_turns();

    let mut b = Box::pin(lane.execute_write(
        "CREATE (:B)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut b).is_pending(), "B enqueued");
    let mut c = Box::pin(lane.execute_write(
        "CREATE (:C)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut c).is_pending(), "C enqueued");
    let mut d = Box::pin(lane.execute_write(
        "CREATE (:D)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut d).is_pending(), "D enqueued");

    entry.open();
    let sentinel_outcome = sentinel.await.expect("sentinel terminal");
    assert!(matches!(sentinel_outcome, StatementOutcome::Write { .. }));

    let rb = b.await.expect("B terminal");
    let rc = c.await.expect("C terminal");
    let rd = d.await.expect("D terminal");
    for r in [&rb, &rc, &rd] {
        assert!(
            matches!(r, StatementOutcome::Write { .. }),
            "each coalesced member committed independently: {r:?}"
        );
    }

    let turns_after = db.storage().write_gate_turns();
    assert_eq!(
        turns_after.foreground,
        // +1 for the sentinel's own commit (its gate acquisition happens AFTER it is released
        // from the entry latch, i.e. after `turns_before` was captured) + 1 for B/C/D sharing ONE
        // physical commit -- if they were NOT coalesced this would instead read +4 (1 + 3).
        turns_before.foreground + 2,
        "B, C, and D must share exactly ONE physical commit -- proof the batch was actually \
         coalesced, not three separate commits"
    );
    assert_eq!(
        node_count(&db),
        4,
        "sentinel + B + C + D all committed exactly once each"
    );
    assert_eq!(
        *start_log.lock().unwrap(),
        vec![
            "CREATE (:Sentinel)".to_string(),
            "CREATE (:B)".to_string(),
            "CREATE (:C)".to_string(),
            "CREATE (:D)".to_string(),
        ],
        "FIFO arrival order preserved across the coalesced batch"
    );
}

/// Coalesced writes whose tails return nothing still store every write, and a later part reads
/// what an earlier part of the same statement wrote.
#[tokio::test]
async fn write_coalescing_batch_members_with_tails_that_return_nothing_store_their_writes() {
    let path = tmp_path("coalesce-empty-tail");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let (atx, arx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(atx));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");

    let submit = |src: &str| {
        Box::pin(lane.execute_write(src.into(), no_params(), CancellationToken::new(), None))
    };
    let mut sentinel = submit("CREATE (:Sentinel)");
    assert!(poll_once(&mut sentinel).is_pending());
    arx.recv().expect("sentinel parked at the entry latch");
    let turns_before = db.storage().write_gate_turns();

    let mut members = [
        "CREATE (b:B) RETURN b LIMIT 0",
        "CREATE (c:C) WITH c MATCH (c)-[:NOSUCH]->(d) RETURN d",
        "CREATE (d:D) WITH d MATCH (d)-[*3..2]->(e) RETURN e",
    ]
    .map(submit);
    for member in &mut members {
        assert!(poll_once(member).is_pending(), "enqueued");
    }

    entry.open();
    sentinel.await.expect("sentinel terminal");
    for member in members {
        let outcome = member.await.expect("member terminal");
        assert!(
            matches!(outcome, StatementOutcome::Write { .. }),
            "{outcome:?}"
        );
    }
    assert_eq!(
        db.storage().write_gate_turns().foreground,
        turns_before.foreground + 2,
        "the three members share one commit"
    );
    assert_eq!(node_count(&db), 4);
}

/// A member refused for an unbound parameter has changed nothing, so its siblings commit, even
/// when its statement writes a name it then matches.
#[tokio::test]
async fn write_coalescing_member_with_an_unbound_parameter_does_not_affect_siblings() {
    let path = tmp_path("coalesce-unbound-parameter");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let (atx, arx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(atx));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");

    let submit = |src: &str| {
        Box::pin(lane.execute_write(src.into(), no_params(), CancellationToken::new(), None))
    };
    let mut sentinel = submit("CREATE (:Sentinel)");
    assert!(poll_once(&mut sentinel).is_pending());
    arx.recv().expect("sentinel parked at the entry latch");

    let mut sibling = submit("CREATE (:B)");
    let mut refused = submit("CREATE (c:Fresh) WITH c MATCH (c:Fresh) RETURN c LIMIT $missing");
    assert!(poll_once(&mut sibling).is_pending(), "enqueued");
    assert!(poll_once(&mut refused).is_pending(), "enqueued");

    entry.open();
    sentinel.await.expect("sentinel terminal");
    sibling.await.expect("sibling commits");
    let error = refused.await.expect_err("unbound parameter");
    assert_eq!(error.code(), ErrorCode::UnknownParameter, "{error:?}");
    assert_eq!(node_count(&db), 2);
}

/// One member's ordinary (zero-mutation-delta) failure inside a coalesced batch resolves in
/// isolation -- it does not affect its siblings, which still share the same physical commit.
#[tokio::test]
async fn write_coalescing_one_ordinary_failure_does_not_affect_siblings() {
    let path = tmp_path("coalesce-ordinary-failure");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let (atx, arx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(atx));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");

    let mut sentinel = Box::pin(lane.execute_write(
        "CREATE (:Sentinel)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut sentinel).is_pending());
    arx.recv().expect("sentinel parked");

    // `bad` fails to BIND (undefined variable `nope`) before any structural write for its own
    // statement -- a zero-mutation-delta, population-(b) ordinary failure, exactly the shape
    // `Batch::create_edge`'s own `MissingEndpoint` precedent describes.
    let mut good1 = Box::pin(lane.execute_write(
        "CREATE (:Good1)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut good1).is_pending());
    let mut bad = Box::pin(lane.execute_write(
        "CREATE (:Bad) RETURN nope".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut bad).is_pending());
    let mut good2 = Box::pin(lane.execute_write(
        "CREATE (:Good2)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut good2).is_pending());

    entry.open();
    sentinel.await.expect("sentinel terminal");

    let r_good1 = good1.await.expect("good1 terminal");
    assert!(matches!(r_good1, StatementOutcome::Write { .. }));
    let r_good2 = good2.await.expect("good2 terminal");
    assert!(matches!(r_good2, StatementOutcome::Write { .. }));
    let err_bad = bad.await.expect_err("bad must fail, not silently succeed");
    assert!(
        !matches!(err_bad, ServerWriteError::BatchAborted),
        "an ordinary bind failure is THIS member's own fault, never BatchAborted: {err_bad:?}"
    );

    assert_eq!(
        node_count(&db),
        3,
        "sentinel + good1 + good2 committed; bad's own failed statement contributed nothing"
    );
}

/// A panic inside one coalesced member rolls the shared commit back -- the panicking member gets
/// `Panicked` and is not run again, and its sibling is run again alone and commits.
#[tokio::test]
async fn write_coalescing_a_panicking_member_fails_alone() {
    let path = tmp_path("coalesce-panic");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    // `before_tail_latch` fires AFTER `seal_terminal` -- i.e. AFTER the sentinel has already run
    // its own `maybe_panic()` check (disarmed) and committed -- unlike `entry_latch` (fires at
    // dequeue, BEFORE that check), so arming the panic while parked here can never race the
    // sentinel's own drive.
    let (atx, arx) = std::sync::mpsc::channel::<()>();
    let tail = Arc::new(Latch::new(atx));
    let panic_at_drive = Arc::new(AtomicBool::new(false));
    let hook = WriterHook {
        before_tail_latch: Some(Arc::clone(&tail)),
        panic_at_drive: Arc::clone(&panic_at_drive),
        panic_payload: Some(Arc::from("coalescing test injected panic")),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");

    let mut sentinel = Box::pin(lane.execute_write(
        "CREATE (:Sentinel)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut sentinel).is_pending());
    arx.recv()
        .expect("sentinel committed and parked at its own tail, panic still disarmed");

    // The writer thread is blocked in the sentinel's own tail; `panics`/`sibling` queue up
    // untouched behind it, exactly like the entry-latch recipe used elsewhere in this module.
    panic_at_drive.store(true, Ordering::SeqCst);
    let mut panics = Box::pin(lane.execute_write(
        "CREATE (:Panics)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut panics).is_pending());
    let mut sibling = Box::pin(lane.execute_write(
        "CREATE (:Sibling)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut sibling).is_pending());

    tail.open();
    sentinel.await.expect("sentinel terminal");

    let err_panics = panics
        .await
        .expect_err("the panicking member must not silently succeed");
    assert!(
        matches!(err_panics, ServerWriteError::Panicked),
        "the panicking member's own terminal is Panicked: {err_panics:?}"
    );
    sibling
        .await
        .expect("a clean sibling of a panicking member runs again");

    assert_eq!(node_count(&db), 2, "the sentinel and the sibling");
}

/// A batch of exactly 1 still routes through the unmodified `process_job`, never `process_batch`
/// -- proved by `write_gate_turns().foreground` increasing by exactly the number of solo writes
/// submitted, one grant per write, with no coalescing when nothing else is queued concurrently.
#[tokio::test]
async fn write_coalescing_a_solo_write_is_not_routed_through_process_batch() {
    let path = tmp_path("coalesce-solo");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let lane = WriterLane::new(db.clone(), &cfg(64), claim(&db)).expect("build lane");

    let turns_before = db.storage().write_gate_turns();
    for label in ["A", "B", "C"] {
        let outcome = lane
            .execute_write(
                format!("CREATE (:{label})"),
                no_params(),
                CancellationToken::new(),
                None,
            )
            .await
            .expect("solo write terminal");
        assert!(matches!(outcome, StatementOutcome::Write { .. }));
    }
    let turns_after = db.storage().write_gate_turns();
    assert_eq!(
        turns_after.foreground,
        turns_before.foreground + 3,
        "three fully-sequential solo writes (nothing else ever queued concurrently) must produce \
         three separate physical commits, never coalesced"
    );
    assert_eq!(node_count(&db), 3);
}

/// A caller whose token is ALREADY cancelled before it ever submits resolves entirely through the
/// existing Q16a queue-control path (edge 1, `CancellationToken::register`'s own immediate-fire
/// branch inside `arm_after_enqueue`, `writer.rs:1062-1066`) -- synchronously, on the caller's own
/// task, before `submit_and_await` ever reaches `response_rx.await`. It never becomes a
/// `DequeuedWriteJob`, so it never reaches `process_batch`'s Phase 1 admission check at all. This
/// test exists to confirm that fact precisely (a wrong assumption here previously hung the whole
/// test binary -- see the corrected assertion below) and that an already-cancelled submission does
/// not disturb unrelated concurrent batching in any way.
///
/// **What this test does NOT cover**: `process_batch`'s own Phase 1 admission check
/// (`owners[i].cancel.is_cancelled()`, `writer.rs`) fires only for a member whose token is cancelled
/// AFTER it is already dequeued into a batch but before its own turn in the Phase 1 loop runs --
/// a genuine but narrow race window that a pre-submission cancellation can never reach (it is
/// intercepted at queue-control, above, before dequeue even happens). Exercised separately by
/// `write_coalescing_a_member_cancelled_after_dequeue_but_before_its_own_turn_is_excluded`, using
/// the `between_phase1_members_latch`/`all_member_handles` hooks built for exactly this gap.
#[tokio::test]
async fn write_coalescing_a_precancelled_submission_resolves_via_queue_control_not_the_batch() {
    let path = tmp_path("coalesce-precancelled");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let (atx, arx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(atx));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");

    let mut sentinel = Box::pin(lane.execute_write(
        "CREATE (:Sentinel)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut sentinel).is_pending());
    arx.recv().expect("sentinel parked");

    let mut good1 = Box::pin(lane.execute_write(
        "CREATE (:Good1)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut good1).is_pending());

    // Resolves on its OWN first poll -- confirmed via the corrected assertion below -- entirely
    // independent of the sentinel/writer-thread machinery above and below it.
    let cancelled_token = CancellationToken::new();
    cancelled_token.cancel();
    let mut precancelled = Box::pin(lane.execute_write(
        "CREATE (:Precancelled)".into(),
        no_params(),
        cancelled_token,
        None,
    ));
    match poll_once(&mut precancelled) {
        Poll::Ready(Err(ServerWriteError::Cancelled)) => {}
        other => panic!(
            "an already-cancelled submission must resolve to Cancelled on its own first poll, via \
             queue control, with no dependency on the writer thread: {other:?}"
        ),
    }

    let mut good2 = Box::pin(lane.execute_write(
        "CREATE (:Good2)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut good2).is_pending());

    entry.open();
    sentinel.await.expect("sentinel terminal");

    let r_good1 = good1
        .await
        .expect("good1 unaffected by an unrelated precancelled submission");
    assert!(matches!(r_good1, StatementOutcome::Write { .. }));
    let r_good2 = good2
        .await
        .expect("good2 unaffected by an unrelated precancelled submission");
    assert!(matches!(r_good2, StatementOutcome::Write { .. }));

    assert_eq!(
        node_count(&db),
        3,
        "sentinel + good1 + good2 committed; the precancelled submission touched nothing and \
         never entered the writer lane at all"
    );
}

// ---- write-coalescing Story 2, code review round 1: required regression tests -----------------
//
// These four close the round-1 REVISE's required test gaps, each keyed to the finding it would
// have caught. All four need the FULL `ExecutionService` (`start_with_test_hooks`, not the bare
// `WriterLane`): the lightweight `WriterLane::execute_write` harness constructs jobs carrying
// `WriteRegistration::UnregisteredHarness`, so `registration.query_registration()` is always
// `None` and `close_control()`/the query-terminal-cause mechanism is never reached at all through
// it -- exactly the coverage hole round 1 itself flagged.

/// Finding 2: Phase 2's stale-token scan and `close_control()` loop must each run over EVERY
/// survivor unconditionally, not stop at the first culprit. Constructs a FIVE-member batch with
/// two independently-stale survivors (external `cancel_query`, which flips both the raw token and
/// the query-terminal cause together) and one survivor whose query-terminal cause is claimed
/// WITHOUT touching its token (`claim_query_cause_for_test`, bypassing `cancel_query`'s combined
/// effect) -- landing purely in the `close_control()` loop, never the token scan -- plus two clean
/// survivors. Asserts each of the three culprits gets its OWN real cause, proving neither scan
/// short-circuits, and both clean survivors run again and commit.
#[tokio::test]
async fn write_coalescing_multiple_stale_and_control_failed_survivors_each_get_their_own_cause() {
    let path = tmp_path("coalesce-multi-culprit");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    let (phase2_tx, phase2_rx) = std::sync::mpsc::channel::<()>();
    let phase2 = Arc::new(Latch::new(phase2_tx));
    let handles = Arc::new(Mutex::new(Vec::<QueryHandle>::new()));
    let writer_hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        pre_phase2_handles: Some(Arc::clone(&handles)),
        pre_phase2_latch: Some(Arc::clone(&phase2)),
        ..WriterHook::default()
    };
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        writer_hook,
    )
    .expect("start hooked service");

    let mut sentinel = Box::pin(service.execute_write("CREATE (:Sentinel)".into(), no_params()));
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx.recv().expect("sentinel parked");

    // Arrival order fixes survivor order, so `handles[i]` below is unambiguous.
    let labels = ["Stale0", "Stale1", "ControlFailed", "Clean0", "Clean1"];
    let mut futures: Vec<_> = labels
        .iter()
        .map(|label| {
            let mut fut =
                Box::pin(service.execute_write(format!("CREATE (:{label})"), no_params()));
            assert!(poll_once(&mut fut).is_pending(), "{label} enqueued");
            fut
        })
        .collect();

    entry.open();
    sentinel.await.expect("sentinel terminal");
    phase2_rx
        .recv()
        .expect("parked before Phase 2, every survivor's registration still open");

    let survivor_handles = handles.lock().unwrap().clone();
    assert_eq!(
        survivor_handles.len(),
        5,
        "all five members reached Phase 2 as survivors"
    );

    // Stale0/Stale1: external owner cancellation -- flips BOTH the token (caught by the stale
    // scan) and the query-terminal cause together.
    service
        .cancel_query(&survivor_handles[0])
        .expect("cancel Stale0");
    service
        .cancel_query(&survivor_handles[1])
        .expect("cancel Stale1");
    // ControlFailed: claims ONLY the query-terminal cause, deliberately bypassing the token, so it
    // can only ever be caught by the close_control() loop, never the stale scan.
    let claim_result = service.claim_query_cause_for_test(
        &survivor_handles[2],
        QueryTerminalOutcome::Reason(grax_wire::WireTerminalReason::Cancelled),
    );
    assert!(
        matches!(claim_result, Some(QueryTerminalClaimResult::Won)),
        "the direct cause claim must win a still-open control: {claim_result:?}"
    );

    phase2.open();

    let err_stale0 = futures[0]
        .as_mut()
        .await
        .expect_err("Stale0 must not commit");
    assert!(
        matches!(err_stale0, ServerWriteError::Cancelled),
        "Stale0 gets its own cause: {err_stale0:?}"
    );
    let err_stale1 = futures[1]
        .as_mut()
        .await
        .expect_err("Stale1 must not commit");
    assert!(
        matches!(err_stale1, ServerWriteError::Cancelled),
        "Stale1 gets its own cause, not swallowed by Stale0 being first: {err_stale1:?}"
    );
    let err_control = futures[2]
        .as_mut()
        .await
        .expect_err("ControlFailed must not commit");
    assert!(
        matches!(err_control, ServerWriteError::Cancelled),
        "ControlFailed gets its own cause via the close_control() loop, not BatchAborted: \
         {err_control:?}"
    );
    for (i, label) in [(3, "Clean0"), (4, "Clean1")] {
        futures[i].as_mut().await.expect(label);
    }

    assert_eq!(node_count(&db), 3, "the sentinel and both clean members");
}

/// Finding 3: `mutation_progress()`'s delta alone is not sufficient to detect poisoning --
/// `charge()`'s `WriteTooLarge` path leaves `mutation_count`/`byte_count` UNCHANGED on the exact
/// call that poisons the txn. Caps `max_write_bytes` low enough that one member's own large
/// property value exceeds it on its first charge, while an earlier member's small statement stays
/// comfortably under the same cap.
#[tokio::test]
async fn write_coalescing_a_storage_poison_with_zero_mutation_delta_is_not_misclassified() {
    let path = tmp_path("coalesce-storage-poison");
    let _g = TempPath(path.clone());
    let limits = grax_storage::WriteLimits {
        max_write_bytes: 400,
        ..grax_storage::WriteLimits::default()
    };
    let db = TemporaryDatabase::create(&path, |path| Database::create_with_limits(path, limits))
        .expect("create db with tiny byte cap");

    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");

    let mut sentinel = Box::pin(lane.execute_write(
        "CREATE (:Sentinel)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx.recv().expect("sentinel parked");

    let mut good = Box::pin(lane.execute_write(
        "CREATE (:Good)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut good).is_pending());
    // A large property value pushes THIS member's own first charge call over the 400-byte cap by
    // itself -- `charge()` poisons and leaves its counters at their pre-charge values, so
    // `mutation_progress()`'s delta across this member's whole statement reads zero despite the
    // txn now being unconditionally rollback-only.
    let big_value = "x".repeat(1000);
    let mut poisons = Box::pin(lane.execute_write(
        format!("CREATE (:Poisons {{p: '{big_value}'}})"),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut poisons).is_pending());

    entry.open();
    sentinel.await.expect("sentinel terminal");

    let err_poisons = poisons
        .await
        .expect_err("a write exceeding the byte cap must not commit");
    assert!(
        matches!(err_poisons, ServerWriteError::Query(_)),
        "the poisoning member gets its own real WriteTooLarge-shaped cause: {err_poisons:?}"
    );
    good.await
        .expect("good shared the poisoned transaction, so it runs again alone");

    assert_eq!(node_count(&db), 2, "the sentinel and good");
}

/// A member whose edge creation fails at the relationship-type count charges nothing, yet its edge, adjacency and
/// degree rows are staged in the shared transaction, so the group is rolled back and the others run
/// again without them.
#[tokio::test]
async fn write_coalescing_a_half_made_edge_fails_alone() {
    let path = tmp_path("coalesce-half-made-edge");
    let _g = TempPath(path.clone());
    let db =
        TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create database");
    let ty = {
        let w = db.storage().begin_write().expect("seed");
        let a = w.intern_label("A").expect("intern A");
        let ty = w.intern_reltype("R").expect("intern R");
        w.create_node(vec![a], Default::default()).expect("node A");
        w.commit().expect("seed commit");
        ty
    };
    // Only the failing member uses this type.
    db.storage()
        .plant_reltype_count_for_test(ty, u64::MAX)
        .expect("plant a full relationship-type count");
    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    let (between_tx, between_rx) = std::sync::mpsc::channel::<()>();
    let between = Arc::new(Latch::new(between_tx));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        between_phase1_members_latch: Some(Arc::clone(&between)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");
    // Declared after the lane, so a failing assertion opens both before the lane joins its writer.
    let _open_entry = OpenLatchOnDrop(Arc::clone(&entry));
    let _open_between = OpenLatchOnDrop(Arc::clone(&between));
    let submit = |statement: &str| {
        Box::pin(lane.execute_write(
            statement.into(),
            no_params(),
            CancellationToken::new(),
            None,
        ))
    };

    let mut sentinel = submit("CREATE (:Sentinel)");
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("sentinel parked");
    let mut earlier = submit("CREATE (:Earlier)");
    assert!(poll_once(&mut earlier).is_pending());
    // Creates the relationship only: nothing else is written or interned.
    let mut half = submit("MATCH (a:A) CREATE (a)-[:R]->(a)");
    assert!(poll_once(&mut half).is_pending());
    let mut later = submit("CREATE (:Later)");
    assert!(poll_once(&mut later).is_pending());

    entry.open();
    sentinel.await.expect("sentinel terminal");
    // The group has run its first member and committed nothing.
    between_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("paused after the first member");
    let before = db.storage().store_rows_for_test().expect("rows before");
    between.open();

    let earlier = earlier.await;
    let half = half.await;
    let later = later.await;
    drop(lane);
    drop(db);
    let reopened = TemporaryDatabase::create(&path, |path| Database::open(path)).expect("reopen");
    let after = reopened
        .storage()
        .store_rows_for_test()
        .expect("rows after");
    let [edge_before, edge_after] = [&before, &after].map(|rows| {
        rows.iter()
            .filter(|(family, _)| {
                ["edges", "out_adj", "in_adj", "out_pair", "degree"].contains(family)
            })
            .collect::<Vec<_>>()
    });
    assert_eq!(edge_before.len(), 5);
    assert_eq!(edge_after, edge_before, "rows of the failed edge");

    let half = format!("{:?}", half.expect_err("the edge cannot be created"));
    assert!(half.contains("CounterOverflow(\"stat_count\")"), "{half}");
    earlier.expect("the member before runs again");
    later.expect("the member after runs");
}

/// What makes a member's write fail after it has staged a row.
#[derive(Clone, Copy)]
enum PartialFailure {
    /// The relationship is removed, then the node still has a row naming it.
    DetachDelete,
    /// The node record is rewritten, then the index definition cannot be read.
    RemoveProperty,
}

/// Runs `failure` as the second member of a shared write, first claiming `claim` for it if given,
/// and returns what that member was told. Nothing of its write may be stored; the others commit.
async fn partial_write_in_a_group(
    failure: PartialFailure,
    claim: Option<grax_wire::WireTerminalReason>,
) -> ServerWriteError {
    let path = tmp_path("coalesce-partial-write");
    let _g = TempPath(path.clone());
    let (a_label, prop, ty, a, edge) = {
        let db = TemporaryDatabase::create(&path, |path| Database::create(path))
            .expect("create database");
        let w = db.storage().begin_write().expect("seed");
        let a_label = w.intern_label("A").expect("intern A");
        let other = w.intern_label("B").expect("intern B");
        let prop = w.intern_propkey("p").expect("intern p");
        let ty = w.intern_reltype("R").expect("intern R");
        let a = w
            .create_node(vec![a_label], [(prop, Value::Int(1))].into_iter().collect())
            .expect("node A");
        let b = w
            .create_node(vec![other], Default::default())
            .expect("node B");
        let edge = w
            .create_edge(b, b, ty, Default::default())
            .expect("edge of B");
        w.commit().expect("seed commit");
        (a_label, prop, ty, a, edge)
    };
    let statement = match failure {
        PartialFailure::DetachDelete => "MATCH (a:A) DETACH DELETE a",
        PartialFailure::RemoveProperty => {
            grax_storage::Database::plant_malformed_index_definition_for_test(&path, a_label, prop)
                .expect("plant a malformed index definition");
            "MATCH (a:A) REMOVE a.p"
        }
    };
    let db =
        TemporaryDatabase::create(&path, |path| Database::open(path)).expect("open the database");
    if matches!(failure, PartialFailure::DetachDelete) {
        db.storage()
            .plant_stray_adjacency_for_test(a, ty, edge)
            .expect("plant a stray adjacency row");
    }

    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    let (between_tx, between_rx) = std::sync::mpsc::channel::<()>();
    let between = Arc::new(Latch::new(between_tx));
    let handles = Arc::new(Mutex::new(Vec::<Option<QueryHandle>>::new()));
    let writer_hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        between_phase1_members_latch: Some(Arc::clone(&between)),
        all_member_handles: Some(Arc::clone(&handles)),
        ..WriterHook::default()
    };
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        writer_hook,
    )
    .expect("start hooked service");
    // Declared after the service, so a failing assertion opens both before the writer is joined.
    let _open_entry = OpenLatchOnDrop(Arc::clone(&entry));
    let _open_between = OpenLatchOnDrop(Arc::clone(&between));
    let submit =
        |statement: &str| Box::pin(service.execute_write(statement.to_owned(), no_params()));

    let mut sentinel = submit("CREATE (:Sentinel)");
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("sentinel parked");
    let mut earlier = submit("CREATE (:Earlier)");
    assert!(poll_once(&mut earlier).is_pending());
    let mut partial = submit(statement);
    assert!(poll_once(&mut partial).is_pending());
    let mut later = submit("CREATE (:Later)");
    assert!(poll_once(&mut later).is_pending());

    entry.open();
    sentinel.await.expect("sentinel terminal");
    between_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("paused after the first member");
    let before = db.storage().store_rows_for_test().expect("rows before");
    if let Some(reason) = claim {
        // The token stays untouched, so the member passes its admission check and runs.
        let handle = handles.lock().unwrap()[1]
            .clone()
            .expect("a registered member");
        let won = service.claim_query_cause_for_test(&handle, QueryTerminalOutcome::Reason(reason));
        assert!(
            matches!(won, Some(QueryTerminalClaimResult::Won)),
            "{won:?}"
        );
    }
    between.open();

    let (earlier, partial, later) = (earlier.await, partial.await, later.await);
    let after = db.storage().store_rows_for_test().expect("rows after");
    earlier.expect("the member before runs again");
    later.expect("the member after runs");
    // Only the commit sequence and the label counts may change in a row that was there.
    for (family, rows) in &before {
        if *family == "meta" || *family == "stat_label_count" {
            continue;
        }
        let now = &after
            .iter()
            .find(|(name, _)| name == family)
            .expect("the family is still listed")
            .1;
        for row in rows {
            assert!(
                now.contains(row),
                "{family}: a row of the failed write changed"
            );
        }
    }
    partial.expect_err("the write cannot complete")
}

#[tokio::test]
async fn write_coalescing_a_half_done_detach_delete_fails_alone() {
    let error = partial_write_in_a_group(PartialFailure::DetachDelete, None).await;
    let error = format!("{error:?}");
    assert!(error.contains("NodeHasEdges"), "{error}");
}

#[tokio::test]
async fn write_coalescing_a_half_done_property_removal_fails_alone() {
    let error = partial_write_in_a_group(PartialFailure::RemoveProperty, None).await;
    let error = format!("{error:?}");
    assert!(error.contains("Codec"), "{error}");
}

/// A cancel or deadline that claims the member's outcome first may be what the caller is told, so
/// none of the write may be committed then either. The writer's own reply stays the storage error.
#[tokio::test]
async fn write_coalescing_a_half_done_write_claimed_by_cancel_or_deadline_fails_alone() {
    use grax_wire::WireTerminalReason::{Cancelled, Deadline};
    for failure in [PartialFailure::DetachDelete, PartialFailure::RemoveProperty] {
        for reason in [Cancelled, Deadline] {
            partial_write_in_a_group(failure, Some(reason)).await;
        }
    }
}

/// Writes that each fit a limit but not together: the group is rolled back and every one of them,
/// the one that crossed the limit too, is stored. With a byte limit, the first two stay under a
/// quarter of it, so the third joins them.
async fn writes_too_large_together(
    tag: &str,
    max_write_bytes: u64,
    lengths: [usize; 3],
    governed: Option<usize>,
) {
    let path = tmp_path(tag);
    let _g = TempPath(path.clone());
    let limits = grax_storage::WriteLimits {
        max_write_bytes,
        ..grax_storage::WriteLimits::default()
    };
    let db = TemporaryDatabase::create(&path, |path| Database::create_with_limits(path, limits))
        .expect("create database");
    {
        let w = db.storage().begin_write().expect("seed");
        w.intern_label("K").expect("intern K");
        w.intern_propkey("p").expect("intern p");
        w.commit().expect("seed commit");
    }
    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        ..WriterHook::default()
    };
    let run_again = Arc::clone(&hook.groups_run_again);
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");
    let _open_entry = OpenLatchOnDrop(Arc::clone(&entry));
    let submit = |statement: String| {
        Box::pin(lane.execute_write(statement, no_params(), CancellationToken::new(), None))
    };

    let mut sentinel = submit("CREATE (:Sentinel)".to_owned());
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("sentinel parked");
    let mut writes: Vec<_> = lengths
        .into_iter()
        .map(|len| submit(format!("CREATE (:K {{p: '{}'}})", "x".repeat(len))))
        .collect();
    for write in &mut writes {
        assert!(poll_once(write).is_pending());
    }
    // Leave the governor only `governed` bytes for what the writes stage.
    let held = governed.map(|room| {
        let governor = db.governor();
        governor
            .try_reserve(
                MemoryOwner::WriteOverlay,
                governor.cap() - governor.in_use() - room,
            )
            .expect("hold the rest of the ceiling")
    });

    entry.open();
    sentinel.await.expect("sentinel terminal");
    for write in writes {
        write.await.expect("each write fits alone");
    }
    drop(held);
    assert_eq!(run_again.load(Ordering::SeqCst), 1);
    assert_eq!(node_count(&db), 4);
    assert_eq!(lane.active_writes(), 0);
}

#[tokio::test]
async fn write_coalescing_writes_over_a_limit_together_are_all_stored() {
    writes_too_large_together("coalesce-limit", 8_000, [400, 400, 7_400], None).await;
}

#[tokio::test]
async fn write_coalescing_writes_over_the_memory_ceiling_together_are_all_stored() {
    let unlimited = grax_storage::WriteLimits::default().max_write_bytes;
    let lengths = [1_500; 3];
    writes_too_large_together("coalesce-memory", unlimited, lengths, Some(4_000)).await;
}

/// How many commits `writes` queued behind one another take, after the one that holds the writer.
async fn commits_for(
    tag: &str,
    limits: grax_storage::WriteLimits,
    mut hook: WriterHook,
    writes: &[String],
    deadline: Option<Duration>,
) -> u64 {
    let path = tmp_path(tag);
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create_with_limits(path, limits))
        .expect("create database");
    {
        let w = db.storage().begin_write().expect("seed");
        w.intern_label("K").expect("intern K");
        w.intern_propkey("i").expect("intern i");
        w.commit().expect("seed commit");
    }
    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    hook.entry_latch = Some(Arc::clone(&entry));
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");
    let _open_entry = OpenLatchOnDrop(Arc::clone(&entry));
    let submit = |statement: String| {
        let deadline = deadline.map(Deadline::after);
        Box::pin(lane.execute_write(statement, no_params(), CancellationToken::new(), deadline))
    };

    let mut sentinel = submit("CREATE (:Sentinel)".to_owned());
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("sentinel parked");
    let mut queued: Vec<_> = writes.iter().cloned().map(submit).collect();
    for write in &mut queued {
        assert!(poll_once(write).is_pending());
    }
    let commit_seq = || db.storage().begin_read().unwrap().commit_seq();
    let before = commit_seq();
    entry.open();
    sentinel.await.expect("sentinel terminal");
    for write in queued {
        write.await.expect("stored");
    }
    // First in, first stored: node ids follow the order of submission.
    let stored: Vec<i64> = (0..=writes.len() as u64 + 1)
        .filter_map(|id| db.storage().node(grax_core::NodeId(id)).unwrap())
        .filter_map(|node| match node.props.values().next() {
            Some(Value::Int(i)) => Some(*i),
            _ => None,
        })
        .collect();
    assert_eq!(stored, (1..=writes.len() as i64).collect::<Vec<_>>());
    // The sentinel's own commit is not counted.
    commit_seq() - before - 1
}

fn numbered_writes(count: usize) -> Vec<String> {
    (1..=count)
        .map(|i| format!("CREATE (:K {{i: {i}}})"))
        .collect()
}

#[tokio::test]
async fn write_coalescing_a_group_ends_when_its_time_is_up() {
    let limits = grax_storage::WriteLimits::default();
    let writes = numbered_writes(3);
    let unbounded = commits_for(
        "coalesce-time-off",
        limits,
        WriterHook::default(),
        &writes,
        None,
    )
    .await;
    assert_eq!(unbounded, 1);
    let hook = WriterHook {
        group_time_budget: Some(Duration::ZERO),
        ..WriterHook::default()
    };
    let bounded = commits_for("coalesce-time", limits, hook, &writes, None).await;
    assert_eq!(bounded, 3);
}

#[tokio::test]
async fn write_coalescing_a_group_ends_at_a_quarter_of_a_write_limit() {
    let defaults = grax_storage::WriteLimits::default();
    let writes = numbered_writes(6);
    for (tag, limits) in [
        (
            "coalesce-quarter-bytes",
            grax_storage::WriteLimits {
                max_write_bytes: 400,
                ..defaults
            },
        ),
        (
            "coalesce-quarter-mutations",
            grax_storage::WriteLimits {
                max_write_mutations: 24,
                ..defaults
            },
        ),
    ] {
        let hook = WriterHook::default();
        let run_again = Arc::clone(&hook.groups_run_again);
        let commits = commits_for(tag, limits, hook, &writes, None).await;
        assert!(commits > 1, "{tag}: {commits}");
        assert_eq!(run_again.load(Ordering::SeqCst), 0, "{tag}");
    }
}

#[tokio::test]
async fn write_coalescing_a_group_ends_when_a_deadline_is_near() {
    let limits = grax_storage::WriteLimits::default();
    let writes = numbered_writes(3);
    let hour = Duration::from_secs(3_600);
    for (tag, margin, expected) in [
        ("coalesce-far", Duration::ZERO, 1),
        ("coalesce-near", 2 * hour, 3),
    ] {
        let hook = WriterHook {
            group_deadline_margin: Some(margin),
            ..WriterHook::default()
        };
        let commits = commits_for(tag, limits, hook, &writes, Some(hour)).await;
        assert_eq!(commits, expected, "{tag}");
    }
}

/// A member that expired while queued is answered where it stands and does not split the group.
#[tokio::test]
async fn write_coalescing_an_expired_member_does_not_end_a_group() {
    let path = tmp_path("coalesce-expired");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");
    let _open_entry = OpenLatchOnDrop(Arc::clone(&entry));
    let submit = |statement: &str, deadline: Option<Deadline>| {
        Box::pin(lane.execute_write(
            statement.into(),
            no_params(),
            CancellationToken::new(),
            deadline,
        ))
    };

    let mut sentinel = submit("CREATE (:Sentinel)", None);
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("sentinel parked");
    let mut first = submit("CREATE (:First)", None);
    let mut expired = submit("CREATE (:Expired)", Some(Deadline::after(Duration::ZERO)));
    let mut last = submit("CREATE (:Last)", None);
    for write in [&mut first, &mut expired, &mut last] {
        assert!(poll_once(write).is_pending());
    }
    let commit_seq = || db.storage().begin_read().unwrap().commit_seq();
    let before = commit_seq();

    entry.open();
    sentinel.await.expect("sentinel terminal");
    first.await.expect("first");
    let error = expired.await.expect_err("expired");
    assert!(
        matches!(error, ServerWriteError::DeadlineExceeded),
        "{error:?}"
    );
    last.await.expect("last");
    assert_eq!(commit_seq() - before, 2, "the sentinel's and one shared");
}

/// The parameters of a queued write count against the memory ceiling until it is answered.
#[tokio::test]
async fn write_coalescing_the_parameters_of_a_queued_write_are_charged() {
    let path = tmp_path("coalesce-parameters");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");
    let _open_entry = OpenLatchOnDrop(Arc::clone(&entry));
    let params = || HashMap::from([("v".to_owned(), Value::List(vec![Value::Int(1); 10_000]))]);
    let submit = |statement: &str, params: HashMap<String, Value>| {
        Box::pin(lane.execute_write(statement.into(), params, CancellationToken::new(), None))
    };

    let mut sentinel = submit("CREATE (:Sentinel)", no_params());
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("sentinel parked");
    let governor = db.governor();
    let before = governor.in_use_by(MemoryOwner::Query);
    let mut queued = submit("CREATE (:K {p: $v})", params());
    assert!(poll_once(&mut queued).is_pending());
    let charged = governor.in_use_by(MemoryOwner::Query) - before;
    assert!(charged >= 10_000 * size_of::<Value>(), "{charged}");

    let held = governor
        .try_reserve(
            MemoryOwner::WriteOverlay,
            governor.cap() - governor.in_use(),
        )
        .expect("hold the rest of the ceiling");
    let refused = submit("CREATE (:K {p: $v})", params()).await;
    let error = refused.expect_err("no room for the parameters");
    assert_eq!(error.code(), ErrorCode::ResourceLimit, "{error:?}");
    drop(held);

    entry.open();
    sentinel.await.expect("sentinel terminal");
    queued.await.expect("queued write");
    // The answer is sent before the job is dropped; the writer is joined first.
    drop(lane);
    assert_eq!(governor.in_use_by(MemoryOwner::Query), before);
    assert_eq!(node_count(&db), 2);
}

/// A member that fails with nothing staged may have failed on an earlier member's uncommitted
/// write. If the group is then rolled back, it is run again, not answered with that failure.
#[tokio::test]
async fn write_coalescing_a_set_aside_refusal_is_run_again_when_the_group_rolls_back() {
    let path = tmp_path("coalesce-set-aside");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    {
        let w = db.storage().begin_write().expect("seed");
        let x = w.intern_label("X").expect("intern X");
        w.intern_reltype("R").expect("intern R");
        w.create_node(vec![x], Default::default()).expect("node X");
        w.commit().expect("seed commit");
    }
    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    let (phase2_tx, phase2_rx) = std::sync::mpsc::channel::<()>();
    let phase2 = Arc::new(Latch::new(phase2_tx));
    let handles = Arc::new(Mutex::new(Vec::<QueryHandle>::new()));
    let writer_hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        pre_phase2_handles: Some(Arc::clone(&handles)),
        pre_phase2_latch: Some(Arc::clone(&phase2)),
        ..WriterHook::default()
    };
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        writer_hook,
    )
    .expect("start hooked service");
    let _open_entry = OpenLatchOnDrop(Arc::clone(&entry));
    let _open_phase2 = OpenLatchOnDrop(Arc::clone(&phase2));
    let submit =
        |statement: &str| Box::pin(service.execute_write(statement.to_owned(), no_params()));

    let mut sentinel = submit("CREATE (:Sentinel)");
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx.recv().expect("sentinel parked");
    let mut link = submit("MATCH (x:X) CREATE (x)-[:R]->(x)");
    assert!(poll_once(&mut link).is_pending());
    // Refused inside the group, because of the relationship that is not committed.
    let mut delete = submit("MATCH (x:X) DELETE x");
    assert!(poll_once(&mut delete).is_pending());
    let mut later = submit("CREATE (:Later)");
    assert!(poll_once(&mut later).is_pending());

    entry.open();
    sentinel.await.expect("sentinel terminal");
    phase2_rx.recv().expect("parked before Phase 2");
    let survivors = handles.lock().unwrap().clone();
    assert_eq!(survivors.len(), 2, "the delete was set aside");
    service
        .cancel_query(&survivors[0])
        .expect("cancel the link");
    phase2.open();

    let error = link.await.expect_err("cancelled");
    assert!(matches!(error, ServerWriteError::Cancelled), "{error:?}");
    delete.await.expect("there is no relationship to refuse it");
    later.await.expect("later commits");
    assert_eq!(node_count(&db), 2, "the sentinel and Later; X is deleted");
}

/// A cancel that arrives after the commit was refused for another member, while terminal control of
/// this one is closed, still cancels it when it is run again.
#[tokio::test]
async fn write_coalescing_a_cancel_while_control_is_closed_takes_effect() {
    let path = tmp_path("coalesce-closed-cancel");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    let (phase2_tx, phase2_rx) = std::sync::mpsc::channel::<()>();
    let phase2 = Arc::new(Latch::new(phase2_tx));
    let (closed_tx, closed_rx) = std::sync::mpsc::channel::<()>();
    let closed = Arc::new(Latch::new(closed_tx));
    let handles = Arc::new(Mutex::new(Vec::<QueryHandle>::new()));
    let writer_hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        pre_phase2_handles: Some(Arc::clone(&handles)),
        pre_phase2_latch: Some(Arc::clone(&phase2)),
        refused_commit_latch: Some(Arc::clone(&closed)),
        ..WriterHook::default()
    };
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        writer_hook,
    )
    .expect("start hooked service");
    let _open_entry = OpenLatchOnDrop(Arc::clone(&entry));
    let _open_phase2 = OpenLatchOnDrop(Arc::clone(&phase2));
    let _open_closed = OpenLatchOnDrop(Arc::clone(&closed));

    let mut sentinel = Box::pin(service.execute_write("CREATE (:Sentinel)".into(), no_params()));
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx.recv().expect("sentinel parked");
    let mut futures: Vec<_> = ["First", "Second", "Third"]
        .iter()
        .map(|label| {
            let mut fut =
                Box::pin(service.execute_write(format!("CREATE (:{label})"), no_params()));
            assert!(poll_once(&mut fut).is_pending(), "{label} enqueued");
            fut
        })
        .collect();

    entry.open();
    sentinel.await.expect("sentinel terminal");
    phase2_rx.recv().expect("parked before Phase 2");
    let survivors = handles.lock().unwrap().clone();
    service.cancel_query(&survivors[0]).expect("cancel First");
    phase2.open();
    closed_rx.recv().expect("parked with control closed");
    service.cancel_query(&survivors[1]).expect("cancel Second");
    closed.open();

    let third = futures.pop().expect("Third");
    for refused in futures {
        let error = refused.await.expect_err("cancelled");
        assert!(matches!(error, ServerWriteError::Cancelled), "{error:?}");
    }
    third.await.expect("Third runs again");
    assert_eq!(node_count(&db), 2, "the sentinel and Third");
}

/// A delete refused before it stages anything fails alone.
#[tokio::test]
async fn write_coalescing_a_refused_delete_leaves_the_other_members_committed() {
    let path = tmp_path("coalesce-refused-delete");
    let _g = TempPath(path.clone());
    let limits = grax_storage::WriteLimits {
        max_detach_relationships: 1,
        ..grax_storage::WriteLimits::default()
    };
    let db = TemporaryDatabase::create(&path, |path| Database::create_with_limits(path, limits))
        .expect("create database");
    {
        let w = db.storage().begin_write().expect("seed");
        let a_label = w.intern_label("A").expect("intern A");
        let ty = w.intern_reltype("R").expect("intern R");
        let a = w
            .create_node(vec![a_label], Default::default())
            .expect("node A");
        for _ in 0..2 {
            w.create_edge(a, a, ty, Default::default()).expect("edge");
        }
        w.commit().expect("seed commit");
    }
    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");
    let _open_entry = OpenLatchOnDrop(Arc::clone(&entry));
    let submit = |statement: &str| {
        Box::pin(lane.execute_write(
            statement.into(),
            no_params(),
            CancellationToken::new(),
            None,
        ))
    };

    let mut sentinel = submit("CREATE (:Sentinel)");
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("sentinel parked");
    let mut earlier = submit("CREATE (:Earlier)");
    assert!(poll_once(&mut earlier).is_pending());
    let mut plain = submit("MATCH (a:A) DELETE a");
    assert!(poll_once(&mut plain).is_pending());
    let mut over_cap = submit("MATCH (a:A) DETACH DELETE a");
    assert!(poll_once(&mut over_cap).is_pending());
    let mut later = submit("CREATE (:Later)");
    assert!(poll_once(&mut later).is_pending());

    entry.open();
    sentinel.await.expect("sentinel terminal");
    let plain = format!("{:?}", plain.await.expect_err("the node has relationships"));
    assert!(plain.contains("NodeHasEdges"), "{plain}");
    let over_cap = format!("{:?}", over_cap.await.expect_err("over the detach cap"));
    assert!(over_cap.contains("WriteTooLarge"), "{over_cap}");
    earlier.await.expect("earlier member commits");
    later.await.expect("later member commits");
    assert_eq!(node_count(&db), 4, "A, the sentinel and both other members");
}

/// Runs `statement` between two creates in one shared write, over an `Online` index on `:L(p)`.
/// Returns the three outcomes' success and the middle one's error, and the node count after.
async fn a_value_the_index_refuses_in_a_group(statement: &str) -> (bool, bool, String, u64) {
    let path = tmp_path("coalesce-unencodable");
    let _g = TempPath(path.clone());
    let db =
        TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create database");
    // The index is built by hand below. The scheduler would take the same job, and a segment run
    // while it holds or waits for the write lane is refused as `Busy`.
    db.begin_shutdown();
    db.join().expect("stop the index scheduler");
    {
        let w = db.storage().begin_write().expect("seed");
        let l = w.intern_label("L").expect("intern L");
        let m = w.intern_label("M").expect("intern M");
        let p = w.intern_propkey("p").expect("intern p");
        w.create_node(vec![l], [(p, Value::Int(1))].into_iter().collect())
            .expect("node L");
        w.create_node(vec![m], [(p, Value::List(vec![]))].into_iter().collect())
            .expect("node M");
        w.commit().expect("seed commit");
    }
    let job = db
        .storage()
        .create_index_named("L", "p")
        .expect("create index")
        .job_id;
    while db
        .storage()
        .run_index_job_segment(job, 16)
        .expect("backfill")
        == grax_storage::SegmentOutcome::Progressed
    {}

    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");
    let _open_entry = OpenLatchOnDrop(Arc::clone(&entry));
    let submit = |statement: &str| {
        Box::pin(lane.execute_write(
            statement.into(),
            no_params(),
            CancellationToken::new(),
            None,
        ))
    };

    let mut sentinel = submit("CREATE (:Sentinel)");
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("sentinel parked");
    let mut earlier = submit("CREATE (:Earlier)");
    assert!(poll_once(&mut earlier).is_pending());
    let mut refused = submit(statement);
    assert!(poll_once(&mut refused).is_pending());
    let mut later = submit("CREATE (:Later)");
    assert!(poll_once(&mut later).is_pending());

    entry.open();
    sentinel.await.expect("sentinel terminal");
    let refused = format!(
        "{:?}",
        refused.await.expect_err("the value cannot be indexed")
    );
    let earlier = earlier.await.is_ok();
    let later = later.await.is_ok();
    (earlier, later, refused, node_count(&db))
}

/// A value an index cannot hold fails its own statement; the others in the shared write commit.
#[tokio::test]
async fn write_coalescing_a_refused_index_value_fails_alone() {
    for statement in [
        "CREATE (:L {p: [1]})",
        "MATCH (a:L) SET a.p = [1]",
        "MATCH (m:M) SET m:L",
    ] {
        let (earlier, later, refused, nodes) =
            a_value_the_index_refuses_in_a_group(statement).await;
        assert!(
            refused.contains("IndexEncodingError"),
            "{statement}: {refused}"
        );
        assert!(earlier && later, "{statement}: the others commit");
        assert_eq!(
            nodes, 5,
            "{statement}: both seeds, the sentinel and the other two"
        );
    }
}

/// A statement that stored a node before it reached the value has no way to undo only itself, so the
/// group is rolled back and the others run again.
#[tokio::test]
async fn write_coalescing_a_refused_index_value_after_a_create_stores_nothing_of_it() {
    let (earlier, later, refused, nodes) =
        a_value_the_index_refuses_in_a_group("CREATE (:L {p: 2}), (:L {p: [1]})").await;
    assert!(refused.contains("IndexEncodingError"), "{refused}");
    assert!(earlier && later);
    assert_eq!(nodes, 5, "both seeds, the sentinel and the other two");
}

/// A panic genuinely AFTER every survivor has already won the arbiter's edge 4 (commit-entry) --
/// raised from within the commit after the transaction has been taken, not from a synthetic hook
/// inside the commit-entry callback -- must not strand them in `CommitEntered`. Every one of them
/// must still finish, through edge 6 (`FinishCommitted`, taken once commit was entered), never
/// edge 5.
///
/// The panic is the neutral `FaultPlan`'s durability-stage point. It is reached only by a real
/// commit, after `WriteTxn::commit_with_fallible_entry` has run `on_commit_entry` and taken the
/// underlying transaction (`self.session.take()`, `grax-storage/src/db.rs`), never during the
/// transaction's own earlier writes. By then every survivor has definitively won edge 4, so there is
/// no "impossible" `CommitEntered`-but-never-taken state to model. A hook that panicked inside
/// `on_commit_entry` would fire before the take and would not show this.
///
/// The point fires in `RocksDatabaseOwner::before_commit`, after all of the transaction's writes and
/// immediately before the engine commit is called.
#[tokio::test]
async fn write_coalescing_a_panic_after_every_edge_4_win_still_finishes_every_survivor() {
    let path = tmp_path("coalesce-panic-post-entry");
    let _g = TempPath(path.clone());
    let plan = grax_storage::FaultPlan::new();
    plan.configure_panic_at_durability_stage(
        "PanicOnSyncBackend: injected post-commit-entry storage fault (test)",
    );
    let db = TemporaryDatabase::create(&path, |path| {
        let storage = grax_storage::Database::create_with_fault_plan_for_test(path, plan.clone())
            .expect("create db over the panic-injecting backend");
        Database::from_storage_for_test(storage)
    })
    .expect("wrap facade");

    // `entry_latch` parks the sentinel BEFORE its own drive even begins -- letting A/B queue up
    // behind it exactly like every other test in this module. `pre_phase2_latch` then parks the
    // A/B BATCH itself strictly AFTER Phase 1 has already run BOTH of their statements to success
    // (that is when `pre_phase2_handles`/`pre_phase2_latch` fire) but BEFORE Phase 2's shared
    // `commit_with_fallible_entry` call even begins -- arming the neutral durability-stage panic
    // here, rather than any in-process hook inside the commit-entry callback, is what makes the
    // injected panic land truthfully after `self.inner.take()` instead of before it.
    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    let (phase2_tx, phase2_rx) = std::sync::mpsc::channel::<()>();
    let phase2 = Arc::new(Latch::new(phase2_tx));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        pre_phase2_latch: Some(Arc::clone(&phase2)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");

    let mut sentinel = Box::pin(lane.execute_write(
        "CREATE (:Sentinel)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx.recv().expect("sentinel parked");

    let mut a = Box::pin(lane.execute_write(
        "CREATE (:A)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut a).is_pending());
    let mut b = Box::pin(lane.execute_write(
        "CREATE (:B)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut b).is_pending());

    entry.open();
    sentinel.await.expect("sentinel terminal");
    phase2_rx
        .recv()
        .expect("A and B both succeeded in Phase 1 and are parked before Phase 2 begins");

    // Arm the durability-stage panic now -- Phase 1 is fully done for both A and B; the only
    // commit this database still has to make is Phase 2's own `w.commit()`, so the point is reached
    // there.
    plan.arm_panic_at_durability_stage();
    phase2.open();

    let err_a = a.await.expect_err("A must not silently succeed");
    assert!(
        matches!(err_a, ServerWriteError::Panicked),
        "A already won edge 4 before the panic -- it finishes via edge 6 with Panicked, not a \
         stranded CommitEntered: {err_a:?}"
    );
    let err_b = b.await.expect_err("B must not silently succeed");
    assert!(
        matches!(err_b, ServerWriteError::Panicked),
        "B already won edge 4 before the panic too: {err_b:?}"
    );

    assert_eq!(
        node_count(&db),
        1,
        "the live handle's current view shows only the sentinel -- proof that reads still work \
         against this handle after the injected fault, NOT a claim about durable commit truth, \
         which this test does not reopen to check"
    );

    // The sole writer thread is still alive and answers the next submission. What it answers is the
    // engine's, because a storage fault at the durable commit, unlike a panic during query execution
    // (`write_coalescing_a_panicking_member_fails_alone`), can leave an
    // engine unusable. This one takes the next submission.
    let post_fault = lane
        .execute_write(
            "CREATE (:AfterFault)".into(),
            no_params(),
            CancellationToken::new(),
            None,
        )
        .await;
    {
        assert!(
            post_fault.is_ok(),
            "the next write must succeed: {post_fault:?}"
        );
        // What it sees: the sentinel and itself. Neither survivor of the failed batch left a trace.
        assert_eq!(node_count(&db), 2);
        let catalog = db.storage().catalog().expect("catalog");
        for absent in ["A", "B"] {
            assert_eq!(catalog.label_id(absent).expect("label lookup"), None);
        }
        for present in ["Sentinel", "AfterFault"] {
            assert!(catalog.label_id(present).expect("label lookup").is_some());
        }
    }
}

/// Finding 4: a batch where every member resolves in Phase 1 (zero survivors) must roll back and
/// go straight to the tail, never calling `commit_with_fallible_entry` at all -- proved by
/// `Database::commit_seq()` staying exactly unchanged (an unowned physical commit would still
/// advance it even though no job ever won edge 4).
#[tokio::test]
async fn write_coalescing_a_batch_with_zero_survivors_never_physically_commits() {
    let path = tmp_path("coalesce-zero-survivors");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    let hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        ..WriterHook::default()
    };
    let lane =
        WriterLane::new_with_hook(db.clone(), &cfg(64), claim(&db), hook).expect("build lane");

    let mut sentinel = Box::pin(lane.execute_write(
        "CREATE (:Sentinel)".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx.recv().expect("sentinel parked");

    // Both members fail to bind (undefined variable) -- zero-mutation-delta ordinary failures,
    // population (b), so Phase 1 produces zero survivors.
    let mut bad1 = Box::pin(lane.execute_write(
        "CREATE (:Bad1) RETURN nope".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut bad1).is_pending());
    let mut bad2 = Box::pin(lane.execute_write(
        "CREATE (:Bad2) RETURN alsoNope".into(),
        no_params(),
        CancellationToken::new(),
        None,
    ));
    assert!(poll_once(&mut bad2).is_pending());

    // Captured BEFORE releasing the sentinel: once released, the writer thread immediately
    // processes bad1+bad2 on its own thread, concurrently with this task waking from its own
    // `.await` -- reading `commit_seq` any later would race whatever this test exists to prove.
    let commit_seq_before = db.storage().commit_seq().expect("read commit_seq");

    entry.open();
    sentinel.await.expect("sentinel terminal");

    let err1 = bad1.await.expect_err("bad1 must fail");
    assert!(
        !matches!(err1, ServerWriteError::BatchAborted),
        "bad1's own ordinary failure, not a sibling's fault: {err1:?}"
    );
    let err2 = bad2.await.expect_err("bad2 must fail");
    assert!(
        !matches!(err2, ServerWriteError::BatchAborted),
        "bad2's own ordinary failure, not a sibling's fault: {err2:?}"
    );

    let commit_seq_after = db.storage().commit_seq().expect("read commit_seq");
    assert_eq!(
        commit_seq_after,
        commit_seq_before + 1,
        "commit_seq must advance by exactly 1 (the sentinel's own legitimate commit) -- a second \
         advance would mean the zero-survivor batch physically committed anyway"
    );
    assert_eq!(node_count(&db), 1, "only the sentinel ever committed");
}

/// Round 2 code review, finding 2 (the required test this round's REVISE restated as still
/// missing): a member's own token is cancelled AFTER it has already been dequeued into the batch
/// (its `QueryHandle` is real and reachable) but BEFORE Phase 1's sequential loop reaches that
/// specific member's own turn -- an earlier member is still being processed. Distinguishes this
/// from `write_coalescing_a_precancelled_submission_resolves_via_queue_control_not_the_batch`
/// (cancelled BEFORE ever being dequeued at all, intercepted by Q16a queue control, never reaching
/// a batch or this admission check in the first place).
#[tokio::test]
async fn write_coalescing_a_member_cancelled_after_dequeue_but_before_its_own_turn_is_excluded() {
    let path = tmp_path("coalesce-mid-phase1-cancel");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

    let (entry_tx, entry_rx) = std::sync::mpsc::channel::<()>();
    let entry = Arc::new(Latch::new(entry_tx));
    let (between_tx, between_rx) = std::sync::mpsc::channel::<()>();
    let between = Arc::new(Latch::new(between_tx));
    let all_handles = Arc::new(Mutex::new(Vec::<Option<QueryHandle>>::new()));
    let writer_hook = WriterHook {
        entry_latch: Some(Arc::clone(&entry)),
        between_phase1_members_latch: Some(Arc::clone(&between)),
        all_member_handles: Some(Arc::clone(&all_handles)),
        ..WriterHook::default()
    };
    let service = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        writer_hook,
    )
    .expect("start hooked service");

    let mut sentinel = Box::pin(service.execute_write("CREATE (:Sentinel)".into(), no_params()));
    assert!(poll_once(&mut sentinel).is_pending());
    entry_rx.recv().expect("sentinel parked");

    let mut m0 = Box::pin(service.execute_write("CREATE (:M0)".into(), no_params()));
    assert!(poll_once(&mut m0).is_pending());
    let mut m1 = Box::pin(service.execute_write("CREATE (:M1)".into(), no_params()));
    assert!(poll_once(&mut m1).is_pending());
    let mut m2 = Box::pin(service.execute_write("CREATE (:M2)".into(), no_params()));
    assert!(poll_once(&mut m2).is_pending());

    entry.open();
    sentinel.await.expect("sentinel terminal");

    // Pauses AFTER M0's own Phase-1 turn (success) but BEFORE M1's own turn begins -- M1 (and M2)
    // are already dequeued into this batch (real handles below), just not yet processed.
    between_rx
        .recv()
        .expect("paused after M0's own turn, before M1's turn begins");
    let handles = all_handles.lock().unwrap().clone();
    assert_eq!(
        handles.len(),
        3,
        "all three members were already dequeued into this batch"
    );
    let m1_handle = handles[1]
        .clone()
        .expect("M1 has a real registration through the full ExecutionService harness");

    // Cancel M1 NOW, while M0 has already succeeded and M1/M2 are still waiting for their own
    // Phase-1 turn -- genuinely "dequeued, not yet its turn," unlike a pre-submission cancel.
    service.cancel_query(&m1_handle).expect("cancel M1");
    between.open();

    let r_m0 = m0
        .await
        .expect("M0 unaffected by a LATER sibling's cancellation");
    assert!(matches!(r_m0, StatementOutcome::Write { .. }));
    let err_m1 = m1.await.expect_err("M1 must not commit");
    assert!(
        matches!(err_m1, ServerWriteError::Cancelled),
        "M1 is excluded at its own Phase-1 admission check with its own real cause, never \
         BatchAborted -- it never touched the shared transaction at all: {err_m1:?}"
    );
    let r_m2 = m2.await.expect("M2 unaffected by M1's exclusion");
    assert!(matches!(r_m2, StatementOutcome::Write { .. }));

    assert_eq!(
        node_count(&db),
        3,
        "sentinel + M0 + M2 committed; M1 alone was excluded, its exclusion did not touch M0 or M2"
    );
}

/// `GET /ready` does not wait for a poll: with the engine poll hung it answers at once, and says
/// that the server is not ready once the last reading is too old.
// Each request runs on its own thread, so a handler that blocked would leave this one to see it.
#[tokio::test(flavor = "current_thread")]
async fn readiness_answers_while_the_store_poll_hangs() {
    let (release, held) = std::sync::mpsc::channel::<()>();
    let mut polls = 0;
    crate::readiness::plant_poll_hook(
        move || {
            polls += 1;
            if polls > 1 {
                // Ends when the sender goes.
                let _ = held.recv();
            }
        },
        Duration::from_secs(10),
    );
    let authority = TemporaryCleanupAuthority::new(
        TemporaryDatabaseTarget::reserve("ready-hung-poll").expect("reserve"),
    );
    let db = Database::create(authority.path().expect("path")).expect("create");
    let service = ExecutionService::start(db, ServerConfig::default()).expect("start service");
    let app = crate::http::router(service.clone(), 1_000_000);
    let ready = || async {
        let request = HttpRequest::builder()
            .header("host", "localhost")
            .uri("/ready")
            .body(Body::empty())
            .expect("build request");
        let (answer, answered) = std::sync::mpsc::channel();
        let app = app.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime");
            let _ = answer.send(runtime.block_on(async {
                let response = tower::ServiceExt::oneshot(app, request)
                    .await
                    .expect("router responds");
                let status = response.status();
                let bytes = to_bytes(response.into_body(), usize::MAX)
                    .await
                    .expect("body");
                (status, bytes)
            }));
        });
        let (status, bytes) = answered
            .recv_timeout(Duration::from_secs(1))
            .expect("answers without the poll");
        (
            status,
            grax_wire::decode_readiness_response(&bytes).expect("decode readiness"),
        )
    };

    let deadline = Instant::now() + Duration::from_secs(30);
    // The first poll ends and the store is known.
    while ready().await.0 != StatusCode::OK {
        assert!(Instant::now() < deadline, "{:?}", service.readiness());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    loop {
        let (status, document) = ready().await;
        if document
            .reasons
            .contains(&grax_wire::WireReadinessReason::StorageUnknown)
        {
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            break;
        }
        assert!(Instant::now() < deadline, "{document:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    drop(release);
}

// ---- A queued change past its deadline gives the deadline on both transports -----------------------

#[tokio::test]
async fn a_queued_index_change_or_profile_past_its_deadline_is_a_deadline_on_both_transports() {
    const STATEMENTS: [&str; 2] = [
        "CREATE INDEX ON :QueuedPast(name)",
        "PROFILE CREATE (:QueuedPast {name: 'x'})",
    ];
    let path = tmp_path("queued-past-deadline");
    let _g = TempPath(path.clone());
    let db = TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
    let baseline = node_count(&db);

    let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
    let entry = std::sync::Arc::new(Latch::new(arrived_tx));
    let hook = WriterHook {
        entry_latch: Some(std::sync::Arc::clone(&entry)),
        ..WriterHook::default()
    };
    let svc = ExecutionService::start_with_test_hooks(
        db.clone(),
        ServerConfig::default(),
        TestHook::default(),
        hook,
    )
    .expect("start hooked service");
    let adapter = grpc_adapter(&svc);
    let app = crate::http::router(std::sync::Arc::clone(&svc), 1_000_000);

    let mut sentinel = run_stream(
        &adapter,
        grpc_run("CREATE (:QueuedPastSentinel)", proto::ExecutionMode::Write),
    )
    .await
    .expect("sentinel stream");
    assert!(poll_next_once(&mut sentinel).is_pending());
    arrived_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the sentinel holds the writer at entry");

    let mut grpc_targets = Vec::new();
    let mut http_targets = Vec::new();
    for statement in STATEMENTS {
        let mut request = grpc_run(statement, proto::ExecutionMode::Write);
        request.get_mut().requested_deadline = Some(proto::RequestedDeadline { timeout_ms: 100 });
        let mut target = run_stream(&adapter, request).await.expect("target stream");
        assert!(
            poll_next_once(&mut target).is_pending(),
            "{statement} queued"
        );
        grpc_targets.push(target);

        let request = WireRequest {
            query_handle: next_query_handle(),
            requested_deadline: Some(grax_wire::WireRequestedDeadline { timeout_ms: 100 }),
            statement: statement.to_owned(),
            params: BTreeMap::new(),
            mode: WireExecutionMode::Write,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let request = HttpRequest::builder()
            .header("host", "localhost")
            .method("POST")
            .uri("/query")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                grax_wire::to_json(&request).expect("encode request"),
            ))
            .expect("build request");
        http_targets.push(tokio::spawn(app.clone().oneshot(request)));
    }
    tokio::time::sleep(Duration::from_millis(250)).await;
    entry.open();
    let _ = next_ok(&mut sentinel).await;

    for (statement, mut target) in STATEMENTS.into_iter().zip(grpc_targets) {
        let error = target
            .next()
            .await
            .expect("an item")
            .expect_err("the queued target is refused");
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{statement}");
        let detail = proto::ErrorDetail::decode(error.details()).expect("error detail");
        assert_eq!(
            detail.code,
            proto::ErrorCode::DeadlineExceeded as i32,
            "{statement}"
        );
        assert_eq!(
            detail.message,
            ErrorCode::DeadlineExceeded.public_message(),
            "{statement}"
        );
    }
    for (statement, target) in STATEMENTS.into_iter().zip(http_targets) {
        let response = target.await.expect("task").expect("route");
        assert_eq!(
            response.status(),
            StatusCode::GATEWAY_TIMEOUT,
            "{statement}"
        );
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let terminal = grax_wire::decode_terminal_envelope(&body).expect("terminal");
        assert!(
            matches!(
                terminal.body,
                grax_wire::WireTerminalBody::Reason {
                    reason: grax_wire::WireTerminalReason::Deadline,
                    ..
                }
            ),
            "{statement}: {:?}",
            terminal.body
        );
    }
    assert_eq!(node_count(&db), baseline + 1, "only the sentinel landed");
    drop(adapter);
    drop(app);
    drop(svc);
}

/// A service with one execution slot, held by a first read, so that every further read waits.
struct WaitingReadParameters {
    svc: Arc<ExecutionService>,
    occupier: crate::ServerReadHandle,
    latch: Arc<CapLatch>,
    baseline: usize,
    _open: OpenCapLatchOnDrop,
    _db: TemporaryDatabase<Database>,
    _path: TempPath,
}

const WAITING_PARAMETER_ITEMS: usize = 10_000;

impl WaitingReadParameters {
    async fn start(tag: &str) -> Self {
        let path = tmp_path(tag);
        let guard = TempPath(path.clone());
        let db = quiesced_db(&path);
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        let latch = Arc::new(CapLatch::new(arrived_tx));
        let open = OpenCapLatchOnDrop(Arc::clone(&latch));
        let mut hook = TestHook::default();
        hook.latch = Some(Arc::clone(&latch));
        let config = ServerConfig {
            max_read_concurrency: 1,
            ..ServerConfig::default()
        };
        let svc = ExecutionService::start_with_test_hooks(
            db.clone(),
            config,
            hook,
            WriterHook::default(),
        )
        .expect("start hooked service");
        let baseline = svc.governor().in_use_by(MemoryOwner::Query);
        let occupier = svc
            .execute_read("RETURN 1 AS n".to_owned(), no_params())
            .await
            .expect("the first read starts");
        arrived_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("the first read holds the only slot");
        Self {
            svc,
            occupier,
            latch,
            baseline,
            _open: open,
            _db: db,
            _path: guard,
        }
    }

    fn query_bytes(&self) -> usize {
        self.svc.governor().in_use_by(MemoryOwner::Query)
    }

    /// Leaves room under the ceiling for a read's other charges, not for its parameters.
    fn fill_ceiling(&self) -> impl Drop {
        let governor = self.svc.governor();
        governor
            .try_reserve(
                MemoryOwner::WriteOverlay,
                governor.cap() - governor.in_use() - 64 * 1024,
            )
            .expect("hold most of the ceiling")
    }

    async fn finish(mut self) {
        while self
            .occupier
            .next_batch()
            .await
            .expect("first read")
            .is_some()
        {}
        assert_eq!(self.query_bytes(), self.baseline);
    }
}

const WAITING_STATEMENTS: [&str; 2] = ["RETURN $v AS n", "EXPLAIN RETURN $v AS n"];

fn waiting_params() -> BTreeMap<String, WireCell> {
    let list = vec![WireCell::Int(1); WAITING_PARAMETER_ITEMS];
    BTreeMap::from([("v".to_owned(), WireCell::List(list))])
}

#[tokio::test]
async fn http_parameters_of_a_waiting_read_are_charged() {
    let reads = WaitingReadParameters::start("http-waiting-parameters").await;
    let app = router(Arc::clone(&reads.svc), 1 << 20);
    for statement in WAITING_STATEMENTS {
        let request = || wire_request(statement, waiting_params(), WireExecutionMode::Read);
        let (first, second) = (request(), request());
        let before = reads.query_bytes();
        let mut waiting = Box::pin(post_query(app.clone(), &first));
        assert!(poll_once(&mut waiting).is_pending());
        assert_eq!(reads.svc.read_queue_depth(), 1, "{statement}");
        let charged = reads.query_bytes() - before;
        assert!(
            charged >= WAITING_PARAMETER_ITEMS * size_of::<Value>(),
            "{statement}: {charged}"
        );

        let held = reads.fill_ceiling();
        let mut refused = Box::pin(post_query(app.clone(), &second));
        let Poll::Ready((status, body)) = poll_once(&mut refused) else {
            panic!("{statement}: a read whose parameters do not fit must not wait");
        };
        assert_eq!(status, http_status_for(ErrorCode::ResourceLimit));
        let body = String::from_utf8(body).expect("utf-8 body");
        assert!(body.contains("RESOURCE_LIMIT"), "{statement}: {body}");
        drop(held);

        drop(waiting);
        assert_eq!(reads.query_bytes(), before, "{statement}: abandoned");
    }

    // One that waits, then runs.
    let request = wire_request("RETURN 2 AS n", waiting_params(), WireExecutionMode::Read);
    let mut waiting = Box::pin(post_query(app.clone(), &request));
    assert!(poll_once(&mut waiting).is_pending());
    reads.latch.open();
    let (status, _) = waiting.await;
    assert_eq!(status, StatusCode::OK);
    // It keeps the database open.
    drop(app);
    reads.finish().await;
}

#[tokio::test]
async fn grpc_parameters_of_a_waiting_read_are_charged() {
    let reads = WaitingReadParameters::start("grpc-waiting-parameters").await;
    let adapter = grpc_adapter(&reads.svc);
    let request = |statement: &str| {
        let mut request = grpc_run(statement, proto::ExecutionMode::Read);
        let list = proto::ListValue {
            values: vec![
                proto::Value {
                    kind: Some(proto::value::Kind::IntValue(1)),
                };
                WAITING_PARAMETER_ITEMS
            ],
        };
        request.get_mut().parameters = vec![proto::Parameter {
            name: "v".to_owned(),
            value: Some(proto::Value {
                kind: Some(proto::value::Kind::ListValue(list)),
            }),
        }];
        request
    };
    for statement in WAITING_STATEMENTS {
        let before = reads.query_bytes();
        let mut waiting = run_stream(&adapter, request(statement))
            .await
            .expect("stream");
        assert!(poll_next_once(&mut waiting).is_pending());
        assert_eq!(reads.svc.read_queue_depth(), 1, "{statement}");
        let charged = reads.query_bytes() - before;
        assert!(
            charged >= WAITING_PARAMETER_ITEMS * size_of::<Value>(),
            "{statement}: {charged}"
        );

        let held = reads.fill_ceiling();
        let mut refused = run_stream(&adapter, request(statement))
            .await
            .expect("stream");
        let Poll::Ready(Some(Err(status))) = poll_next_once(&mut refused) else {
            panic!("{statement}: a read whose parameters do not fit must not wait");
        };
        assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{statement}");
        drop(held);

        drop(waiting);
        assert_eq!(reads.query_bytes(), before, "{statement}: abandoned");
    }

    // One that waits, then runs.
    let mut waiting = run_stream(&adapter, request("RETURN 2 AS n"))
        .await
        .expect("stream");
    assert!(poll_next_once(&mut waiting).is_pending());
    reads.latch.open();
    while let Some(item) = waiting.next().await {
        item.expect("the waiting read runs");
    }
    // Both keep the database open.
    drop(waiting);
    drop(adapter);
    reads.finish().await;
}
