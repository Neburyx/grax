mod support;

mod phase5_gate {
    //! Phase 5 Slice 10a/10b gate: the semaphore-bounded `spawn_blocking` read executor + the bounded FIFO
    //! admission gate, through the PUBLIC `ExecutionService` surface — an end-to-end streamed read,
    //! statement admission (writes / index DDL / `EXPLAIN`/`PROFILE` / parse errors rejected before any
    //! permit), the shared storage read cap (a server read and embedded readers contend for the same
    //! `max_open_read_txns` registry), and the bounded FIFO admission cap (`max_inflight_reads` full →
    //! typed `AdmissionFull`, plus the `read_queue_depth` accessor).
    //!
    //! Deterministic in-drive proofs that need the executor's private `#[cfg(test)]` latch/fault hooks —
    //! peak concurrency reaches the cap, snapshot-opens-after-permit, the drive-panic path, and the whole
    //! 10b admission proof set (FIFO order, memory reservation + rollback, cancellation, terminal-consumption
    //! release) — live as LIBRARY UNIT tests in `src/read_executor.rs` (an integration test cannot see
    //! library `#[cfg(test)]` hooks). This file exercises only the public, hook-free surface.
    //!
    //! Every test uses a current-thread `#[tokio::test]` runtime (the service runs on the caller's
    //! runtime and creates none). A panic-safe RAII `TempPath` guard is declared BEFORE its `Database`
    //! so reverse drop order tears the DB down first, then removes the file.
    use super::*;

    use std::collections::{BTreeMap, BTreeSet, HashMap};
    use std::future::Future;
    use std::net::SocketAddr;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};
    use std::time::{Duration, Instant};

    use axum::body::{to_bytes, Body};
    use axum::http::{header, Request as HttpRequest, StatusCode};
    use http_body_util::BodyExt as _;
    use tower::ServiceExt as _;

    use grax::{Database, WriteLimits};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryConstructionError,
        TemporaryDatabaseTarget,
    };
    // The `Catalog` trait brings `label_id`/`propkey_id` into scope for the Slice 14c DROP-INDEX
    // durable-verification test.
    use grax_core::ErrorCode;
    use grax_core::{
        DatabaseId, EdgeId, EdgeSnapshot, LabelId, MemoryGovernor, MemoryOwner, NodeId,
        NodeSnapshot, PathSnapshot, PropKeyId, PropMap, PublicPlanArg, PublicPlanDocument,
        PublicPlanNode, PublicPlanProfile, RelTypeId, ResultCell, RowBatch, Value,
    };
    use grax_query::StatementClass;
    use grax_server::{
        bind_grpc_listener, bind_listener, grpc_code_for, http_status_for, router, serve_grpc,
        serve_http, ExecutionService, GrpcAdapter, GrpcConfig, GrpcListenerError, HttpAdapter,
        HttpConfig, ListenerError, QueryMode, QueryOutcome, ServerConfig, ServerQueryError,
        ServerReadError, ServerWriteError, ServiceState, ShutdownReport, ShutdownStatus,
        ShutdownStep, StatementOutcome, GRPC_FILE_DESCRIPTOR_SET,
    };
    use grax_storage::{Catalog, IndexReadProduct};
    use grax_wire::{
        convert_outcome, convert_value, decode_index_job, decode_index_list,
        decode_schema_response, from_json, proto, to_json, EntityNameResolver,
        WireCapabilityAdvertisement, WireCapabilityEntry, WireCapabilityId, WireCapabilityMetadata,
        WireCell, WireError, WireErrorCode, WireErrorResponse, WireExecutionMode,
        WireFramingPreference, WireHealthResponse, WireIndexDdlRequest, WireIndexJob,
        WireIndexJobState, WireIndexList, WireIndexState, WireJobKind, WireNdjsonHeader,
        WireNdjsonRecord, WireNdjsonRow, WirePlanArg, WirePlanDocument, WirePlanNode,
        WirePlanProfile, WireReadinessReason, WireRequest, WireResponse, WireResponseBody,
        WireSchemaResponse, WireServiceState, WireTerminalBody, WireTerminalEnvelope,
        WireTerminalReason, WireVersion, MAX_NESTING_DEPTH, MAX_VALUE_BYTES, MIN_RESPONSE_BYTES,
        WIRE_VERSION,
    };
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Level, Metadata, Subscriber};

    use support::client::{ClientWriteOutcome, TestClient};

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

    /// A panic-safe checked-cleanup guard, declared before every database owner and dependent.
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

    fn expected_live_capabilities() -> WireCapabilityAdvertisement {
        let facts: &[(&str, &[(&str, &str)])] = &[
            (
                "cap.v2.buffered_terminal",
                &[("grammar", "terminal-envelope")],
            ),
            (
                "cap.v2.deadline_policy",
                &[("policy", "server-default-and-maximum")],
            ),
            (
                "cap.v2.owner_cancel",
                &[("semantics", "owner-effect-idempotent")],
            ),
            (
                "cap.v2.query_handle",
                &[
                    ("entropy", "128-bit-csprng"),
                    ("producer", "client"),
                    ("server_validation", "canonical-form-only"),
                ],
            ),
            (
                "cap.v2.streaming_terminal",
                &[("grammar", "header-rows-terminal")],
            ),
            ("cap.v2.wire_format", &[("version", "3")]),
        ];

        let mut entries = facts
            .iter()
            .map(|(id, metadata)| WireCapabilityEntry {
                id: WireCapabilityId::parse(id).expect("valid baseline capability id"),
                metadata: WireCapabilityMetadata::new(
                    metadata
                        .iter()
                        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                        .collect(),
                )
                .expect("valid baseline capability metadata"),
            })
            .collect::<Vec<_>>();
        entries.extend(
            grax_query::production_capability_matrix()
                .expect("valid query-owned capability matrix")
                .entries()
                .iter()
                .map(|entry| WireCapabilityEntry {
                    id: WireCapabilityId::parse(entry.id().as_str())
                        .expect("query capability id fits wire carrier"),
                    metadata: WireCapabilityMetadata::new(entry.metadata().entries().clone())
                        .expect("query capability metadata fits wire carrier"),
                }),
        );
        entries.sort_by(|left, right| left.id.cmp(&right.id));

        WireCapabilityAdvertisement::new(entries).expect("valid baseline capability advertisement")
    }

    /// Seed `(Ada{36}) -[:KNOWS]-> (Grace{45})` plus a lone `(Alan{41})` through the public storage seam.
    fn seed(db: &Database) {
        let w = db.storage().begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let name = w.intern_propkey("name").unwrap();
        let age = w.intern_propkey("age").unwrap();
        let knows = w.intern_reltype("KNOWS").unwrap();
        let mk = |n: &str, a: i64| -> PropMap {
            let mut m = PropMap::new();
            m.insert(name, Value::Str(n.to_owned()));
            m.insert(age, Value::Int(a));
            m
        };
        let ada = w.create_node(vec![person], mk("Ada", 36)).unwrap();
        let grace = w.create_node(vec![person], mk("Grace", 45)).unwrap();
        let _alan = w.create_node(vec![person], mk("Alan", 41)).unwrap();
        w.create_edge(ada, grace, knows, PropMap::new()).unwrap();
        w.commit().unwrap();
    }

    /// Seed `n` `Person` nodes sharing a label (Phase 5 Slice 13b), so one `MATCH` returns all of them —
    /// used to force a genuinely multi-batch server read (`SERVER_READ_BATCH_ROWS = 1024`, so `n >=
    /// 1025` guarantees at least two batches).
    fn seed_many(db: &Database, n: u64) {
        let w = db.storage().begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let name = w.intern_propkey("name").unwrap();
        for i in 0..n {
            let mut m = PropMap::new();
            m.insert(name, Value::Str(format!("p{i}")));
            w.create_node(vec![person], m).unwrap();
        }
        w.commit().unwrap();
    }

    /// Build a `WireRequest` with the given statement/params/mode, `framing: json`, and the current wire
    /// version — the common shape every Slice 13b HTTP test posts.
    fn wire_request(
        statement: &str,
        params: BTreeMap<String, WireCell>,
        mode: WireExecutionMode,
    ) -> WireRequest {
        WireRequest {
            query_handle: next_query_handle(),
            requested_deadline: None,
            statement: statement.to_owned(),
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

    fn next_proto_query_handle() -> Option<grax_wire::proto::QueryHandle> {
        Some(grax_wire::proto::wire_query_handle_to_proto(
            &next_query_handle(),
        ))
    }

    /// POST `req` (JSON-encoded) to `app`'s `/query` route in-process via `tower::ServiceExt::oneshot`
    /// (no socket bind) and return the response's status and raw body bytes.
    async fn post_query(app: axum::Router, req: &WireRequest) -> (StatusCode, Vec<u8>) {
        let response = post_query_response(app, req).await;
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect response body");
        (status, bytes.to_vec())
    }

    /// POST `req` to `/query` and return the still-live response without collecting its body. Slice 15a
    /// uses this both to inspect streaming headers and to model a client disconnect by dropping the body.
    async fn post_query_response(app: axum::Router, req: &WireRequest) -> axum::response::Response {
        let body = to_json(req).expect("encode request");
        let request = HttpRequest::builder()
            .header("host", "localhost")
            .method("POST")
            .uri("/query")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .expect("build request");
        app.oneshot(request).await.expect("router responds")
    }

    /// POST a raw (not necessarily JSON) body to `app`'s `/query` route, for the malformed/oversized
    /// body tests.
    async fn post_raw(app: axum::Router, raw_body: String) -> (StatusCode, Vec<u8>) {
        let request = HttpRequest::builder()
            .header("host", "localhost")
            .method("POST")
            .uri("/query")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(raw_body))
            .expect("build request");
        let response = app.oneshot(request).await.expect("router responds");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect response body");
        (status, bytes.to_vec())
    }

    /// `GET` `app`'s `/health` route in-process via `tower::ServiceExt::oneshot` (no socket bind) and
    /// return the response's status and raw body bytes (Phase 5 Slice 14e).
    async fn get_health(app: axum::Router) -> (StatusCode, Vec<u8>) {
        get_bare(app, "/health").await
    }

    async fn get_bare(app: axum::Router, path: &str) -> (StatusCode, Vec<u8>) {
        let request = HttpRequest::builder()
            .header("host", "localhost")
            .method("GET")
            .uri(path)
            .body(Body::empty())
            .expect("build request");
        let response = app.oneshot(request).await.expect("router responds");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect response body");
        (status, bytes.to_vec())
    }

    /// Assert `expected_native`/`expected_wire`/`expected_proto` all describe the same lifecycle state,
    /// observed through public native introspection, an in-process HTTP `/health` request, and an
    /// in-process protobuf `Health` RPC (Phase 5 Slice 20.2-S4e). Reuses `get_health` and
    /// `support::grpc::call_message` — no hand-rolled transport driver. Native state is reasserted
    /// before, between, and after the two transport calls so a sequential check still forms one stable
    /// checkpoint.
    async fn assert_health_state(
        svc: &Arc<ExecutionService>,
        app: &axum::Router,
        grpc_adapter: &GrpcAdapter,
        expected_native: ServiceState,
        expected_wire: WireServiceState,
        expected_proto: proto::ServiceState,
    ) {
        assert_eq!(svc.state(), expected_native, "native state mismatch");

        let (status, bytes) = get_health(app.clone()).await;
        assert_eq!(status, StatusCode::OK, "HTTP /health must be 200");
        let health: WireHealthResponse =
            from_json(std::str::from_utf8(&bytes).expect("valid utf8")).expect("decode health");
        assert_eq!(
            health.format_version, WIRE_VERSION,
            "HTTP health format version"
        );
        assert_eq!(
            svc.state(),
            expected_native,
            "native state mismatch (post-HTTP)"
        );
        assert_eq!(health.state, expected_wire, "HTTP /health state mismatch");
        // The state and the reasons are of one reading.
        let lifecycle_reason = match expected_wire {
            WireServiceState::Running => None,
            WireServiceState::Draining => Some(WireReadinessReason::Draining),
            WireServiceState::Stopping => Some(WireReadinessReason::Stopping),
            WireServiceState::Stopped => Some(WireReadinessReason::Stopped),
            WireServiceState::Failed => Some(WireReadinessReason::LifecycleFailed),
        };
        let listed = |reasons: &[WireReadinessReason]| {
            reasons
                .first()
                .copied()
                .filter(|first| *first <= WireReadinessReason::Draining)
        };
        assert_eq!(listed(&health.reasons), lifecycle_reason, "HTTP reasons");

        if lifecycle_reason.is_some() {
            let (status, bytes) = get_bare(app.clone(), "/ready").await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "HTTP /ready");
            let ready = grax_wire::decode_readiness_response(&bytes).expect("decode readiness");
            assert_eq!(listed(&ready.reasons), lifecycle_reason, "/ready reasons");
        }

        let out = support::grpc::call_message(
            grpc_adapter.clone(),
            "Health",
            &proto::AdminRequest {
                format_version: WIRE_VERSION.0,
            },
        )
        .await;
        assert_eq!(
            out.status,
            tonic::Code::Ok,
            "gRPC Health must be OK: {:?}",
            out.grpc_message
        );
        let health = out.decode_one::<proto::HealthResponse>();
        assert_eq!(
            health.format_version, WIRE_VERSION.0,
            "gRPC health format version"
        );
        assert_eq!(
            svc.state(),
            expected_native,
            "native state mismatch (post-gRPC)"
        );
        assert_eq!(
            health.state, expected_proto as i32,
            "gRPC Health state mismatch"
        );
        let health = proto::proto_health_to_wire(&health).expect("decode gRPC health");
        assert_eq!(listed(&health.reasons), lifecycle_reason, "gRPC reasons");
    }

    /// Bounded-poll `svc`'s public native state until it reports `want` (Phase 5 Slice 20.2-S4f),
    /// mirroring `poll_job_until`'s deadline/sleep shape. The explicit yield is required (not merely
    /// harmless): this loop's only other suspension point is the synchronous `std::thread::sleep`, which
    /// does not return control to the current-thread runtime, so without an `.await` point a
    /// `tokio::spawn`'d shutdown task would never be polled and this loop would spin to its own deadline.
    async fn poll_service_state_until(svc: &ExecutionService, want: ServiceState) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let state = svc.state();
            if state == want {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "service never reached {want:?} (last state {state:?})"
            );
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// Bounded-poll `db`'s one-active-service claim until it reports released (22a-s22), for a
    /// teardown that aborted an outer accept-loop task without necessarily joining every task it
    /// spawned (e.g. tonic's detached per-connection tasks). Mirrors `poll_service_state_until`'s
    /// shape: the explicit `.await` is required, not merely harmless — on a current-thread runtime, a
    /// synchronous `std::thread::yield_now()`-only loop never returns control to the executor, so a
    /// still-live task holding its own claim clone would never be polled to notice its peer is gone and
    /// drop it.
    async fn poll_claim_released(db: &Database) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if !db.is_serving() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the serving claim never released (a lingering task still holds a clone)"
            );
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// Build a `WireIndexDdlRequest` JSON body for the admin `POST`/`DELETE /indexes` wrappers.
    fn ddl_request_body(label: &str, property: &str) -> String {
        to_json(&WireIndexDdlRequest {
            label: label.to_owned(),
            property: property.to_owned(),
            format_version: WIRE_VERSION,
        })
        .expect("encode index DDL request")
    }

    /// Send `method` `raw_body` to `/indexes` in-process and return the response's status + raw bytes.
    async fn indexes_request(
        app: axum::Router,
        method: &str,
        raw_body: String,
    ) -> (StatusCode, Vec<u8>) {
        let request = HttpRequest::builder()
            .header("host", "localhost")
            .method(method)
            .uri("/indexes")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(raw_body))
            .expect("build /indexes request");
        let response = app.oneshot(request).await.expect("router responds");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect /indexes body");
        (status, bytes.to_vec())
    }

    /// `POST /indexes {label, property}`.
    async fn post_indexes(app: axum::Router, label: &str, property: &str) -> (StatusCode, Vec<u8>) {
        indexes_request(app, "POST", ddl_request_body(label, property)).await
    }

    /// `DELETE /indexes {label, property}`.
    async fn delete_indexes(
        app: axum::Router,
        label: &str,
        property: &str,
    ) -> (StatusCode, Vec<u8>) {
        indexes_request(app, "DELETE", ddl_request_body(label, property)).await
    }

    /// `GET /index-jobs/{raw_id}` (a raw segment, so a malformed id can be exercised too).
    async fn get_index_job_raw(app: axum::Router, raw_id: &str) -> (StatusCode, Vec<u8>) {
        let request = HttpRequest::builder()
            .header("host", "localhost")
            .method("GET")
            .uri(format!("/index-jobs/{raw_id}"))
            .body(Body::empty())
            .expect("build /index-jobs request");
        let response = app.oneshot(request).await.expect("router responds");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect /index-jobs body");
        (status, bytes.to_vec())
    }

    /// `GET /index-jobs/{id}`.
    async fn get_index_job(app: axum::Router, id: u32) -> (StatusCode, Vec<u8>) {
        get_index_job_raw(app, &id.to_string()).await
    }

    /// Decode a `GET /index-jobs/{id}` `200` body as a `WireIndexJob`, panicking with the raw bytes on
    /// failure.
    fn decode_job(bytes: &[u8]) -> WireIndexJob {
        decode_index_job(bytes).unwrap_or_else(|e| {
            panic!(
                "expected a decodable WireIndexJob, got error {e:?} for body {:?}",
                String::from_utf8_lossy(bytes)
            )
        })
    }

    /// `GET` a URI-less admin route (`/indexes` or `/schema`) and return status + raw body.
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

    /// Decode a `GET /indexes` `200` body as a `WireIndexList`.
    fn decode_list(bytes: &[u8]) -> WireIndexList {
        decode_index_list(bytes).unwrap_or_else(|e| {
            panic!(
                "expected a decodable WireIndexList, got error {e:?} for body {:?}",
                String::from_utf8_lossy(bytes)
            )
        })
    }

    /// Decode a `GET /schema` `200` body as a `WireSchemaResponse`.
    fn decode_schema(bytes: &[u8]) -> WireSchemaResponse {
        decode_schema_response(bytes).unwrap_or_else(|e| {
            panic!(
                "expected a decodable WireSchemaResponse, got error {e:?} for body {:?}",
                String::from_utf8_lossy(bytes)
            )
        })
    }

    /// Extract the `Ddl{job_id, state}` fields from a `202`/`Ddl` admin DDL response body.
    fn decode_ddl(bytes: &[u8]) -> (u32, u32, u32, WireIndexJobState) {
        match decode_response(bytes).body {
            WireResponseBody::Ddl {
                job_id,
                index_id,
                generation,
                state,
            } => (job_id, index_id, generation, state),
            other => panic!("expected a Ddl response body, got {other:?}"),
        }
    }

    /// Poll `GET /index-jobs/{id}` (nudging the shared scheduler) until the job reaches `want` or a
    /// bounded deadline elapses — used for the scheduler-driven Online/Removed/Failed transitions.
    async fn poll_job_until(
        app: &axum::Router,
        db: &Database,
        id: u32,
        want: WireIndexJobState,
    ) -> WireIndexJob {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            db.wake();
            let (status, bytes) = get_index_job(app.clone(), id).await;
            if status == StatusCode::OK {
                let job = decode_job(&bytes);
                if job.state == want {
                    return job;
                }
            }
            assert!(
                Instant::now() < deadline,
                "job {id} never reached {want:?} (last status {status})"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// Decode a response body as a `WireResponse`, panicking with the raw bytes on failure (helpful
    /// diagnostics for a test that expected `200`).
    fn decode_response(bytes: &[u8]) -> WireResponse {
        grax_wire::decode_response(bytes).unwrap_or_else(|e| {
            panic!(
                "expected a decodable WireResponse, got error {e:?} for body {:?}",
                String::from_utf8_lossy(bytes)
            )
        })
    }

    /// Slice 17b: request and response versions are validated in both directions, and every server
    /// response is stamped with the current version.
    #[tokio::test]
    async fn wire_format_version() {
        let path = tmp_path("wire-format-version");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let supported = wire_request(
            "RETURN 1 AS value",
            BTreeMap::new(),
            WireExecutionMode::Read,
        );
        let (supported_status, supported_body) = post_query(app.clone(), &supported).await;
        assert_eq!(supported_status, StatusCode::OK);
        let supported_response = decode_response(&supported_body);
        assert_eq!(supported_response.format_version, WireVersion::CURRENT);

        for version in [WireVersion::CURRENT.0 - 1, WireVersion::CURRENT.0 + 1] {
            let unsupported = format!(
                r#"{{"statement":"RETURN 1","params":{{"p":{{"$grax":"unknown","v":0}}}},"mode":"read","framing":"json","format_version":{}}}"#,
                version
            );
            let (unsupported_status, unsupported_body) = post_raw(app.clone(), unsupported).await;
            assert_eq!(
                WireError::UnsupportedVersion.code(),
                ErrorCode::UnsupportedVersion
            );
            assert_eq!(
                unsupported_status,
                http_status_for(ErrorCode::UnsupportedVersion)
            );
            assert_eq!(unsupported_status, StatusCode::BAD_REQUEST);
            let unsupported_error = decode_error(&unsupported_body);
            assert_eq!(unsupported_error.format_version, WireVersion::CURRENT);
            assert_eq!(
                unsupported_error.message,
                ErrorCode::UnsupportedVersion.public_message()
            );
        }

        let (health_status, health_body) = get_health(app).await;
        assert_eq!(health_status, StatusCode::OK);
        let health: WireHealthResponse =
            from_json(std::str::from_utf8(&health_body).expect("health is UTF-8"))
                .expect("health response decodes");
        assert_eq!(health.format_version, WireVersion::CURRENT);

        drop(svc);
    }

    /// Slice 17b: each request/response byte-limit branch has its pinned typed code and HTTP status.
    #[tokio::test]
    async fn wire_format_size_limits() {
        const MAX_BATCH_BYTES: usize = 128;
        const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;

        let path = tmp_path("wire-format-size-limits");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let config = ServerConfig {
            max_batch_bytes: MAX_BATCH_BYTES,
            ..ServerConfig::default()
        };
        let svc = ExecutionService::start(db.clone(), config).expect("start service");
        let app = router(svc.clone(), 2_000_000);

        // Request-size wins even though the advertised version is also unsupported.
        for version in [WireVersion::CURRENT.0 - 1, WireVersion::CURRENT.0 + 1] {
            let oversized_body = format!(
                r#"{{"format_version":{},"padding":"{}"}}"#,
                version,
                "x".repeat(MAX_REQUEST_BYTES)
            );
            assert!(oversized_body.len() > MAX_REQUEST_BYTES);
            let (status, body) = post_raw(app.clone(), oversized_body).await;
            assert_eq!(status, http_status_for(ErrorCode::RequestTooLarge));
            assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
            let error = decode_error(&body);
            assert_eq!(error.message, ErrorCode::RequestTooLarge.public_message());
        }

        // S4 (U-26): every over-limit body carries a valid v2 handle, so decode precedence (handle
        // before params) no longer masks the limit. The sanitized 400 cannot tell the branches apart,
        // so each body is also run through the same public `decode_request` the handler applies to
        // the collected bytes before anything else.
        let handle_less_too_deep = format!(
            r#"{{"statement":"RETURN $p","params":{{"p":{}0{}}},"mode":"read","framing":"json","format_version":{}}}"#,
            "[".repeat(MAX_NESTING_DEPTH + 1),
            "]".repeat(MAX_NESTING_DEPTH + 1),
            WIRE_VERSION.0
        );
        assert_eq!(
            grax_wire::decode_request(handle_less_too_deep.as_bytes()),
            Err(WireError::InvalidQueryHandle),
            "without a handle the depth limit is never reached"
        );
        assert_eq!(
            WireError::InvalidQueryHandle.code(),
            ErrorCode::InvalidArgument
        );

        let nested = |depth: usize| format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
        assert!(grax_wire::decode_request(
            limit_body(&next_query_handle(), &nested(MAX_NESTING_DEPTH)).as_bytes()
        )
        .is_ok());
        let too_deep = limit_body(&next_query_handle(), &nested(MAX_NESTING_DEPTH + 1));
        assert_eq!(
            grax_wire::decode_request(too_deep.as_bytes()),
            Err(WireError::NestingTooDeep)
        );
        let (status, body) = post_raw(app.clone(), too_deep).await;
        assert_eq!(WireError::NestingTooDeep.code(), ErrorCode::InvalidArgument);
        assert_eq!(status, http_status_for(ErrorCode::InvalidArgument));
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            decode_error(&body).message,
            ErrorCode::InvalidArgument.public_message()
        );

        // The raw span includes the quotes, so `MAX_VALUE_BYTES - 2` characters is exactly at the cap.
        let string_param = |len: usize| format!("\"{}\"", "x".repeat(len));
        assert!(grax_wire::decode_request(
            limit_body(&next_query_handle(), &string_param(MAX_VALUE_BYTES - 2)).as_bytes()
        )
        .is_ok());
        let oversized_value = limit_body(&next_query_handle(), &string_param(MAX_VALUE_BYTES + 1));
        assert!(oversized_value.len() < MAX_REQUEST_BYTES);
        assert_eq!(
            grax_wire::decode_request(oversized_value.as_bytes()),
            Err(WireError::ValueTooLarge)
        );
        let (status, body) = post_raw(app.clone(), oversized_value).await;
        assert_eq!(WireError::ValueTooLarge.code(), ErrorCode::InvalidArgument);
        assert_eq!(status, http_status_for(ErrorCode::InvalidArgument));
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            decode_error(&body).message,
            ErrorCode::InvalidArgument.public_message()
        );

        // Control: the same template with an in-limit value is admitted and executed.
        let control_handle = next_query_handle();
        let (status, body) = post_raw(app.clone(), limit_body(&control_handle, "[[0]]")).await;
        assert_eq!(status, StatusCode::OK);
        let control = decode_response(&body);
        assert_eq!(control.handle, Some(control_handle));
        match control.body {
            WireResponseBody::Rows { rows, .. } => assert_eq!(
                rows,
                vec![vec![WireCell::List(vec![WireCell::List(vec![
                    WireCell::Int(0)
                ])])]]
            ),
            other => panic!("control must execute and return rows, got {other:?}"),
        }

        let mut params = BTreeMap::new();
        params.insert("p".to_owned(), WireCell::Str("x".repeat(512)));
        let response_too_large =
            wire_request("RETURN $p AS value", params, WireExecutionMode::Read);
        let (status, body) = post_query(app, &response_too_large).await;
        assert_eq!(
            WireError::ResponseBufferOverflow.code(),
            ErrorCode::ResponseBufferOverflow
        );
        assert_eq!(status, http_status_for(ErrorCode::ResponseBufferOverflow));
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            decode_error(&body).message,
            ErrorCode::ResponseBufferOverflow.public_message()
        );

        // The producer holds its database share until just before it returns its permit.
        assert!(
            wait_until(|| svc.active_reads() == 0),
            "the abandoned read ends its producer"
        );
        drop(svc);
    }

    /// S4 (U-26): a raw `/query` body that differs from its siblings only in `query_handle` and the
    /// JSON text of parameter `p`.
    fn limit_body(handle: &grax_wire::WireQueryHandle, param: &str) -> String {
        format!(
            r#"{{"query_handle":"{}","statement":"RETURN $p AS value","params":{{"p":{param}}},"mode":"read","framing":"json","format_version":{}}}"#,
            handle.as_str(),
            WIRE_VERSION.0
        )
    }

    /// Decode a response body as a `WireErrorResponse`, panicking with the raw bytes on failure.
    fn decode_error(bytes: &[u8]) -> WireErrorResponse {
        from_json(std::str::from_utf8(bytes).expect("valid utf8")).unwrap_or_else(|e| {
            panic!(
                "expected a decodable WireErrorResponse, got error {e:?} for body {:?}",
                String::from_utf8_lossy(bytes)
            )
        })
    }

    /// S3a-c Story 15: decode an admitted-failure response body as a `WireTerminalEnvelope` (never
    /// the pre-admission `WireErrorResponse` shape [`decode_error`] above expects), panicking with
    /// the raw bytes on failure.
    fn decode_terminal_envelope(bytes: &[u8]) -> WireTerminalEnvelope {
        from_json(std::str::from_utf8(bytes).expect("valid utf8")).unwrap_or_else(|e| {
            panic!(
                "expected a decodable WireTerminalEnvelope, got error {e:?} for body {:?}",
                String::from_utf8_lossy(bytes)
            )
        })
    }

    /// The `WireErrorCode` of an admitted-failure `WireTerminalEnvelope`'s `Error` body, panicking
    /// if the body isn't that variant.
    fn decode_terminal_error_code(bytes: &[u8]) -> WireErrorCode {
        match decode_terminal_envelope(bytes).body {
            WireTerminalBody::Error { code, .. } => code,
            other => panic!("expected an Error terminal body, got {other:?}"),
        }
    }

    fn wire_plan_tree_is_profiled(node: &WirePlanNode) -> bool {
        node.profile.is_some() && node.children.iter().all(wire_plan_tree_is_profiled)
    }

    struct MatrixResolver;

    impl EntityNameResolver for MatrixResolver {
        fn label(&self, id: LabelId) -> Result<&str, WireError> {
            match id {
                LabelId(7) => Ok("Person"),
                _ => Err(WireError::UnresolvedName {
                    kind: "label",
                    id: id.get(),
                }),
            }
        }

        fn reltype(&self, id: RelTypeId) -> Result<&str, WireError> {
            match id {
                RelTypeId(8) => Ok("KNOWS"),
                _ => Err(WireError::UnresolvedName {
                    kind: "relationship type",
                    id: id.get(),
                }),
            }
        }

        fn propkey(&self, id: PropKeyId) -> Result<&str, WireError> {
            match id {
                PropKeyId(9) => Ok("name"),
                PropKeyId(10) => Ok("since"),
                _ => Err(WireError::UnresolvedName {
                    kind: "property key",
                    id: id.get(),
                }),
            }
        }
    }

    fn matrix_cells() -> ResultCell {
        let db = DatabaseId(0x1234);
        let mut node_props = PropMap::new();
        node_props.insert(PropKeyId(9), Value::Str("Ada".to_owned()));
        let node = NodeSnapshot {
            db,
            id: NodeId(42),
            labels: vec![LabelId(7)],
            props: node_props,
        };
        let mut edge_props = PropMap::new();
        edge_props.insert(PropKeyId(10), Value::Int(2026));
        let edge = EdgeSnapshot {
            db,
            id: EdgeId(5),
            ty: RelTypeId(8),
            src: NodeId(42),
            dst: NodeId(43),
            props: edge_props,
        };
        let path = PathSnapshot {
            db,
            nodes: vec![NodeId(42), NodeId(43)],
            edges: vec![EdgeId(5)],
        };
        ResultCell::List(vec![
            ResultCell::Value(Value::Null),
            ResultCell::Value(Value::Bool(true)),
            ResultCell::Value(Value::Int(7)),
            ResultCell::Value(Value::Float(1.5)),
            ResultCell::Value(Value::Str("plain".to_owned())),
            ResultCell::Value(Value::Bytes(vec![0, 1, 2, 255])),
            ResultCell::Node(node.clone()),
            ResultCell::Edge(edge),
            ResultCell::Path(path),
            ResultCell::List(vec![ResultCell::Node(node)]),
        ])
    }

    /// Slice 17a's exact ResultCell matrix, including an entity nested inside `collect(node)`.
    #[test]
    fn resultcell_json() {
        let wire = convert_value(&matrix_cells(), &MatrixResolver).expect("all names resolve");
        let expected = r#"[null,true,7,1.5,"plain",{"$grax":"bytes","v":"AAEC/w=="},{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"42","labels":["Person"],"props":{"name":"Ada"}}},{"$grax":"edge","v":{"db":"00000000000000000000000000001234","id":"5","type":"KNOWS","src":"42","dst":"43","props":{"since":2026}}},{"$grax":"path","v":{"db":"00000000000000000000000000001234","nodes":["42","43"],"edges":["5"]}},[{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"42","labels":["Person"],"props":{"name":"Ada"}}}]]"#;
        assert_eq!(to_json(&wire).unwrap(), expected);
        assert_eq!(from_json::<WireCell>(expected).unwrap(), wire);

        assert_eq!(
            convert_value(
                &ResultCell::Node(NodeSnapshot {
                    db: DatabaseId(1),
                    id: NodeId(1),
                    labels: vec![LabelId(999)],
                    props: PropMap::new(),
                }),
                &MatrixResolver,
            )
            .unwrap_err(),
            WireError::UnresolvedName {
                kind: "label",
                id: 999,
            }
        );
    }

    /// Every frozen tag has an exact spelling and strict malformed inputs retain typed rejections.
    #[test]
    fn wire_format_roundtrip() {
        let node = convert_value(
            &match matrix_cells() {
                ResultCell::List(mut cells) => cells.remove(6),
                _ => unreachable!(),
            },
            &MatrixResolver,
        )
        .unwrap();
        let edge = convert_value(
            &match matrix_cells() {
                ResultCell::List(mut cells) => cells.remove(7),
                _ => unreachable!(),
            },
            &MatrixResolver,
        )
        .unwrap();
        let path = convert_value(
            &match matrix_cells() {
                ResultCell::List(mut cells) => cells.remove(8),
                _ => unreachable!(),
            },
            &MatrixResolver,
        )
        .unwrap();
        let mut escaped = BTreeMap::new();
        escaped.insert("$grax-user".to_owned(), WireCell::Str("literal".to_owned()));

        let cases = vec![
            (
                WireCell::Int(9_007_199_254_740_992),
                r#"{"$grax":"int","v":"9007199254740992"}"#,
            ),
            (
                WireCell::Str("9007199254740992".to_owned()),
                r#""9007199254740992""#,
            ),
            (WireCell::Float(0.0), "0.0"),
            (WireCell::Float(-0.0), r#"{"$grax":"f64","v":"-0"}"#),
            (WireCell::Float(f64::NAN), r#"{"$grax":"f64","v":"nan"}"#),
            (
                WireCell::Float(f64::INFINITY),
                r#"{"$grax":"f64","v":"inf"}"#,
            ),
            (
                WireCell::Float(f64::NEG_INFINITY),
                r#"{"$grax":"f64","v":"-inf"}"#,
            ),
            (
                WireCell::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
                r#"{"$grax":"bytes","v":"3q2+7w=="}"#,
            ),
            (
                node,
                r#"{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"42","labels":["Person"],"props":{"name":"Ada"}}}"#,
            ),
            (
                edge,
                r#"{"$grax":"edge","v":{"db":"00000000000000000000000000001234","id":"5","type":"KNOWS","src":"42","dst":"43","props":{"since":2026}}}"#,
            ),
            (
                path,
                r#"{"$grax":"path","v":{"db":"00000000000000000000000000001234","nodes":["42","43"],"edges":["5"]}}"#,
            ),
            (
                WireCell::Map(escaped),
                r#"{"$grax":"map","v":{"$grax-user":"literal"}}"#,
            ),
        ];

        for (value, exact) in cases {
            assert_eq!(to_json(&value).unwrap(), exact);
            assert_eq!(from_json::<WireCell>(exact).unwrap(), value);
        }
        assert_ne!(
            from_json::<WireCell>(r#"{"$grax":"int","v":"9007199254740992"}"#).unwrap(),
            from_json::<WireCell>(r#""9007199254740992""#).unwrap()
        );
        let positive = from_json::<WireCell>("0.0").unwrap();
        let negative = from_json::<WireCell>(r#"{"$grax":"f64","v":"-0"}"#).unwrap();
        assert_ne!(positive, negative);

        let rejections = [
            (
                r#"{"$grax":"mystery","v":1}"#.to_owned(),
                WireError::UnknownTag,
            ),
            (
                r#"{"$grax":"int","v":"9007199254740992","x":0}"#.to_owned(),
                WireError::InvalidEnvelope,
            ),
            (r#"{"$grax":"int"}"#.to_owned(), WireError::InvalidEnvelope),
            (
                r#"{"$grax":"int","$grax":"int","v":"9007199254740992"}"#.to_owned(),
                WireError::DuplicateKey,
            ),
            (
                r#"{"$grax":"bytes","v":"AQI"}"#.to_owned(),
                WireError::NonCanonicalBase64,
            ),
            (
                r#"{"$grax":"int","v":"09007199254740992"}"#.to_owned(),
                WireError::InvalidTaggedInt,
            ),
            (
                r#"{"$grax":"int","v":"7"}"#.to_owned(),
                WireError::InvalidTaggedInt,
            ),
            (
                r#"{"$grax-user":1}"#.to_owned(),
                WireError::MapEscapeRequired,
            ),
        ];
        for (json, expected) in rejections {
            assert_eq!(
                from_json::<WireCell>(&json).unwrap_err(),
                expected,
                "{json}"
            );
        }

        let too_deep = format!(
            "{}0{}",
            "[".repeat(MAX_NESTING_DEPTH + 1),
            "]".repeat(MAX_NESTING_DEPTH + 1)
        );
        assert_eq!(
            from_json::<WireCell>(&too_deep).unwrap_err(),
            WireError::NestingTooDeep
        );
        let mut too_deep_cell = WireCell::Int(0);
        for _ in 0..=MAX_NESTING_DEPTH {
            too_deep_cell = WireCell::List(vec![too_deep_cell]);
        }
        assert_eq!(
            to_json(&too_deep_cell).unwrap_err(),
            WireError::NestingTooDeep
        );

        let oversized = format!("\"{}\"", "x".repeat(MAX_VALUE_BYTES + 1));
        assert_eq!(
            from_json::<WireCell>(&oversized).unwrap_err(),
            WireError::ValueTooLarge
        );
        assert_eq!(
            to_json(&WireCell::Str("x".repeat(MAX_VALUE_BYTES + 1))).unwrap_err(),
            WireError::ValueTooLarge
        );
    }

    /// Resolver tables are populated from the live request transaction and then used by every HTTP
    /// entity-result path after the owned rows cross onto the async serialization thread.
    #[tokio::test]
    async fn entity_result_names_cross_http_paths_as_owned_data() {
        let path = tmp_path("entity-wire-paths");
        let _guard = TempPath(path.clone());
        let limits = WriteLimits {
            max_open_read_txns: 1,
            ..WriteLimits::default()
        };
        let db =
            TemporaryDatabase::create(&path, |path| Database::create_with_limits(path, limits))
                .expect("create one-snapshot database");
        // Stop+join the background index scheduler: at `max_open_read_txns = 1` its periodic catalog-scan
        // tick opens its own counted read snapshot through the single slot this test measures (the exact
        // `open_read_txn_count() == 0` assertion below) and would otherwise race it under load
        // (durability.md §5; 21c-S18 bound #4). This test does no index/DDL work.
        db.begin_shutdown();
        db.join().unwrap();
        seed(&db);
        let db_hex = format!("{:032x}", db.database_id().0);
        let config = ServerConfig {
            max_read_concurrency: 1,
            ..ServerConfig::default()
        };
        let svc = ExecutionService::start(db.clone(), config).expect("start at the snapshot cap");
        let app = router(svc.clone(), 1_000_000);

        let read = wire_request(
            "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r",
            BTreeMap::new(),
            WireExecutionMode::Read,
        );
        let (status, bytes) = post_query(app.clone(), &read).await;
        assert_eq!(status, StatusCode::OK);
        let read_handle = read.query_handle.as_str().to_owned();
        let expected_read = format!(
            r#"{{"format_version":{version},"handle":"{read_handle}","effective_deadline":{{"timeout_ms":30000,"clamped":false}},"body":{{"kind":"rows","columns":["a","r"],"rows":[[{{"$grax":"node","v":{{"db":"{db_hex}","id":"0","labels":["Person"],"props":{{"age":36,"name":"Ada"}}}}}},{{"$grax":"edge","v":{{"db":"{db_hex}","id":"0","type":"KNOWS","src":"0","dst":"1","props":{{}}}}}}]],"stats":{{"rows_returned":1}}}}}}"#,
            version = WIRE_VERSION.0
        );
        assert_eq!(std::str::from_utf8(&bytes).unwrap(), expected_read);

        let ndjson = WireRequest {
            query_handle: next_query_handle(),
            framing: WireFramingPreference::Ndjson,
            ..read
        };
        let ndjson_handle = ndjson.query_handle.as_str().to_owned();
        let (status, bytes) = post_query(app.clone(), &ndjson).await;
        assert_eq!(status, StatusCode::OK);
        let expected_ndjson = format!(
            concat!(
                r#"{{"kind":"header","format_version":{version},"columns":["a","r"]}}"#,
                "\n",
                r#"{{"kind":"row","values":[{{"$grax":"node","v":{{"db":"{db_hex}","id":"0","labels":["Person"],"props":{{"age":36,"name":"Ada"}}}}}},{{"$grax":"edge","v":{{"db":"{db_hex}","id":"0","type":"KNOWS","src":"0","dst":"1","props":{{}}}}}}]}}"#,
                "\n",
                r#"{{"kind":"terminal","format_version":{version},"handle":"{ndjson_handle}","effective_deadline":{{"timeout_ms":30000,"clamped":false}},"body":{{"kind":"clean","stats":{{"rows_returned":1}}}}}}"#,
                "\n"
            ),
            db_hex = db_hex,
            version = WIRE_VERSION.0,
            ndjson_handle = ndjson_handle,
        );
        assert_eq!(std::str::from_utf8(&bytes).unwrap(), expected_ndjson);

        let write = wire_request(
            "CREATE (n:Person {name: 'Zed', age: 7}) RETURN n",
            BTreeMap::new(),
            WireExecutionMode::Auto,
        );
        let (status, bytes) = post_query(app, &write).await;
        assert_eq!(status, StatusCode::OK);
        let write_handle = write.query_handle.as_str().to_owned();
        let expected_write = format!(
            r#"{{"format_version":{version},"handle":"{write_handle}","effective_deadline":{{"timeout_ms":30000,"clamped":false}},"body":{{"kind":"write","columns":["n"],"rows":[[{{"$grax":"node","v":{{"db":"{db_hex}","id":"3","labels":["Person"],"props":{{"age":7,"name":"Zed"}}}}}}]],"stats":{{"rows_returned":1}}}}}}"#,
            version = WIRE_VERSION.0
        );
        assert_eq!(std::str::from_utf8(&bytes).unwrap(), expected_write);
        assert_eq!(
            db.storage().open_read_txn_count(),
            0,
            "serialization must not retain or open a read snapshot"
        );

        drop(svc);
    }

    /// A deadline above the policy maximum is reported consistently by every successful HTTP read
    /// carrier: buffered JSON, an empty NDJSON read completed while priming, and a streamed NDJSON
    /// read completed by the body.
    #[tokio::test]
    async fn clamped_deadline_metadata_crosses_buffered_and_both_ndjson_clean_paths() {
        let path = tmp_path("http-clamped-clean-deadlines");
        let _guard = TempPath(path.clone());
        let db = TemporaryDatabase::create(&path, |path| Database::create(path))
            .expect("create database");
        seed(&db);
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);
        let expected = Some(grax_wire::WireEffectiveDeadline {
            timeout_ms: 300_000,
            clamped: true,
        });

        let buffered = WireRequest {
            requested_deadline: Some(grax_wire::WireRequestedDeadline {
                timeout_ms: 300_001,
            }),
            ..wire_request(
                "MATCH (p:Person) RETURN p.name AS name",
                BTreeMap::new(),
                WireExecutionMode::Read,
            )
        };
        let (status, bytes) = post_query(app.clone(), &buffered).await;
        assert_eq!(status, StatusCode::OK, "buffered read succeeds");
        assert_eq!(
            decode_response(&bytes).effective_deadline,
            expected,
            "buffered Rows reports the clamped policy"
        );

        let empty_ndjson = WireRequest {
            requested_deadline: Some(grax_wire::WireRequestedDeadline {
                timeout_ms: 300_001,
            }),
            framing: WireFramingPreference::Ndjson,
            ..wire_request(
                "MATCH (p:NoSuchLabel) RETURN p.name AS name",
                BTreeMap::new(),
                WireExecutionMode::Read,
            )
        };
        let (status, bytes) = post_query(app.clone(), &empty_ndjson).await;
        assert_eq!(status, StatusCode::OK, "empty NDJSON read succeeds");
        let empty_terminal = match from_json::<WireNdjsonRecord>(
            std::str::from_utf8(&bytes)
                .expect("NDJSON is UTF-8")
                .lines()
                .last()
                .expect("header plus primed terminal"),
        )
        .expect("decode primed terminal")
        {
            WireNdjsonRecord::Terminal(envelope) => envelope,
            record => panic!("expected primed terminal, got {record:?}"),
        };
        assert_eq!(
            empty_terminal.effective_deadline, expected,
            "primed-empty Clean reports the clamped policy"
        );
        assert!(matches!(
            empty_terminal.body,
            WireTerminalBody::Clean { .. }
        ));

        let streamed_ndjson = WireRequest {
            requested_deadline: Some(grax_wire::WireRequestedDeadline {
                timeout_ms: 300_001,
            }),
            framing: WireFramingPreference::Ndjson,
            ..wire_request(
                "MATCH (p:Person) RETURN p.name AS name",
                BTreeMap::new(),
                WireExecutionMode::Read,
            )
        };
        let (status, bytes) = post_query(app, &streamed_ndjson).await;
        assert_eq!(status, StatusCode::OK, "streamed NDJSON read succeeds");
        let streamed_terminal = match from_json::<WireNdjsonRecord>(
            std::str::from_utf8(&bytes)
                .expect("NDJSON is UTF-8")
                .lines()
                .last()
                .expect("header, rows, and streamed terminal"),
        )
        .expect("decode streamed terminal")
        {
            WireNdjsonRecord::Terminal(envelope) => envelope,
            record => panic!("expected streamed terminal, got {record:?}"),
        };
        assert_eq!(
            streamed_terminal.effective_deadline, expected,
            "streamed Clean reports the clamped policy"
        );
        assert!(matches!(
            streamed_terminal.body,
            WireTerminalBody::Clean { .. }
        ));

        drop(svc);
    }

    /// With the read registry already occupied by the producer snapshot, priming an entity-valued
    /// stream still succeeds: name resolution consumes that snapshot's catalog, not a second lease.
    #[tokio::test]
    async fn entity_stream_name_resolution_opens_no_extra_snapshot_at_max_concurrency() {
        const ROW_COUNT: u64 = 2049;

        let path = tmp_path("entity-wire-one-snapshot");
        let _guard = TempPath(path.clone());
        let limits = WriteLimits {
            max_open_read_txns: 1,
            ..WriteLimits::default()
        };
        let db =
            TemporaryDatabase::create(&path, |path| Database::create_with_limits(path, limits))
                .expect("create one-snapshot database");
        // Stop+join the background index scheduler: at `max_open_read_txns = 1` its periodic catalog-scan
        // tick competes for the single read slot this test's producer snapshot must hold (and whose count
        // it asserts exactly), racing it under load (durability.md §5; 21c-S18 bound #4). No index/DDL here.
        db.begin_shutdown();
        db.join().unwrap();
        seed_many(&db, ROW_COUNT);
        let config = ServerConfig {
            max_read_concurrency: 1,
            max_inflight_reads: 1,
            batch_channel_capacity: 1,
            ..ServerConfig::default()
        };
        let svc = ExecutionService::start(db.clone(), config).expect("start at the snapshot cap");
        let app = router(svc.clone(), 1_000_000);
        let request = WireRequest {
            framing: WireFramingPreference::Ndjson,
            ..wire_request(
                "MATCH (p:Person) RETURN p",
                BTreeMap::new(),
                WireExecutionMode::Read,
            )
        };

        let response = post_query_response(app, &request).await;
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "priming resolved the first entity batch while the sole producer snapshot was live"
        );
        assert_eq!(
            db.storage().open_read_txn_count(),
            1,
            "the backpressured producer still holds exactly the one allowed snapshot"
        );
        drop(response);
        // Wait for the permit, not the snapshot count: the detached producer drops its database share
        // after its snapshot and before its permit, and the checked cleanup needs that share gone.
        assert!(
            wait_until(|| svc.active_reads() == 0),
            "dropping the stream ends the producer"
        );
        assert_eq!(
            db.storage().open_read_txn_count(),
            0,
            "dropping the stream releases the sole producer snapshot"
        );

        drop(svc);
    }

    /// Slice 15a's compile-time seam: the streaming body may own a batch across async body polls only
    /// because `RowBatch` is an owned, borrow-free `Send + 'static` carrier.
    #[test]
    fn rowbatch_send_static_seam() {
        const _: fn() = || {
            fn assert_send_static<T: Send + 'static>() {}
            assert_send_static::<RowBatch>();
        };
    }

    /// Drain a handle to its terminal `Done`, counting rows.
    async fn drain(handle: &mut grax_server::ServerReadHandle) -> usize {
        let mut n = 0;
        while let Some(batch) = handle.next_batch().await.expect("clean drain") {
            n += batch.into_rows().len();
        }
        n
    }

    // -------------------------------------------------------------------------------------------------
    // 1. End-to-end: a read streams through the service, then the permit + snapshot are reclaimed.
    // -------------------------------------------------------------------------------------------------

    #[tokio::test]
    async fn service_execute_read_streams_rows_then_reclaims_capacity() {
        let path = tmp_path("e2e");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        // Stop+join the background index scheduler before any read-count baseline: its periodic
        // catalog-scan tick opens its own counted read snapshot, racing the exact `open_read_txn_count()`
        // assertions below under load (durability.md §5; 21c-S18 bound #4). No index/DDL work here.
        db.begin_shutdown();
        db.join().unwrap();
        seed(&db);
        let baseline = db.storage().open_read_txn_count();

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        assert_eq!(svc.active_reads(), 0);
        assert_eq!(svc.read_queue_depth(), 0);

        let mut handle = svc
            .execute_read("MATCH (p:Person) RETURN p.age".into(), HashMap::new())
            .await
            .expect("read starts");
        assert_eq!(handle.columns(), ["p.age"]);
        assert_eq!(
            drain(&mut handle).await,
            3,
            "all three people stream through"
        );

        // Done implies reclaimed (BINDING #3): the permit and snapshot are already back.
        assert_eq!(svc.active_reads(), 0, "the permit is released after Done");
        assert_eq!(
            db.storage().open_read_txn_count(),
            baseline,
            "the snapshot lease is released after Done"
        );

        drop(svc);
    }

    // -------------------------------------------------------------------------------------------------
    // 2. Statement admission: non-reads / modifiers / parse errors rejected before any permit.
    // -------------------------------------------------------------------------------------------------

    #[tokio::test]
    async fn service_rejects_non_read_and_modifier_statements_before_the_permit() {
        let path = tmp_path("admission");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        // Stop+join the background index scheduler before any read-count baseline: its periodic
        // catalog-scan tick opens its own counted read snapshot, racing the exact `open_read_txn_count()`
        // assertions below under load (durability.md §5; 21c-S18 bound #4). No index/DDL work here.
        db.begin_shutdown();
        db.join().unwrap();
        seed(&db);
        let baseline = db.storage().open_read_txn_count();

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        // (src, predicate on the error variant, expected code)
        let write = svc
            .execute_read(
                "CREATE (:Person {name: 'X', age: 1})".into(),
                HashMap::new(),
            )
            .await
            .err()
            .expect("a write is rejected");
        assert!(
            matches!(write, ServerReadError::NotAReadStatement { .. }),
            "got {write:?}"
        );
        assert_eq!(write.code(), ErrorCode::InvalidQuery);

        let ddl = svc
            .execute_read("CREATE INDEX ON :Person(age)".into(), HashMap::new())
            .await
            .err()
            .expect("index DDL is rejected");
        assert!(
            matches!(ddl, ServerReadError::NotAReadStatement { .. }),
            "got {ddl:?}"
        );
        assert_eq!(ddl.code(), ErrorCode::DdlRequiresAutoCommit);

        for modifier in [
            "EXPLAIN MATCH (p:Person) RETURN p.age",
            "PROFILE MATCH (p:Person) RETURN p.age",
        ] {
            let err = svc
                .execute_read(modifier.into(), HashMap::new())
                .await
                .err()
                .unwrap_or_else(|| panic!("`{modifier}` is rejected"));
            assert!(
                matches!(err, ServerReadError::UnsupportedModifier),
                "got {err:?}"
            );
            assert_eq!(err.code(), ErrorCode::UnsupportedStatement);
        }

        let parse = svc
            .execute_read("MATCH (p:Person".into(), HashMap::new())
            .await
            .err()
            .expect("a parse error is rejected");
        assert!(matches!(parse, ServerReadError::Parse(_)), "got {parse:?}");

        // Every rejection opened no snapshot and left no permit held.
        assert_eq!(db.storage().open_read_txn_count(), baseline);
        assert_eq!(svc.active_reads(), 0);

        drop(svc);
    }

    // -------------------------------------------------------------------------------------------------
    // 3. Shared storage read cap: a server read contends with embedded readers for max_open_read_txns.
    // -------------------------------------------------------------------------------------------------

    #[tokio::test]
    async fn service_reads_share_the_storage_read_cap_with_embedded_readers() {
        mixed_readers_obey_shared_storage_cap().await;
    }

    /// 22a-s6: the exact `phase5_gate::mixed_embedded_and_server_readers_obey_storage_cap`
    /// acceptance name, over the same embedded/server storage-cap contention-and-recovery proof as
    /// `service_reads_share_the_storage_read_cap_with_embedded_readers`.
    #[tokio::test]
    async fn mixed_embedded_and_server_readers_obey_storage_cap() {
        mixed_readers_obey_shared_storage_cap().await;
    }

    async fn mixed_readers_obey_shared_storage_cap() {
        let path = tmp_path("shared-cap");
        let _guard = TempPath(path.clone());
        // A 1-read cap so a single embedded lease saturates the shared registry. `max_read_concurrency`
        // must stay within the read cap (config validation), so the service uses a 1-permit semaphore.
        let limits = WriteLimits {
            max_open_read_txns: 1,
            ..WriteLimits::default()
        };
        let db =
            TemporaryDatabase::create(&path, |path| Database::create_with_limits(path, limits))
                .expect("create db with a 1-read cap");
        // Stop+join the background index scheduler: at `max_open_read_txns = 1` its periodic catalog-scan
        // tick competes for the single read slot this test hands to an embedded lease (`begin_read` below
        // would spuriously hit `Busy`) and whose exact count it asserts (durability.md §5; 21c-S18 bound
        // #4). This test exercises the shared read cap, not index maintenance.
        db.begin_shutdown();
        db.join().unwrap();
        seed(&db);
        let config = ServerConfig {
            max_read_concurrency: 1,
            ..ServerConfig::default()
        };
        let svc =
            ExecutionService::start(db.clone(), config).expect("funded start within the read cap");

        // Hold the ONE registry slot with an embedded read lease.
        let embedded = db
            .begin_read()
            .expect("embedded lease takes the only read slot");
        assert_eq!(db.storage().open_read_txn_count(), 1);

        // The server read acquires its permit (free) but its post-permit begin_read hits the cap →
        // terminal StorageBusy (code Busy); the permit RETURNS, and the combined count never exceeds 1.
        let err = svc
            .execute_read("MATCH (p:Person) RETURN p.age".into(), HashMap::new())
            .await
            .err()
            .expect("the server read is refused while the registry is full");
        assert!(matches!(err, ServerReadError::StorageBusy), "got {err:?}");
        assert_eq!(err.code(), ErrorCode::Busy);
        assert_eq!(
            svc.active_reads(),
            0,
            "the permit returns after StorageBusy"
        );
        assert_eq!(
            db.storage().open_read_txn_count(),
            1,
            "the combined open-read count never exceeds the cap"
        );

        // Release the embedded lease → a subsequent server read now succeeds.
        drop(embedded);
        assert_eq!(db.storage().open_read_txn_count(), 0);
        let mut handle = svc
            .execute_read("MATCH (p:Person) RETURN p.age".into(), HashMap::new())
            .await
            .expect("the server read succeeds once a slot frees");
        assert_eq!(drain(&mut handle).await, 3);
        assert_eq!(db.storage().open_read_txn_count(), 0);

        drop(svc);
    }

    // -------------------------------------------------------------------------------------------------
    // 4. Bounded FIFO admission (Slice 10b): the total-inflight cap returns a typed AdmissionFull (Busy),
    //    and read_queue_depth is reported — via the public ExecutionService surface.
    // -------------------------------------------------------------------------------------------------

    #[tokio::test]
    async fn service_admission_limit_returns_busy_and_reports_queue_depth() {
        admission_limit_busy_and_recovers().await;
    }

    /// 22a-s2: the exact `phase5_gate::admission_limit_busy` acceptance name, over the same public
    /// `ExecutionService` admission-cap proof as
    /// `service_admission_limit_returns_busy_and_reports_queue_depth`.
    #[tokio::test]
    async fn admission_limit_busy() {
        admission_limit_busy_and_recovers().await;
    }

    async fn admission_limit_busy_and_recovers() {
        let path = tmp_path("admission");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);

        // `max_inflight_reads = 1` (the admission cap binds before the default execution cap). Funded: the
        // default 8 * 16 MiB Query floor validates against a default database.
        let config = ServerConfig {
            max_inflight_reads: 1,
            ..ServerConfig::default()
        };
        let svc =
            ExecutionService::start(db.clone(), config).expect("start within the admission cap");
        assert_eq!(svc.read_queue_depth(), 0);

        // One UNDRAINED handle holds the only inflight slot (its admission lease is unconsumed).
        let mut h1 = svc
            .execute_read("MATCH (p:Person) RETURN p.age".into(), HashMap::new())
            .await
            .expect("the first read admits");

        // A second read is refused — AdmissionFull (code Busy) — while h1 holds the inflight slot.
        let err = svc
            .execute_read("MATCH (p:Person) RETURN p.age".into(), HashMap::new())
            .await
            .err()
            .expect("the admission cap refuses the second read");
        assert!(matches!(err, ServerReadError::AdmissionFull), "got {err:?}");
        assert_eq!(err.code(), ErrorCode::Busy);
        // h1 is active/finished-undrained (holds the inflight slot), NOT queued → queue depth 0.
        assert_eq!(svc.read_queue_depth(), 0);

        // Draining h1 (terminal consumption) frees the inflight slot → a later read admits.
        assert_eq!(drain(&mut h1).await, 3);
        let mut h2 = svc
            .execute_read("MATCH (p:Person) RETURN p.age".into(), HashMap::new())
            .await
            .expect("capacity recovers after the first read's terminal is consumed");
        assert_eq!(drain(&mut h2).await, 3);

        drop(svc);
    }

    // -------------------------------------------------------------------------------------------------
    // 5. Slice 11b: the dedicated writer lane through the PUBLIC ExecutionService surface.
    // -------------------------------------------------------------------------------------------------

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

    /// A yielding busy-wait with a deadlock failsafe (the condition is the proof of progress; the deadline
    /// only turns a regression into a failure, not a hang).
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

    // ---- a write durably commits (reopen) and active_writes returns to 0 ----------------------------

    #[tokio::test]
    async fn service_execute_write_durably_commits_then_reclaims() {
        let path = tmp_path("write-commit");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let baseline = db.storage().node_count().unwrap();

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        assert_eq!(svc.active_writes(), 0);

        let outcome = svc
            .execute_write(
                "CREATE (:Person {name: 'Zed', age: 7})".into(),
                HashMap::new(),
            )
            .await
            .expect("the write commits");
        assert!(
            matches!(outcome, StatementOutcome::Write { .. }),
            "got {outcome:?}"
        );
        assert_eq!(
            db.storage().node_count().unwrap(),
            baseline + 1,
            "the CREATE is visible on a fresh snapshot"
        );
        assert_eq!(
            svc.active_writes(),
            0,
            "the writer is idle after the commit"
        );

        // A genuine reopen confirms durability: drop every facade clone (the service joins its writer
        // thread), then open the file afresh.
        drop(svc);
        drop(db);
        let reopened = TemporaryDatabase::create(&path, |path| Database::open(path))
            .expect("reopen the committed database");
        assert_eq!(
            reopened.storage().node_count().unwrap(),
            baseline + 1,
            "reopen shows the durably committed node"
        );
    }

    // ---- a write and a read run through the ONE service against the ONE shared database --------------

    #[tokio::test]
    async fn service_runs_a_write_then_a_read_against_the_one_shared_database() {
        let path = tmp_path("write-then-read");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db); // Ada, Grace, Alan

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        // The write lane adds a person...
        let outcome = svc
            .execute_write(
                "CREATE (:Person {name: 'Zed', age: 7})".into(),
                HashMap::new(),
            )
            .await
            .expect("the write commits through the service");
        assert!(matches!(outcome, StatementOutcome::Write { .. }));

        // ...and the read lane, against the SAME database, sees it.
        let mut handle = svc
            .execute_read("MATCH (p:Person) RETURN p.name".into(), HashMap::new())
            .await
            .expect("the read starts");
        assert_eq!(
            drain(&mut handle).await,
            4,
            "the read sees the seeded three plus the new write"
        );
        assert_eq!(svc.active_writes(), 0);
        assert_eq!(svc.active_reads(), 0);

        drop(svc);
    }

    // ---- classification: non-write / DDL / modifier / parse error rejected before any commit ---------

    #[tokio::test]
    async fn service_execute_write_classifies_before_any_commit() {
        let path = tmp_path("write-classify");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let baseline = db.storage().node_count().unwrap();

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        // A read submitted to the write surface → NotAWriteStatement { Read }, code InvalidQuery.
        let read = svc
            .execute_write("MATCH (p:Person) RETURN p.age".into(), HashMap::new())
            .await
            .expect_err("a read is rejected by the write surface");
        assert!(
            matches!(read, ServerWriteError::NotAWriteStatement { .. }),
            "got {read:?}"
        );
        assert_eq!(read.code(), ErrorCode::InvalidQuery);

        // Index DDL → NotAWriteStatement { Ddl }, code DdlRequiresAutoCommit (auto-commit-only; not the lane).
        let ddl = svc
            .execute_write("CREATE INDEX ON :Person(age)".into(), HashMap::new())
            .await
            .expect_err("index DDL is rejected");
        assert!(
            matches!(ddl, ServerWriteError::NotAWriteStatement { .. }),
            "got {ddl:?}"
        );
        assert_eq!(ddl.code(), ErrorCode::DdlRequiresAutoCommit);

        // EXPLAIN/PROFILE (of a write) → UnsupportedModifier, code UnsupportedStatement.
        for modifier in [
            "EXPLAIN CREATE (:Person {name: 'X', age: 1})",
            "PROFILE CREATE (:Person {name: 'Y', age: 2})",
        ] {
            let err = svc
                .execute_write(modifier.into(), HashMap::new())
                .await
                .expect_err(&format!("`{modifier}` is rejected"));
            assert!(
                matches!(err, ServerWriteError::UnsupportedModifier),
                "got {err:?}"
            );
            assert_eq!(err.code(), ErrorCode::UnsupportedStatement);
        }

        // A parse error → Parse.
        let parse = svc
            .execute_write("CREATE (:Person {name:".into(), HashMap::new())
            .await
            .expect_err("a parse error is rejected");
        assert!(matches!(parse, ServerWriteError::Parse(_)), "got {parse:?}");

        // Every rejection happened before any commit; nothing mutated and the writer stayed idle.
        assert_eq!(
            db.storage().node_count().unwrap(),
            baseline,
            "no rejection mutated the database"
        );
        assert_eq!(svc.active_writes(), 0);

        drop(svc);
    }

    // ---- dropping the submission future before the terminal cancels the job (no durable mutation) -----

    #[tokio::test]
    async fn dropping_the_write_submission_future_cancels_the_job() {
        let path = tmp_path("write-cancel-on-drop");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let baseline = db.storage().node_count().unwrap();

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        // Hold the shared write gate with an embedded write so the submitted write must QUEUE at
        // `begin_write_controlled` (a deterministic pause point, no test hook needed).
        let held = db.storage().begin_write().expect("hold the write gate");
        {
            let mut fut = Box::pin(svc.execute_write("CREATE (:Cancelled)".into(), HashMap::new()));
            assert!(
                poll_once(&mut fut).is_pending(),
                "the write is enqueued, awaiting its terminal"
            );
            assert!(
                wait_until(|| db.storage().write_waiter_count() >= 1),
                "the writer dequeued the job and queued it at the shared gate"
            );
            assert_eq!(
                svc.active_writes(),
                1,
                "the write is in flight (queued at the gate)"
            );
            // Dropping `fut` fires cancel-on-drop, cancelling the job's token.
        }

        // The cancelled queued gate waiter leaves the queue and the job finishes — without mutating.
        assert!(
            wait_until(|| db.storage().write_waiter_count() == 0),
            "the cancelled write left the gate queue"
        );
        assert!(
            wait_until(|| svc.active_writes() == 0),
            "the cancelled job finished"
        );

        drop(held);
        assert_eq!(
            db.storage().node_count().unwrap(),
            baseline,
            "the cancelled write mutated nothing, even after the gate frees"
        );
        // The lane stays usable: a fresh write commits.
        let outcome = svc
            .execute_write("CREATE (:AfterCancel)".into(), HashMap::new())
            .await
            .expect("the lane is usable after a cancelled submission");
        assert!(matches!(outcome, StatementOutcome::Write { .. }));
        assert_eq!(db.storage().node_count().unwrap(), baseline + 1);

        drop(svc);
    }

    // -------------------------------------------------------------------------------------------------
    // 6. Slice 13a: `ExecutionService::execute_query` — unified, wire-agnostic, parse-once dispatch.
    // -------------------------------------------------------------------------------------------------

    // ---- QueryMode::Auto routing: read / write / DDL / modifier ---------------------------------------

    #[tokio::test]
    async fn execute_query_auto_routes_a_read_statement_to_a_live_handle() {
        let path = tmp_path("query-auto-read");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        let outcome = svc
            .execute_query(
                QueryMode::Auto,
                "MATCH (p:Person) RETURN p.age".into(),
                HashMap::new(),
                None,
                &mut None,
            )
            .await
            .expect("a read statement is accepted under Auto");
        let mut handle = match outcome {
            QueryOutcome::Read(handle) => handle,
            QueryOutcome::Write(_) => panic!("a read statement must route to QueryOutcome::Read"),
        };
        assert_eq!(handle.columns(), ["p.age"]);
        assert_eq!(
            drain(&mut handle).await,
            3,
            "all three people stream through the Auto-routed read"
        );

        drop(svc);
    }

    #[tokio::test]
    async fn execute_query_auto_routes_a_write_statement_to_its_outcome() {
        let path = tmp_path("query-auto-write");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let baseline = db.storage().node_count().unwrap();

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        let outcome = svc
            .execute_query(
                QueryMode::Auto,
                "CREATE (:Person {name: 'Zed', age: 7})".into(),
                HashMap::new(),
                None,
                &mut None,
            )
            .await
            .expect("a write statement is accepted under Auto");
        assert!(
            matches!(outcome, QueryOutcome::Write(StatementOutcome::Write { .. })),
            "a write statement must route to QueryOutcome::Write"
        );
        assert_eq!(
            db.storage().node_count().unwrap(),
            baseline + 1,
            "the Auto-routed write durably commits"
        );

        drop(svc);
    }

    #[tokio::test]
    async fn execute_query_auto_executes_index_ddl() {
        // Slice 14c: index DDL is no longer rejected over the unified entry point — it routes through the
        // writer lane's bounded dispatch job and returns a committed `StatementOutcome::Ddl`. (Before 14c
        // this asserted `ServerQueryError::DdlNotYetSupported`, a variant 14c removes.)
        let path = tmp_path("query-auto-ddl");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        let outcome = svc
            .execute_query(
                QueryMode::Auto,
                "CREATE INDEX ON :Person(age)".into(),
                HashMap::new(),
                None,
                &mut None,
            )
            .await
            .expect("index DDL now executes over the unified entry point");
        match outcome {
            QueryOutcome::Write(StatementOutcome::Ddl { state, .. }) => {
                assert_eq!(
                    state,
                    grax_core::IndexJobState::Building,
                    "a fresh CREATE INDEX registers a Building job"
                );
            }
            QueryOutcome::Write(other) => {
                panic!("expected a committed Ddl outcome, got a non-Ddl write outcome: {other:?}")
            }
            QueryOutcome::Read(_) => panic!("index DDL must not route to the read path"),
        }

        drop(svc);
    }

    /// Slice 20.1 (S1) — embedded writers, server plain writes, server dispatch (DDL) writes, and
    /// scheduler maintenance segments ALL drive the one storage-owned `WriteGate` on the one core, with
    /// no second arbiter or bypass. Proven hook-free through the passive `write_gate_turns()` snapshot
    /// (per-class grant counters + most-recent grant sequence) read from the facade `db`: each foreground
    /// source moves the single `foreground` counter by exactly +1 (robust to concurrent maintenance,
    /// which only moves `maintenance`), and the maintenance segments move the single `maintenance`
    /// counter — all observed on ONE gate whose `total == foreground + maintenance`.
    #[tokio::test]
    async fn embedded_server_and_scheduler_share_one_write_gate() {
        let path = tmp_path("share-one-gate");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        // The service shares the database's ONE governor (pointer identity), not a second arbiter.
        assert!(
            svc.governor().is_same(db.governor()),
            "the service must share the database's one governor"
        );

        // (1) Embedded foreground write through the FACADE embedded path (`db.begin_write()`) -> exactly
        //     one Foreground grant on the one gate.
        let before = db.write_gate_turns();
        {
            let mut w = db.begin_write().expect("embedded write txn");
            w.run(
                "CREATE (:Person {name: 'embedded', age: 3})",
                HashMap::new(),
            )
            .expect("embedded CREATE runs");
            w.commit().expect("embedded commit");
        }
        assert_eq!(
            db.write_gate_turns().foreground,
            before.foreground + 1,
            "an embedded facade write is exactly one Foreground grant on the one gate"
        );

        // (2) Server plain write (`CREATE ... RETURN`) through the service writer lane -> one Foreground
        //     grant, and the returned node carries the SAME database lineage.
        let before = db.write_gate_turns();
        let outcome = svc
            .execute_write(
                "CREATE (n:Person {name: 'server', age: 9}) RETURN n".into(),
                HashMap::new(),
            )
            .await
            .expect("the server plain write commits");
        let node_db = match &outcome {
            StatementOutcome::Write { rows, .. } => match rows.first().and_then(|r| r.first()) {
                Some(ResultCell::Node(snap)) => snap.db,
                other => panic!("expected a returned node cell, got {other:?}"),
            },
            other => panic!("expected a Write outcome, got {other:?}"),
        };
        assert_eq!(
            node_db,
            db.database_id(),
            "the server-created node shares the one database's lineage"
        );
        assert_eq!(
            db.write_gate_turns().foreground,
            before.foreground + 1,
            "a server plain write is exactly one Foreground grant on the one gate"
        );

        // (3) Server dispatch (DDL) write: `CREATE INDEX` routes through the writer dispatch lane and
        //     registers on a foreground write -> exactly one Foreground grant. `pre_ddl` is captured
        //     BEFORE the DDL: it is both the foreground baseline for this step AND the maintenance
        //     baseline for step (4) — `CREATE INDEX`'s commit wakes the scheduler, so the small build can
        //     finish before `after_ddl` is captured; taking the maintenance baseline pre-DDL keeps the
        //     step-(4) delta observation deterministic.
        let pre_ddl = db.write_gate_turns();
        let ddl = svc
            .execute_query(
                QueryMode::Auto,
                "CREATE INDEX ON :Person(age)".into(),
                HashMap::new(),
                None,
                &mut None,
            )
            .await
            .expect("CREATE INDEX registers");
        match ddl {
            QueryOutcome::Write(StatementOutcome::Ddl { state, .. }) => assert_eq!(
                state,
                grax_core::IndexJobState::Building,
                "CREATE INDEX registers a Building job"
            ),
            QueryOutcome::Write(other) => panic!("expected a Ddl outcome, got {other:?}"),
            QueryOutcome::Read(_) => panic!("CREATE INDEX must not route to the read path"),
        }
        assert_eq!(
            db.write_gate_turns().foreground,
            pre_ddl.foreground + 1,
            "a server dispatch DDL registration is exactly one Foreground grant on the one gate"
        );

        // (4) Scheduler maintenance: the index build runs bounded maintenance segments on the SAME gate.
        //     Wait on the maintenance grant-count DELTA over the PRE-DDL baseline (never
        //     `scheduler_segments_started`, which increments before acquisition). `db.wake()` is a harmless
        //     nudge — the build may already be running or finished.
        db.wake();
        assert!(
            wait_until(|| db.write_gate_turns().maintenance > pre_ddl.maintenance),
            "the scheduler's maintenance segments acquire the one gate"
        );

        // One self-consistent counter, both classes present -> a single arbiter, no bypass.
        let t = db.write_gate_turns();
        assert!(
            t.foreground > 0 && t.maintenance > 0,
            "both foreground and maintenance grants flow through the one gate: {t:?}"
        );
        assert_eq!(
            t.total,
            t.foreground + t.maintenance,
            "total equals foreground + maintenance: a single self-consistent gate counter"
        );

        drop(svc);
    }

    /// Intern (idempotently) the `Person` label and `age` property, returning their ids.
    fn intern_person_age(db: &Database) -> (LabelId, PropKeyId) {
        let w = db.storage().begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let age = w.intern_propkey("age").unwrap();
        w.commit().unwrap();
        (person, age)
    }

    /// Seed `n` `Person` nodes each with a distinct `age`, so a `(Person, age)` index build spans
    /// multiple bounded segments (`n > 512`, the default segment size).
    fn seed_aged(db: &Database, n: i64) {
        let w = db.storage().begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let age = w.intern_propkey("age").unwrap();
        for i in 0..n {
            let mut m = PropMap::new();
            m.insert(age, Value::Int(i));
            w.create_node(vec![person], m).unwrap();
        }
        w.commit().unwrap();
    }

    /// The deterministic outcome of [`fairness_dance`]: a foreground writer `W` holds the one write gate
    /// while a maintenance segment is queued behind it, after a registration committed first.
    struct FairnessDance {
        /// `W`'s foreground grant sequence.
        w_seq: u64,
        /// Set to release `W` (it drops its held write txn).
        w_release: Arc<std::sync::atomic::AtomicBool>,
        tw: std::thread::JoinHandle<()>,
        treg: std::thread::JoinHandle<()>,
        /// Maintenance grant count captured before the dance.
        base_maint: u64,
    }

    /// Slice 20.1 (S2): deterministically arrange a foreground writer `W` holding the one write gate while
    /// a maintenance segment is queued behind it — hook-free, using only production facade operations.
    /// The post-commit auto-wake race (a registration's commit wakes the scheduler before its permit
    /// releases) is handled by holding the gate FIRST, then queuing the registration, then queuing the
    /// parked holder `W`, then releasing the hold: the registration commits first, and the maintenance
    /// segment its wake schedules enqueues at the tail behind the already-parked `W`.
    fn fairness_dance(db: &Database, register: impl FnOnce() + Send + 'static) -> FairnessDance {
        use std::sync::atomic::{AtomicBool, Ordering};
        let base_maint = db.write_gate_turns().maintenance;
        let hold_a = db.begin_write().expect("occupy the gate");

        let treg = std::thread::spawn(register);
        assert!(
            wait_until(|| db.write_gate_waiters().foreground >= 1),
            "the registration queues behind the held gate"
        );

        let w_acquired = Arc::new(AtomicBool::new(false));
        let w_release = Arc::new(AtomicBool::new(false));
        let tw = {
            let db = db.clone();
            let acq = w_acquired.clone();
            let rel = w_release.clone();
            std::thread::spawn(move || {
                let w = db.begin_write().expect("W acquires the gate");
                acq.store(true, Ordering::Release);
                while !rel.load(Ordering::Acquire) {
                    std::thread::yield_now();
                }
                drop(w);
            })
        };
        assert!(
            wait_until(|| db.write_gate_waiters().foreground >= 2),
            "the parked foreground holder W queues behind the registration"
        );

        // Release the gate: the registration is granted first, commits (waking the scheduler), then W is
        // granted and parks holding the gate; the maintenance segment enqueues at the tail behind W.
        drop(hold_a);
        assert!(
            wait_until(|| w_acquired.load(Ordering::Acquire)),
            "W acquires and holds the gate"
        );
        assert!(
            wait_until(|| db.write_gate_waiters().maintenance),
            "the maintenance segment is queued behind the holding foreground writer W"
        );
        let w_seq = db
            .write_gate_turns()
            .last_foreground_seq
            .expect("W recorded a foreground grant");

        FairnessDance {
            w_seq,
            w_release,
            tw,
            treg,
            base_maint,
        }
    }

    /// Slice 20.1 (S2) — a maintenance segment never barges ahead of an already-waiting foreground writer
    /// at the one gate, for BOTH build and drop maintenance (Scenario A), and a QUEUED maintenance
    /// acquisition is cancelled without advancing durable progress (Scenario B). Fully hook-free and
    /// deterministic through the passive `write_gate_turns`/`write_gate_waiters` snapshots. (The
    /// one-bounded-segment-per-acquisition and acquired-segment-definitive properties, which need to
    /// freeze a running segment, are covered by the in-crate unit tests
    /// `maintenance_build_and_drop_continuations_reenter_tail_after_one_committed_segment` and
    /// `shutdown_during_segment_finishes_it_but_starts_no_next`.)
    #[test]
    fn maintenance_writer_fairness() {
        use grax_storage::{IndexState, JobStatus};
        use std::sync::atomic::Ordering;

        // ===== Scenario A (completion / no-barging), BUILD =====
        {
            let path = tmp_path("fair-build-a");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed_aged(&db, 520); // > 512 => a genuinely multi-segment build
            let (person, age) = intern_person_age(&db);

            let d = fairness_dance(&db, {
                let db = db.clone();
                move || {
                    db.create_index(person, age).expect("register build");
                }
            });
            // No barging: the maintenance segment is queued, not granted, while W holds the gate.
            assert_eq!(
                db.write_gate_turns().maintenance,
                d.base_maint,
                "the maintenance segment does not preempt the holding foreground writer"
            );
            // Release W: the maintenance continuation is granted with a sequence AFTER W's.
            d.w_release.store(true, Ordering::Release);
            d.tw.join().unwrap();
            d.treg.join().unwrap();
            assert!(
                wait_until(|| {
                    let t = db.write_gate_turns();
                    t.maintenance > d.base_maint && t.last_maintenance_seq > Some(d.w_seq)
                }),
                "the maintenance segment is granted only AFTER the earlier foreground writer W"
            );
            // The multi-segment build runs to completion through the one gate.
            let (index_id, generation) = wait_for_online(&db, person, age);
            assert_eq!(
                db.storage()
                    .snapshot_read()
                    .unwrap()
                    .index_entry_count(index_id.get(), generation.get())
                    .unwrap(),
                520,
                "every seeded node is indexed once the build reaches Online"
            );
        }

        // ===== Scenario B (queued-maintenance cancellation), BUILD =====
        {
            let path = tmp_path("fair-build-b");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed_aged(&db, 520);
            let (person, age) = intern_person_age(&db);

            let d = fairness_dance(&db, {
                let db = db.clone();
                move || {
                    db.create_index(person, age).expect("register build");
                }
            });
            // Cancel the queued maintenance acquire by shutting the scheduler down while W holds the gate.
            db.begin_shutdown();
            db.join()
                .expect("clean scheduler join while W holds the gate");
            assert!(
                wait_until(|| !db.write_gate_waiters().maintenance),
                "the queued maintenance acquire is cancelled (its slot is released)"
            );
            assert_eq!(
                db.write_gate_turns().maintenance,
                d.base_maint,
                "no maintenance grant occurred — the segment was cancelled while queued"
            );
            let (index_id, generation) = db
                .storage()
                .snapshot_read()
                .unwrap()
                .index_definition(person.get(), age.get())
                .unwrap()
                .expect("the build job registered");
            let row = db
                .storage()
                .snapshot_read()
                .unwrap()
                .index_catalog(index_id.get(), generation.get())
                .unwrap()
                .expect("catalog row exists");
            assert_eq!(row.state, IndexState::Building, "the job is still Building");
            assert_eq!(row.watermark, None, "no durable progress advanced");
            d.w_release.store(true, Ordering::Release);
            d.tw.join().unwrap();
            d.treg.join().unwrap();
        }

        // ===== Scenario A (completion / no-barging), DROP =====
        {
            let path = tmp_path("fair-drop-a");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed_aged(&db, 520);
            let (person, age) = intern_person_age(&db);

            // Pre-build the index to Online.
            db.create_index(person, age).expect("register build");
            let (index_id, generation) = wait_for_online(&db, person, age);

            let d = fairness_dance(&db, {
                let db = db.clone();
                move || {
                    db.drop_index(person, age).expect("register drop");
                }
            });
            // Capture the cleanup job named by the now-`Dropping` catalog row.
            let drop_job = db
                .storage()
                .snapshot_read()
                .unwrap()
                .index_catalog(index_id.get(), generation.get())
                .unwrap()
                .expect("dropping catalog row")
                .job_id
                .expect("the Dropping row names its cleanup job");
            assert_eq!(
                db.write_gate_turns().maintenance,
                d.base_maint,
                "the drop segment does not preempt the holding foreground writer"
            );
            d.w_release.store(true, Ordering::Release);
            d.tw.join().unwrap();
            d.treg.join().unwrap();
            assert!(
            wait_until(|| {
                let t = db.write_gate_turns();
                t.maintenance > d.base_maint && t.last_maintenance_seq > Some(d.w_seq)
            }),
            "the drop maintenance segment is granted only AFTER the earlier foreground writer W"
        );
            // Terminal drop state: every physical entry removed, the catalog row gone, and the job Removed.
            assert!(
                wait_until(|| db
                    .storage()
                    .snapshot_read()
                    .unwrap()
                    .index_entry_count(index_id.get(), generation.get())
                    .unwrap()
                    == 0),
                "the drop cleanup removes every physical entry"
            );
            assert!(
                wait_until(|| db
                    .storage()
                    .snapshot_read()
                    .unwrap()
                    .index_job(drop_job.get())
                    .unwrap()
                    .map(|j| j.status == JobStatus::Removed)
                    .unwrap_or(false)),
                "the drop job reaches the terminal Removed state"
            );
            assert!(
                db.storage()
                    .snapshot_read()
                    .unwrap()
                    .index_catalog(index_id.get(), generation.get())
                    .unwrap()
                    .is_none(),
                "the dropped generation's catalog row is removed"
            );
        }

        // ===== Scenario B (queued-maintenance cancellation), DROP =====
        {
            let path = tmp_path("fair-drop-b");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed_aged(&db, 520);
            let (person, age) = intern_person_age(&db);

            db.create_index(person, age).expect("register build");
            let (index_id, generation) = wait_for_online(&db, person, age);
            let entries_before = db
                .storage()
                .snapshot_read()
                .unwrap()
                .index_entry_count(index_id.get(), generation.get())
                .unwrap();
            assert!(entries_before > 0, "the Online index has physical entries");

            let d = fairness_dance(&db, {
                let db = db.clone();
                move || {
                    db.drop_index(person, age).expect("register drop");
                }
            });
            let drop_job = db
                .storage()
                .snapshot_read()
                .unwrap()
                .index_catalog(index_id.get(), generation.get())
                .unwrap()
                .expect("dropping catalog row")
                .job_id
                .expect("the Dropping row names its cleanup job");
            db.begin_shutdown();
            db.join()
                .expect("clean scheduler join while W holds the gate");
            assert!(
                wait_until(|| !db.write_gate_waiters().maintenance),
                "the queued drop maintenance acquire is cancelled"
            );
            assert_eq!(
                db.write_gate_turns().maintenance,
                d.base_maint,
                "no drop maintenance grant occurred — the segment was cancelled while queued"
            );
            // Durable cancellation state: the catalog row is still Dropping with no watermark, the cleanup
            // job is still Dropping with no progress, and no physical entry was removed.
            let row = db
                .storage()
                .snapshot_read()
                .unwrap()
                .index_catalog(index_id.get(), generation.get())
                .unwrap()
                .expect("catalog row still present");
            assert_eq!(
                row.state,
                IndexState::Dropping,
                "the generation is still Dropping"
            );
            assert_eq!(row.watermark, None, "no durable cleanup progress advanced");
            let job = db
                .storage()
                .snapshot_read()
                .unwrap()
                .index_job(drop_job.get())
                .unwrap()
                .expect("cleanup job row present");
            assert_eq!(
                job.status,
                JobStatus::Dropping,
                "the cleanup job is still Dropping"
            );
            assert_eq!(job.progress, None, "the cleanup job made no progress");
            assert_eq!(
                db.storage()
                    .snapshot_read()
                    .unwrap()
                    .index_entry_count(index_id.get(), generation.get())
                    .unwrap(),
                entries_before,
                "no durable cleanup progress advanced"
            );
            d.w_release.store(true, Ordering::Release);
            d.tw.join().unwrap();
            d.treg.join().unwrap();
        }
    }

    /// Wait for the `(Person, age)` index to reach `Online` and return its `(IndexId, Generation)`.
    fn wait_for_online(
        db: &Database,
        person: LabelId,
        age: PropKeyId,
    ) -> (grax_storage::IndexId, grax_storage::Generation) {
        use grax_storage::IndexState;
        assert!(
            wait_until(|| {
                let view = match db.storage().snapshot_read() {
                    Ok(v) => v,
                    Err(_) => return false,
                };
                let Some((i, g)) = view.index_definition(person.get(), age.get()).unwrap() else {
                    return false;
                };
                view.index_catalog(i.get(), g.get())
                    .unwrap()
                    .map(|r| r.state == IndexState::Online)
                    .unwrap_or(false)
            }),
            "the index builds to Online"
        );
        db.storage()
            .snapshot_read()
            .unwrap()
            .index_definition(person.get(), age.get())
            .unwrap()
            .expect("the index is defined")
    }

    /// The parked second holder produced by [`resume_sandwich`], plus the maintenance baseline and the
    /// durable job id the registration allocated.
    struct ResumeSandwich {
        base_maint: u64,
        /// The `IndexJobId` returned by the registration (build or drop).
        job_id: grax_storage::IndexJobId,
        /// Set to release the second holder `W2` (it drops its held write txn).
        w2_release: Arc<std::sync::atomic::AtomicBool>,
        tw2: std::thread::JoinHandle<()>,
    }

    /// Slice 20.1 (S3): deterministically drive exactly ONE maintenance segment to a durable commit, then
    /// leave the continuation queued behind a second held foreground writer — hook-free, production ops
    /// only. Sequence (auto-wake race handled by holding the gate before the registration): hold gate →
    /// queue registration → queue parked holder `W1` → release hold (registration commits, `W1` holds,
    /// segment #1 queues behind `W1`) → queue parked holder `W2` behind segment #1 → release `W1`
    /// (segment #1 runs one bounded segment, commits its watermark; `W2` is granted and holds the gate;
    /// segment #2 queues behind `W2`). On return: exactly one maintenance segment has committed and the
    /// continuation is queued behind `W2`, ready to be cancelled by a shutdown.
    fn resume_sandwich(
        db: &Database,
        register: impl FnOnce() -> grax_storage::IndexJobId + Send + 'static,
    ) -> ResumeSandwich {
        use std::sync::atomic::{AtomicBool, Ordering};

        let base_maint = db.write_gate_turns().maintenance;
        let hold_a = db.begin_write().expect("occupy the gate");

        let job_cell = Arc::new(std::sync::Mutex::new(None));
        let treg = {
            let cell = job_cell.clone();
            std::thread::spawn(move || {
                let id = register();
                *cell.lock().unwrap() = Some(id);
            })
        };
        assert!(
            wait_until(|| db.write_gate_waiters().foreground >= 1),
            "the registration queues behind the held gate"
        );

        // W1 queues behind the registration.
        let w1_acq = Arc::new(AtomicBool::new(false));
        let w1_rel = Arc::new(AtomicBool::new(false));
        let tw1 = {
            let db = db.clone();
            let acq = w1_acq.clone();
            let rel = w1_rel.clone();
            std::thread::spawn(move || {
                let w = db.begin_write().expect("W1 acquires the gate");
                acq.store(true, Ordering::Release);
                while !rel.load(Ordering::Acquire) {
                    std::thread::yield_now();
                }
                drop(w);
            })
        };
        assert!(
            wait_until(|| db.write_gate_waiters().foreground >= 2),
            "the parked holder W1 queues behind the registration"
        );

        // Release the gate: registration commits (waking the scheduler), W1 is granted and parks holding
        // the gate, and segment #1 enqueues behind W1.
        drop(hold_a);
        treg.join().unwrap();
        let job_id = job_cell
            .lock()
            .unwrap()
            .expect("the registration produced a job id");
        assert!(
            wait_until(|| w1_acq.load(Ordering::Acquire)),
            "W1 acquires and holds the gate"
        );
        assert!(
            wait_until(|| db.write_gate_waiters().maintenance),
            "segment #1 is queued behind the holding W1"
        );

        // W2 queues behind segment #1 (while W1 still holds the gate).
        let w2_acq = Arc::new(AtomicBool::new(false));
        let w2_rel = Arc::new(AtomicBool::new(false));
        let tw2 = {
            let db = db.clone();
            let acq = w2_acq.clone();
            let rel = w2_rel.clone();
            std::thread::spawn(move || {
                let w = db.begin_write().expect("W2 acquires the gate");
                acq.store(true, Ordering::Release);
                while !rel.load(Ordering::Acquire) {
                    std::thread::yield_now();
                }
                drop(w);
            })
        };
        assert!(
            wait_until(|| db.write_gate_waiters().foreground >= 1),
            "the parked holder W2 queues behind segment #1"
        );

        // Release W1: segment #1 is granted, runs exactly one bounded segment and commits its watermark;
        // W2 is then granted and parks holding the gate; segment #2 (the continuation) queues behind W2.
        w1_rel.store(true, Ordering::Release);
        tw1.join().unwrap();
        assert!(
            wait_until(|| {
                db.write_gate_turns().maintenance == base_maint + 1
                    && w2_acq.load(Ordering::Acquire)
                    && db.write_gate_waiters().maintenance
            }),
            "exactly one maintenance segment commits, then the continuation queues behind W2"
        );

        ResumeSandwich {
            base_maint,
            job_id,
            w2_release: w2_rel,
            tw2,
        }
    }

    /// Slice 20.1 (S3) — durable partial index BUILD and DROP progress survives a full process-level
    /// ownership teardown and reopen, resuming from durable catalog/job rows (generation + watermark) to
    /// the correct terminal state, and is a genuine continuation (not a restart from zero). Hook-free,
    /// deterministic through the `resume_sandwich` double-holder arrangement and existing read-only
    /// introspection.
    #[tokio::test]
    async fn maintenance_resume_server() {
        use grax_storage::{IndexState, JobKind, JobStatus};
        use std::sync::atomic::Ordering;

        // ===== BUILD: exactly one committed segment (512 of 600), then reopen resumes to Online. =====
        {
            let path = tmp_path("resume-build");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed_aged(&db, 600); // ids 0..=599 => segment #1 (batch 512) scans 0..=511
            let (person, age) = intern_person_age(&db);
            let db_id = db.database_id();
            let scheduler_id_before = db.scheduler_id();

            let sw = resume_sandwich(&db, {
                let db = db.clone();
                move || db.create_index(person, age).expect("register build")
            });

            // Capture the durable partial state (keyed by the durable job the registration returned),
            // proving a real continuation tied to the same generation.
            let (index_id, generation) = db
                .storage()
                .snapshot_read()
                .unwrap()
                .index_definition(person.get(), age.get())
                .unwrap()
                .expect("the build job registered");
            let cat = db
                .storage()
                .snapshot_read()
                .unwrap()
                .index_catalog(index_id.get(), generation.get())
                .unwrap()
                .expect("catalog row");
            assert_eq!(cat.state, IndexState::Building);
            assert_eq!(
                cat.job_id,
                Some(sw.job_id),
                "the catalog references the exact registered job"
            );
            assert_eq!(
                cat.watermark,
                Some(511),
                "segment #1 scanned exactly 512 nodes (ids 0..=511)"
            );
            let job = db
                .storage()
                .snapshot_read()
                .unwrap()
                .index_job(sw.job_id.get())
                .unwrap()
                .expect("the job row exists");
            assert_eq!(job.kind, JobKind::Create);
            assert_eq!(job.index_id, index_id);
            assert_eq!(job.generation, generation);
            assert_eq!(job.status, JobStatus::Building);
            assert_eq!(job.progress, Some(511));
            assert_eq!(
                db.write_gate_turns().maintenance,
                sw.base_maint + 1,
                "exactly one maintenance segment committed before teardown"
            );

            // Cancel the queued continuation, join the scheduler, release W2, and fully tear down.
            db.begin_shutdown();
            db.join().expect("clean scheduler join");
            sw.w2_release.store(true, Ordering::Release);
            sw.tw2.join().unwrap();
            drop(db); // last facade clone -> releases the backend

            // Reopen and construct a fresh service: same lineage, a NEW scheduler.
            let db2 =
                TemporaryDatabase::create(&path, |path| Database::open(path)).expect("reopen");
            assert_eq!(
                db2.database_id(),
                db_id,
                "the reopened database keeps its lineage"
            );
            assert_ne!(
                db2.scheduler_id(),
                scheduler_id_before,
                "the reopened database has a fresh scheduler"
            );
            let svc2 = ExecutionService::start(db2.clone(), ServerConfig::default())
                .expect("fresh service on the reopened database");

            // Wait for the SAME job to reach its complete terminal predicate FIRST (the maintenance
            // counter is bumped at acquisition, before commit, so it is not a completion oracle)...
            assert!(
                wait_until(|| {
                    let v = db2.storage().snapshot_read().unwrap();
                    v.index_job(sw.job_id.get())
                        .unwrap()
                        .map(|j| j.status == JobStatus::Online)
                        .unwrap_or(false)
                        && v.index_catalog(index_id.get(), generation.get())
                            .unwrap()
                            .map(|r| r.state == IndexState::Online)
                            .unwrap_or(false)
                        && v.index_entry_count(index_id.get(), generation.get())
                            .unwrap()
                            == 600
                }),
                "reopen resumes the same job to Online with every node indexed"
            );
            // ...then confirm the fresh gate needed EXACTLY one more maintenance segment (88 remaining).
            assert_eq!(
                db2.write_gate_turns().maintenance,
                1,
                "the reopened build completed in exactly one remaining maintenance segment"
            );
            // The resumed terminal job is the SAME durable job (kind/index/generation), now Online.
            let resumed = db2
                .storage()
                .snapshot_read()
                .unwrap()
                .index_job(sw.job_id.get())
                .unwrap()
                .expect("the same job row after reopen");
            assert_eq!(resumed.kind, JobKind::Create);
            assert_eq!(resumed.index_id, index_id);
            assert_eq!(resumed.generation, generation);
            assert_eq!(resumed.status, JobStatus::Online);
            drop(svc2);
        }

        // ===== DROP: exactly one committed cleanup segment (512 of 600), then reopen resumes to Removed. =====
        {
            let path = tmp_path("resume-drop");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed_aged(&db, 600);
            let (person, age) = intern_person_age(&db);
            let db_id = db.database_id();
            let scheduler_id_before = db.scheduler_id();

            // Build to Online first, capturing the generation before the definition is withdrawn.
            db.create_index(person, age).expect("register build");
            let (index_id, generation) = wait_for_online(&db, person, age);

            let sw = resume_sandwich(&db, {
                let db = db.clone();
                move || db.drop_index(person, age).expect("register drop")
            });

            // Durable partial cleanup state: 512 of 600 entries removed, still Dropping.
            let cat = db
                .storage()
                .snapshot_read()
                .unwrap()
                .index_catalog(index_id.get(), generation.get())
                .unwrap()
                .expect("dropping catalog row");
            assert_eq!(cat.state, IndexState::Dropping);
            assert_eq!(
                cat.job_id,
                Some(sw.job_id),
                "the catalog references the exact cleanup job"
            );
            assert_eq!(
                cat.watermark,
                Some(512),
                "cleanup segment #1 removed exactly one batch (512 entries)"
            );
            let job = db
                .storage()
                .snapshot_read()
                .unwrap()
                .index_job(sw.job_id.get())
                .unwrap()
                .expect("the cleanup job row exists");
            assert_eq!(job.kind, JobKind::Drop);
            assert_eq!(job.index_id, index_id);
            assert_eq!(job.generation, generation);
            assert_eq!(job.status, JobStatus::Dropping);
            assert_eq!(job.progress, Some(512));
            assert_eq!(
                db.write_gate_turns().maintenance,
                sw.base_maint + 1,
                "exactly one cleanup segment committed before teardown"
            );
            assert_eq!(
                db.storage()
                    .snapshot_read()
                    .unwrap()
                    .index_entry_count(index_id.get(), generation.get())
                    .unwrap(),
                88,
                "512 of 600 entries removed"
            );

            db.begin_shutdown();
            db.join().expect("clean scheduler join");
            sw.w2_release.store(true, Ordering::Release);
            sw.tw2.join().unwrap();
            drop(db);

            let db2 =
                TemporaryDatabase::create(&path, |path| Database::open(path)).expect("reopen");
            assert_eq!(
                db2.database_id(),
                db_id,
                "the reopened database keeps its lineage"
            );
            assert_ne!(
                db2.scheduler_id(),
                scheduler_id_before,
                "the reopened database has a fresh scheduler"
            );
            let svc2 = ExecutionService::start(db2.clone(), ServerConfig::default())
                .expect("fresh service on the reopened database");

            // Terminal drop: the SAME job reaches Removed, the catalog row is gone, and every physical
            // entry is removed.
            assert!(
                wait_until(|| {
                    let v = db2.storage().snapshot_read().unwrap();
                    v.index_job(sw.job_id.get())
                        .unwrap()
                        .map(|j| j.status == JobStatus::Removed)
                        .unwrap_or(false)
                        && v.index_catalog(index_id.get(), generation.get())
                            .unwrap()
                            .is_none()
                        && v.index_entry_count(index_id.get(), generation.get())
                            .unwrap()
                            == 0
                }),
                "reopen resumes the same cleanup job to Removed with every entry gone"
            );
            assert_eq!(
                db2.write_gate_turns().maintenance,
                1,
                "the reopened cleanup completed in exactly one remaining maintenance segment"
            );
            // The resumed terminal job is the SAME durable cleanup job (kind/index/generation), Removed.
            let resumed = db2
                .storage()
                .snapshot_read()
                .unwrap()
                .index_job(sw.job_id.get())
                .unwrap()
                .expect("the same cleanup job row after reopen");
            assert_eq!(resumed.kind, JobKind::Drop);
            assert_eq!(resumed.index_id, index_id);
            assert_eq!(resumed.generation, generation);
            assert_eq!(resumed.status, JobStatus::Removed);
            drop(svc2);
        }
    }

    /// Slice 14d — modifiers are no longer rejected at the unified entry point: `EXPLAIN` (always
    /// read-class) and a read-`PROFILE` now EXECUTE through the bounded dispatch lanes under `Auto`, each
    /// yielding a completed `StatementOutcome::Plan` folded into `QueryOutcome::Write`. (Supersedes the
    /// pre-14d `execute_query_auto_rejects_explain_and_profile_modifiers`, whose
    /// `ServerQueryError::UnsupportedModifier` expectation is gone — that service-level variant no longer
    /// exists now that modifiers execute.)
    #[tokio::test]
    async fn execute_query_auto_executes_explain_and_profile() {
        let path = tmp_path("query-auto-modifier");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        for modifier in [
            "EXPLAIN MATCH (p:Person) RETURN p.age",
            "PROFILE MATCH (p:Person) RETURN p.age",
        ] {
            let outcome = svc
                .execute_query(
                    QueryMode::Auto,
                    modifier.into(),
                    HashMap::new(),
                    None,
                    &mut None,
                )
                .await
                .unwrap_or_else(|e| {
                    panic!("`{modifier}` now executes under Auto, got error {e:?}")
                });
            match outcome {
                QueryOutcome::Write(StatementOutcome::Plan { .. }) => {}
                QueryOutcome::Write(other) => {
                    panic!(
                        "`{modifier}` should yield a Plan outcome folded into Write, got {other:?}"
                    )
                }
                QueryOutcome::Read(_) => {
                    panic!("`{modifier}` must not route to the read streaming path")
                }
            }
        }

        drop(svc);
    }

    #[tokio::test]
    async fn execute_query_auto_parse_error_never_panics() {
        let path = tmp_path("query-auto-parse-error");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        let err = svc
            .execute_query(
                QueryMode::Auto,
                "MATCH (p:Person".into(),
                HashMap::new(),
                None,
                &mut None,
            )
            .await
            .err()
            .expect("a malformed statement is a parse error, not a panic");
        assert!(matches!(err, ServerQueryError::Parse(_)), "got {err:?}");

        drop(svc);
    }

    // ---- explicit QueryMode::Read/Write add no bypass: identical rejection to the direct call ---------

    #[tokio::test]
    async fn execute_query_explicit_read_mode_rejects_a_write_statement_like_execute_read_does() {
        let path = tmp_path("query-read-mode-mismatch");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let write_stmt = "CREATE (:Person {name: 'X', age: 1})";

        // The direct call's own typed rejection — the ground truth this dispatch must reproduce.
        let direct = svc
            .execute_read(write_stmt.into(), HashMap::new())
            .await
            .err()
            .expect("execute_read rejects a write statement directly");
        assert!(
            matches!(
                direct,
                ServerReadError::NotAReadStatement {
                    class: StatementClass::Write
                }
            ),
            "got {direct:?}"
        );

        let routed = svc
            .execute_query(
                QueryMode::Read,
                write_stmt.into(),
                HashMap::new(),
                None,
                &mut None,
            )
            .await
            .err()
            .expect("QueryMode::Read rejects a write statement");
        assert!(
        matches!(
            routed,
            ServerQueryError::Read(ServerReadError::NotAReadStatement {
                class: StatementClass::Write
            })
        ),
        "got {routed:?}; QueryMode::Read must reproduce execute_read's own rejection, adding no bypass"
    );
        assert_eq!(routed.code(), direct.code());

        drop(svc);
    }

    #[tokio::test]
    async fn execute_query_write_mode_permits_a_read_statement_unlike_direct_execute_write() {
        // Slice 14b: `QueryMode::Write` now ADMITS a read-class statement like every other class,
        // routing it through the read path — the OPPOSITE of the pre-14b
        // behavior this test used to assert. The direct single-lane `execute_write` entry point still
        // serves writes only, so the two now legitimately diverge; the point of Slice 14b is exactly that
        // `execute_query`'s mode routing is more permissive than the raw write lane.
        let path = tmp_path("query-write-mode-permits-read");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let read_stmt = "MATCH (p:Person) RETURN p.age";

        // The direct write lane STILL rejects a read (unchanged) — write mode's new permissiveness lives
        // in `execute_query`'s routing, not in `execute_write` itself.
        let direct = svc
            .execute_write(read_stmt.into(), HashMap::new())
            .await
            .expect_err("execute_write still serves writes only");
        assert!(
            matches!(
                direct,
                ServerWriteError::NotAWriteStatement {
                    class: StatementClass::Read
                }
            ),
            "got {direct:?}"
        );

        // The ground truth for the permissive path: an explicit `QueryMode::Read` on the same statement.
        let read_outcome = svc
            .execute_query(
                QueryMode::Read,
                read_stmt.into(),
                HashMap::new(),
                None,
                &mut None,
            )
            .await
            .expect("read mode succeeds on a read");
        let mut read_handle = match read_outcome {
            QueryOutcome::Read(handle) => handle,
            QueryOutcome::Write(_) => panic!("read mode must yield QueryOutcome::Read"),
        };
        let read_rows = drain(&mut read_handle).await;

        // Write mode admits the read and produces the SAME live read handle / rows.
        let write_mode_outcome = svc
            .execute_query(
                QueryMode::Write,
                read_stmt.into(),
                HashMap::new(),
                None,
                &mut None,
            )
            .await
            .expect("QueryMode::Write permits a read statement (Slice 14b)");
        let mut write_mode_handle = match write_mode_outcome {
            QueryOutcome::Read(handle) => handle,
            QueryOutcome::Write(_) => {
                panic!("QueryMode::Write on a read statement must route to the read path")
            }
        };
        assert_eq!(
            drain(&mut write_mode_handle).await,
            read_rows,
            "write mode routes a read through the read path identically to explicit read mode"
        );

        drop(svc);
    }

    // ---- explicit QueryMode::Read/Write on a MATCHING class: identical success to the direct call ------

    #[tokio::test]
    async fn execute_query_explicit_read_mode_matches_direct_execute_read_on_success() {
        let path = tmp_path("query-read-mode-match");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let src = "MATCH (p:Person) RETURN p.age";

        let mut direct_handle = svc
            .execute_read(src.into(), HashMap::new())
            .await
            .expect("execute_read succeeds directly");
        let direct_columns = direct_handle.columns().to_vec();
        let direct_rows = drain(&mut direct_handle).await;

        let outcome = svc
            .execute_query(QueryMode::Read, src.into(), HashMap::new(), None, &mut None)
            .await
            .expect("QueryMode::Read succeeds on a matching read statement");
        let mut routed_handle = match outcome {
            QueryOutcome::Read(handle) => handle,
            QueryOutcome::Write(_) => panic!("QueryMode::Read must yield QueryOutcome::Read"),
        };
        assert_eq!(routed_handle.columns(), direct_columns.as_slice());
        assert_eq!(
            drain(&mut routed_handle).await,
            direct_rows,
            "QueryMode::Read reproduces execute_read's own success behavior identically"
        );

        drop(svc);
    }

    #[tokio::test]
    async fn execute_query_explicit_write_mode_matches_direct_execute_write_on_success() {
        let path = tmp_path("query-write-mode-match");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let baseline = db.storage().node_count().unwrap();

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        let direct_outcome = svc
            .execute_write(
                "CREATE (:Person {name: 'Direct', age: 1})".into(),
                HashMap::new(),
            )
            .await
            .expect("execute_write succeeds directly");
        assert!(matches!(direct_outcome, StatementOutcome::Write { .. }));
        assert_eq!(db.storage().node_count().unwrap(), baseline + 1);

        let routed_outcome = svc
            .execute_query(
                QueryMode::Write,
                "CREATE (:Person {name: 'Routed', age: 2})".into(),
                HashMap::new(),
                None,
                &mut None,
            )
            .await
            .expect("QueryMode::Write succeeds on a matching write statement");
        match routed_outcome {
            QueryOutcome::Write(outcome) => assert!(
                matches!(outcome, StatementOutcome::Write { .. }),
                "QueryMode::Write reproduces execute_write's own success shape identically"
            ),
            QueryOutcome::Read(_) => panic!("QueryMode::Write must yield QueryOutcome::Write"),
        }
        assert_eq!(
            db.storage().node_count().unwrap(),
            baseline + 2,
            "both the direct and the routed write durably commit"
        );

        drop(svc);
    }

    // -------------------------------------------------------------------------------------------------
    // 7. Slice 13b: the thin axum `POST /query` adapter — in-process via `tower::ServiceExt::oneshot`,
    //    no socket bind.
    // -------------------------------------------------------------------------------------------------

    // ---- Slice 16a: a POST /query emits an access line that correlates with its query-log line -------

    /// A single `POST /query` (a small write, so the query-log event fires deterministically before the
    /// response is observed) produces BOTH a `grax_server::access` line and a `grax_query::querylog`
    /// line for the same request, carrying an equal, non-empty raw `request_id` (Phase 5 Slice 16a). The
    /// query-log line is located by a unique MARKER label in its normalized statement; the access line is
    /// joined to it by that request_id. Uses the shared `support` process-global capture (the query-log
    /// event fires on the dedicated writer thread, so a thread-local subscriber would miss it).
    #[tokio::test]
    async fn access_log_correlates() {
        // A unique per-test label so the query-log event for THIS request is unambiguous even with other
        // integration tests running in parallel against the shared global capture buffer.
        const MARKER: &str = "MarkerLabelAccessCorrelate16a";

        support::install_capture();

        let path = tmp_path("access-correlate");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        // A small write: `execute_query` awaits the writer terminal, which is published only AFTER the
        // drive's query-log event fires — so by the time this response returns, the query-log line and
        // (in the handler) the access line are both recorded.
        let stmt = format!("CREATE (:{MARKER})");
        let req = wire_request(&stmt, BTreeMap::new(), WireExecutionMode::Write);
        let (status, _bytes) = post_query(app, &req).await;
        assert_eq!(status, StatusCode::OK, "the marker write commits with 200");

        let events = support::snapshot();

        // The query-log line for MY statement (unique via the marker label in the normalized statement).
        let querylog = events
            .iter()
            .find(|e| {
                e.target == support::TARGET_QUERYLOG
                    && e.field_contains("normalized_statement", MARKER)
            })
            .expect("a grax_query::querylog event for the marker statement");
        let ql_request_id = querylog
            .field("request_id")
            .expect("the query-log event records a request_id field")
            .to_owned();
        assert!(
            !ql_request_id.is_empty(),
            "a server-generated request_id reaches the query-log line (non-empty)"
        );

        // The access line for the SAME request, joined by the raw request_id.
        let access = events
            .iter()
            .find(|e| {
                e.target == support::TARGET_ACCESS
                    && e.field("request_id") == Some(ql_request_id.as_str())
            })
            .expect("a grax_server::access event with the same request_id");
        let ac_request_id = access
            .field("request_id")
            .expect("the access event records a request_id field");
        assert_eq!(
            ac_request_id, ql_request_id,
            "the access line and the query-log line carry the SAME raw request_id"
        );
        assert!(
            !ac_request_id.is_empty(),
            "the access request_id is non-empty"
        );

        // The access line carries NO statement text and NO params (ADR-038): the marker never appears.
        support::assert_no_sentinel(&access.fields, MARKER);

        drop(svc);
    }

    /// Simulated transport loss after dispatch is classified only by the test client as
    /// `OutcomeUnknown`. The server still logs its definitive commit under the request id, and reopening
    /// proves the data landed.
    #[tokio::test]
    async fn outcome_unknown_is_client_side() {
        const MARKER: &str = "OutcomeUnknownClientSide16c";

        support::install_capture();
        let path = tmp_path("outcome-unknown-client-side");
        let _guard = TempPath(path.clone());
        let db = TemporaryDatabase::create(&path, |path| Database::create(path))
            .expect("create database");
        let baseline = db.storage().node_count().expect("baseline node count");
        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let client =
            TestClient::new(service.clone(), 1_000_000).with_post_dispatch_transport_loss();

        let outcome = client
            .post_write(
                format!("CREATE (:{MARKER})"),
                BTreeMap::<String, WireCell>::new(),
            )
            .await;
        assert!(
        matches!(outcome, ClientWriteOutcome::OutcomeUnknown),
        "post-dispatch response loss is unknown only from the client's perspective: {outcome:?}"
    );

        // The definitive `write_outcome` event is emitted in the writer's tail AFTER the response
        // terminal is sent (writer.rs), so it can lag the client's returned `post_write` — under load
        // arbitrarily so. Wait until BOTH this write's query-log event AND its correlated definitive
        // outcome are captured, rather than snapshotting once and racing the trailing emission.
        let events = support::wait_for(
            |evs| {
                let Some(ql) = evs.iter().find(|event| {
                    event.target == support::TARGET_QUERYLOG
                        && event.field_contains("normalized_statement", MARKER)
                }) else {
                    return false;
                };
                let Some(rid) = ql.field("request_id") else {
                    return false;
                };
                evs.iter().any(|event| {
                    event.target == support::TARGET_WRITE_OUTCOME
                        && event.field("request_id") == Some(rid)
                })
            },
            std::time::Duration::from_secs(5),
        );
        let querylog = events
            .iter()
            .find(|event| {
                event.target == support::TARGET_QUERYLOG
                    && event.field_contains("normalized_statement", MARKER)
            })
            .expect("the dispatched write emitted its query-log event");
        let request_id = querylog
            .field("request_id")
            .expect("the query-log event carries a request id")
            .to_owned();
        assert!(!request_id.is_empty(), "the request id is non-empty");

        let definitive = events
            .iter()
            .find(|event| {
                event.target == support::TARGET_WRITE_OUTCOME
                    && event.field("request_id") == Some(request_id.as_str())
            })
            .expect("the server logged the definitive write outcome under the same request id");
        assert_eq!(definitive.field("status"), Some("committed"));
        assert_eq!(definitive.field("code"), Some("None"));
        support::assert_no_sentinel(&definitive.fields, "OutcomeUnknown");

        drop(client);
        drop(service);
        drop(db);
        let reopened = TemporaryDatabase::create(&path, |path| Database::open(path))
            .expect("reopen after simulated transport loss");
        assert_eq!(
            reopened
                .storage()
                .node_count()
                .expect("reopened node count"),
            baseline + 1,
            "the server committed even though the client classified its lost response as unknown"
        );
    }

    /// A read-class modifier (`EXPLAIN` of a read) executes on the READ executor even though Slice 14d
    /// folds its completed plan into `QueryOutcome::Write`. The access line's `lane` must therefore come
    /// from the service's classification, never be inferred from the `QueryOutcome` variant — otherwise
    /// this request would be mislabeled `lane="write"`.
    /// Asserts `lane == "read"` (Phase 5 Slice 16a).
    #[tokio::test]
    async fn access_log_lane_is_read_for_read_modifier() {
        const MARKER: &str = "MarkerLabelLaneRead16a";

        support::install_capture();

        let path = tmp_path("access-lane-read");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        // EXPLAIN is read-class and side-effect-free: it runs through read admission (dispatch), returns a
        // 200, and folds into `QueryOutcome::Write` — so a lane inferred from the outcome variant would
        // WRONGLY report "write".
        let stmt = format!("EXPLAIN MATCH (n:{MARKER}) RETURN n");
        let req = wire_request(&stmt, BTreeMap::new(), WireExecutionMode::Read);
        let (status, _bytes) = post_query(app, &req).await;
        assert_eq!(status, StatusCode::OK, "EXPLAIN returns 200");

        let events = support::snapshot();

        // Locate MY query-log line by the marker (unique across parallel tests), read its request_id.
        let querylog = events
            .iter()
            .find(|e| {
                e.target == support::TARGET_QUERYLOG
                    && e.field_contains("normalized_statement", MARKER)
            })
            .expect("a querylog event for the EXPLAIN marker statement");
        let rid = querylog
            .field("request_id")
            .expect("request_id on the querylog event")
            .to_owned();
        assert!(
            !rid.is_empty(),
            "a request_id reaches the EXPLAIN query-log line"
        );

        // The access line for the SAME request must report the READ lane (not "write").
        let access = events
            .iter()
            .find(|e| {
                e.target == support::TARGET_ACCESS && e.field("request_id") == Some(rid.as_str())
            })
            .expect("an access event with the same request_id");
        assert_eq!(
            access.field("lane"),
            Some("read"),
            "a read-class EXPLAIN is reported on the read lane, not the writer lane"
        );

        drop(svc);
    }

    // ---- a real $param genuinely reaches execution, and stats.rows_returned matches the row count ----

    #[tokio::test]
    async fn http_query() {
        let path = tmp_path("http-query");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db); // Ada{36}, Grace{45}, Alan{41}

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let mut params_high = BTreeMap::new();
        params_high.insert("min".to_owned(), WireCell::Int(44));
        let req_high = wire_request(
            "MATCH (p:Person) WHERE p.age > $min RETURN p.name AS name",
            params_high,
            WireExecutionMode::Auto,
        );
        let (status, bytes) = post_query(app.clone(), &req_high).await;
        assert_eq!(status, StatusCode::OK);
        let decoded = decode_response(&bytes);
        assert_eq!(decoded.format_version, WIRE_VERSION);
        match decoded.body {
            WireResponseBody::Rows {
                columns,
                rows,
                stats,
            } => {
                assert_eq!(columns, vec!["name".to_owned()]);
                assert_eq!(rows.len(), 1, "only Grace (45) is > 44");
                assert_eq!(
                    stats.rows_returned, 1,
                    "stats must match the actual row count"
                );
            }
            other => panic!("expected a Rows body, got {other:?}"),
        }

        // A DIFFERENT param value must give a DIFFERENT result set — proving the param genuinely
        // reaches execution, not merely parsed-and-ignored.
        let mut params_low = BTreeMap::new();
        params_low.insert("min".to_owned(), WireCell::Int(30));
        let req_low = wire_request(
            "MATCH (p:Person) WHERE p.age > $min RETURN p.name AS name",
            params_low,
            WireExecutionMode::Auto,
        );
        let (status2, bytes2) = post_query(app, &req_low).await;
        assert_eq!(status2, StatusCode::OK);
        let decoded2 = decode_response(&bytes2);
        match decoded2.body {
            WireResponseBody::Rows { rows, stats, .. } => {
                assert_eq!(rows.len(), 3, "all three people are > 30");
                assert_eq!(stats.rows_returned, 3);
            }
            other => panic!("expected a Rows body, got {other:?}"),
        }

        drop(svc);
    }

    // ---- a CREATE then a MATCH over /query, both mode auto: the write is visible to the read ---------

    #[tokio::test]
    async fn http_post_query_core_read_write_roundtrip() {
        let path = tmp_path("http-roundtrip");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let write_req = wire_request(
            "CREATE (:Person {name: 'Zed', age: 7})",
            BTreeMap::new(),
            WireExecutionMode::Auto,
        );
        let (status, bytes) = post_query(app.clone(), &write_req).await;
        assert_eq!(status, StatusCode::OK);
        match decode_response(&bytes).body {
            WireResponseBody::Write { columns, stats, .. } => {
                assert!(
                    columns.is_empty(),
                    "a RETURN-less write projects no columns"
                );
                assert_eq!(
                    stats.rows_returned, 1,
                    "stats.rows_returned matches the actual row count carried in the body"
                )
            }
            other => panic!("expected a Write body, got {other:?}"),
        }

        let read_req = wire_request(
            "MATCH (p:Person) RETURN p.name AS name",
            BTreeMap::new(),
            WireExecutionMode::Auto,
        );
        let (status2, bytes2) = post_query(app, &read_req).await;
        assert_eq!(status2, StatusCode::OK);
        match decode_response(&bytes2).body {
            WireResponseBody::Rows { rows, stats, .. } => {
                assert_eq!(rows.len(), 1, "the write is visible to the subsequent read");
                assert_eq!(stats.rows_returned, 1);
            }
            other => panic!("expected a Rows body, got {other:?}"),
        }

        drop(svc);
    }

    // ---- the stop-gate assertion: a write via HTTP is visible through the EMBEDDED facade directly ---

    #[tokio::test]
    async fn core_embedded_and_http_post_query() {
        let path = tmp_path("http-embedded");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        // Kept around (a cheap `grax::Database` clone) so the embedded facade can read directly against
        // the SAME shared database after the HTTP write, per the checkpoint's stop-gate assertion.
        let embedded_db = db.clone();

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let write_req = wire_request(
            "CREATE (:Person {name: 'Http', age: 9})",
            BTreeMap::new(),
            WireExecutionMode::Auto,
        );
        let (status, bytes) = post_query(app, &write_req).await;
        assert_eq!(status, StatusCode::OK);
        match decode_response(&bytes).body {
            WireResponseBody::Write { .. } => {}
            other => panic!("expected a Write body, got {other:?}"),
        }

        // The SAME durable outcome, observed through the EMBEDDED facade directly.
        let rs = embedded_db
            .session()
            .run(
                "MATCH (p:Person) WHERE p.name = $n RETURN p.age AS age",
                grax::params! { "n" => "Http" },
            )
            .expect("embedded read succeeds against the same database");
        assert_eq!(
            rs.rows.len(),
            1,
            "the HTTP write is visible through the embedded facade — one shared database"
        );

        drop(svc);
    }

    // ---- Slice 14c: index DDL through POST /query, via the writer-lane dispatch job -----------------

    /// The exact 14c acceptance test: `CREATE INDEX` driven through `POST /query` produces the SAME
    /// durable registration shape as calling `Database::create_index_named` directly on an EQUIVALENT
    /// fresh database (both seeded identically). Because both databases start fresh and the index-job /
    /// index-id / generation counters start from a known base untouched by the (identical) seed, the
    /// registration ids are fresh-DB-deterministic and must agree field-for-field. Also proves a
    /// `DROP INDEX` over HTTP returns a `Ddl` body carrying the dropping/cleanup job.
    #[tokio::test]
    async fn http_query_ddl_matches_embedded_registration_outcome() {
        // Database A: the CREATE INDEX runs over HTTP.
        let path_http = tmp_path("http-ddl-http");
        let _g_http = TempPath(path_http.clone());
        let db_http = TemporaryDatabase::create(&path_http, |path| Database::create(path))
            .expect("create http db");
        seed(&db_http);
        let svc = ExecutionService::start(db_http.clone(), ServerConfig::default())
            .expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let create_req = wire_request(
            "CREATE INDEX ON :Person(name)",
            BTreeMap::new(),
            WireExecutionMode::Auto,
        );
        let (status, bytes) = post_query(app.clone(), &create_req).await;
        assert_eq!(status, StatusCode::OK, "CREATE INDEX over HTTP succeeds");
        let (http_job_id, http_index_id, http_generation, http_state) =
            match decode_response(&bytes).body {
                WireResponseBody::Ddl {
                    job_id,
                    index_id,
                    generation,
                    state,
                } => (job_id, index_id, generation, state),
                other => panic!("expected a Ddl body from CREATE INDEX, got {other:?}"),
            };
        assert_eq!(
            http_state,
            WireIndexJobState::Building,
            "a fresh CREATE INDEX registers a Building job"
        );

        // Database B: the EQUIVALENT fresh database, seeded identically, driven through the direct
        // storage registration primitive `Database::create_index_named`.
        let path_embedded = tmp_path("http-ddl-embedded");
        let _g_embedded = TempPath(path_embedded.clone());
        let db_embedded = TemporaryDatabase::create(&path_embedded, |path| Database::create(path))
            .expect("create embedded db");
        seed(&db_embedded);
        let reg = db_embedded
            .storage()
            .create_index_named("Person", "name")
            .expect("direct registration on the equivalent database");

        // The durable registration shapes agree field-for-field (both fresh-DB-deterministic).
        assert_eq!(
            http_job_id,
            reg.job_id.get(),
            "same job id as the direct registration on an equivalent fresh database"
        );
        assert_eq!(http_index_id, reg.record.index_id.get(), "same index id");
        assert_eq!(
            http_generation,
            reg.record.generation.get(),
            "same generation"
        );
        // Cross-check the embedded side is itself a Building registration (the wire `Building` above is
        // the mapping of exactly this durable state).
        assert_eq!(
            reg.record.status,
            grax_storage::JobStatus::Building,
            "the direct registration is also a Building job"
        );

        // A DROP INDEX over HTTP (on database A) returns a Ddl body carrying the dropping/cleanup job.
        let drop_req = wire_request(
            "DROP INDEX ON :Person(name)",
            BTreeMap::new(),
            WireExecutionMode::Auto,
        );
        let (drop_status, drop_bytes) = post_query(app, &drop_req).await;
        assert_eq!(drop_status, StatusCode::OK, "DROP INDEX over HTTP succeeds");
        match decode_response(&drop_bytes).body {
            WireResponseBody::Ddl { state, .. } => assert_eq!(
                state,
                WireIndexJobState::Dropping,
                "DROP INDEX registers a Dropping cleanup job"
            ),
            other => panic!("expected a Ddl body from DROP INDEX, got {other:?}"),
        }

        drop(svc);
    }

    /// A committed `DROP INDEX` can never be reported as an HTTP failure because of post-commit result
    /// construction. Before 14c, `execute_drop_index` did a SEPARATE, fallible `fetch_job` read AFTER the
    /// drop had already durably committed; a miss there turned a landed drop into an HTTP error. 14c's
    /// storage-layer atomic-capture fix (`Database::drop_index_registered`) removes that post-commit read
    /// entirely. This proves both halves: the HTTP response is a success AND the drop is durably reflected
    /// through the embedded facade (the definition is gone; the cleanup job is a Dropping job).
    #[tokio::test]
    async fn http_query_drop_index_commit_is_never_reported_as_failure() {
        let path = tmp_path("http-drop-commit");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let embedded_db = db.clone();

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        // Create the index over HTTP first (so there is something to drop).
        let (create_status, _create_bytes) = post_query(
            app.clone(),
            &wire_request(
                "CREATE INDEX ON :Person(name)",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            ),
        )
        .await;
        assert_eq!(create_status, StatusCode::OK);

        // Resolve the target ids and confirm the index is durably present before the drop.
        let (label_id, prop_id) = {
            let cat = embedded_db.storage().catalog().expect("catalog");
            (
                cat.label_id("Person")
                    .expect("label lookup")
                    .expect("Person interned"),
                cat.propkey_id("name")
                    .expect("prop lookup")
                    .expect("name interned"),
            )
        };
        {
            let view = embedded_db.storage().snapshot_read().expect("read view");
            assert!(
                view.index_definition(label_id.get(), prop_id.get())
                    .expect("definition lookup")
                    .is_some(),
                "the index is durably present before the drop"
            );
        }

        // DROP INDEX over HTTP: a success, with a Dropping cleanup job in the body.
        let (drop_status, drop_bytes) = post_query(
            app,
            &wire_request(
                "DROP INDEX ON :Person(name)",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            ),
        )
        .await;
        assert_eq!(
            drop_status,
            StatusCode::OK,
            "a committed DROP INDEX is reported as a success, never an error"
        );
        match decode_response(&drop_bytes).body {
            WireResponseBody::Ddl { state, .. } => {
                assert_eq!(state, WireIndexJobState::Dropping);
            }
            other => panic!("expected a Ddl body from DROP INDEX, got {other:?}"),
        }

        // The drop is durably reflected through the embedded facade: the logical mapping is withdrawn.
        let view = embedded_db
            .storage()
            .snapshot_read()
            .expect("read view after drop");
        assert_eq!(
            view.index_definition(label_id.get(), prop_id.get())
                .expect("definition lookup after drop"),
            None,
            "the DROP INDEX is durably reflected — the definition is withdrawn"
        );

        drop(svc);
    }

    // ---- a tiny max_response_bytes on a genuinely multi-batch read -> 500 + ResponseBufferOverflow ---

    #[tokio::test]
    async fn http_buffer_limit_returns_response_buffer_overflow() {
        let path = tmp_path("http-overflow");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed_many(&db, 1025); // SERVER_READ_BATCH_ROWS = 1024, so this forces >= 2 batches.

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let src = "MATCH (p:Person) RETURN p.name";

        // SETUP: drain the SAME query through the public ExecutionService/ServerReadHandle API
        // directly, counting batches, BEFORE exercising the HTTP path — proving genuinely multiple
        // 1024-row batches rather than merely hoping for them.
        let mut handle = svc
            .execute_read(src.into(), HashMap::new())
            .await
            .expect("direct read starts");
        let mut batch_count = 0usize;
        let mut row_count = 0usize;
        while let Some(batch) = handle.next_batch().await.expect("clean drain") {
            batch_count += 1;
            row_count += batch.into_rows().len();
        }
        assert_eq!(row_count, 1025);
        assert!(
            batch_count > 1,
            "1025 rows must force more than one 1024-row batch, got {batch_count}"
        );

        let baseline_reads = db.storage().open_read_txn_count();
        let baseline_active = svc.active_reads();
        let baseline_query_mem = svc.governor().in_use_by(MemoryOwner::Query);
        let baseline_output_mem = svc.governor().in_use_by(MemoryOwner::OutputChannel);

        // A dedicated response cap: large enough for `BufferedRowsWriter::start` with the mandatory
        // query handle and absent effective deadline, and at least `MIN_RESPONSE_BYTES`, so the
        // overflow genuinely happens while draining rows out of the verified multi-batch handle,
        // not before `next_batch()` is ever called. It remains far too small for even a single
        // ~1024-row batch (~8 bytes/row), so some `write_row` call mid-batch must overflow.
        let app = router(svc.clone(), MIN_RESPONSE_BYTES + 30);
        let req = wire_request(src, BTreeMap::new(), WireExecutionMode::Auto);
        let (status, bytes) = post_query(app, &req).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        let err = decode_error(&bytes);
        assert_eq!(
            err.message,
            ErrorCode::ResponseBufferOverflow.public_message()
        );

        // BOUNDED POLLING WAIT: the dropped handle's cancellation and the spawned blocking task's
        // cleanup are asynchronous relative to the calling task — never assert this synchronously.
        assert!(
            wait_until(|| db.storage().open_read_txn_count() == baseline_reads),
            "the overflowed read's snapshot must release back to baseline"
        );
        assert!(
            wait_until(|| svc.active_reads() == baseline_active),
            "the overflowed read's execution permit must release back to baseline"
        );
        assert!(
            wait_until(|| svc.governor().in_use_by(MemoryOwner::Query) == baseline_query_mem),
            "the overflowed read's per-query memory reservation must release back to baseline"
        );
        assert!(
            wait_until(
                || svc.governor().in_use_by(MemoryOwner::OutputChannel) == baseline_output_mem
            ),
            "the overflowed read's output-channel batch reservation must release back to baseline"
        );

        drop(svc);
    }

    // ---- supporting coverage: malformed/oversized body, NDJSON streaming, mode/class mismatch --------

    #[tokio::test]
    async fn http_malformed_body_returns_our_uniform_typed_error_not_axums_default() {
        let path = tmp_path("http-malformed");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let (status, bytes) = post_raw(app, "{not valid json".to_owned()).await;
        // Slice 14a (D2b): a malformed/unreadable REQUEST body is now a client error `400 Bad Request`
        // (a `Decode` failure), NOT the Slice-13 provisional `500`. The body text is unchanged — a
        // `Decode` still surfaces as `ErrorCode::CodecError`'s sanitized message.
        assert_eq!(status, StatusCode::BAD_REQUEST);
        // Must decode as OUR typed WireErrorResponse — never axum's own plaintext rejection body.
        let err = decode_error(&bytes);
        assert_eq!(err.message, ErrorCode::CodecError.public_message());

        drop(svc);
    }

    #[tokio::test]
    async fn http_oversized_body_bypasses_axums_default_limit_and_uses_our_error_path() {
        let path = tmp_path("http-oversized");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        // Larger than axum's own would-be default body limit (2 MiB). The handler never uses a
        // size-limiting extractor (`Bytes`/`Json<T>`), so this must reach OUR OWN decode error path,
        // never a 413/plaintext rejection from axum's `DefaultBodyLimit` machinery.
        const OVER_DEFAULT_LIMIT: usize = 3 * 1024 * 1024;
        let (status, bytes) = post_raw(app, "x".repeat(OVER_DEFAULT_LIMIT)).await;
        // Slice 14a (D2b): the oversized body is still not valid JSON, so it reaches OUR OWN `Decode`
        // path (never axum's `DefaultBodyLimit`) — now a client error `400 Bad Request`, not the
        // Slice-13 provisional `500`; the CodecError body text is unchanged.
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let err = decode_error(&bytes);
        assert_eq!(err.message, ErrorCode::CodecError.public_message());

        drop(svc);
    }

    #[tokio::test]
    async fn http_stream() {
        const ROW_COUNT: u64 = 2050;

        let path = tmp_path("http-stream");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed_many(&db, ROW_COUNT); // > SERVER_READ_BATCH_ROWS, so the read is genuinely multi-batch.
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let req = wire_request(
            "MATCH (p:Person) RETURN p.name AS name",
            BTreeMap::new(),
            WireExecutionMode::Auto,
        );
        let ndjson_req = WireRequest {
            framing: WireFramingPreference::Ndjson,
            ..req
        };
        let response = post_query_response(app, &ndjson_req).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .expect("content type"),
            "application/x-ndjson"
        );
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("the successful stream collects cleanly");
        let text = std::str::from_utf8(&bytes).expect("NDJSON is UTF-8");
        assert!(text.ends_with('\n'), "every record is newline-terminated");
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(
            lines.len(),
            ROW_COUNT as usize + 2,
            "header + one record per row + stats"
        );

        match from_json::<WireNdjsonRecord>(lines[0]).expect("decode header record") {
            WireNdjsonRecord::Header(header) => {
                assert_eq!(header.format_version, WIRE_VERSION);
                assert_eq!(header.columns, vec!["name".to_owned()]);
            }
            other => panic!("line 1 must be a header record, got {other:?}"),
        }

        let mut names = BTreeSet::new();
        for line in &lines[1..=ROW_COUNT as usize] {
            match from_json::<WireNdjsonRecord>(line).expect("decode row record") {
                WireNdjsonRecord::Row(row) => {
                    assert_eq!(row.values.len(), 1);
                    match row.values.into_iter().next().expect("one value") {
                        WireCell::Str(name) => {
                            names.insert(name);
                        }
                        other => {
                            panic!("the native string property must round-trip, got {other:?}")
                        }
                    }
                }
                other => panic!("expected a row record, got {other:?}"),
            }
        }
        assert_eq!(names.len(), ROW_COUNT as usize, "every row was streamed");
        assert!(
            names.contains("p1024"),
            "a sample value from the second engine batch round-trips natively"
        );

        match from_json::<WireNdjsonRecord>(lines.last().expect("terminal line"))
            .expect("decode terminal record")
        {
            WireNdjsonRecord::Terminal(envelope) => match envelope.body {
                WireTerminalBody::Clean { stats } => {
                    assert_eq!(stats.rows_returned, ROW_COUNT)
                }
                other => panic!("expected a Clean terminal body, got {other:?}"),
            },
            other => panic!("the final line must be a terminal, got {other:?}"),
        }

        drop(svc);
    }

    #[tokio::test]
    async fn disconnect_frees_execution_unit() {
        // Four engine batches with a capacity-1 channel: priming receives/holds batch 1, batch 2 fills
        // the channel, and the producer blocks publishing batch 3 until dropping the response closes it.
        const ROW_COUNT: u64 = 3073;

        let path = tmp_path("http-disconnect");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed_many(&db, ROW_COUNT);
        let config = ServerConfig {
            max_read_concurrency: 1,
            max_inflight_reads: 1,
            batch_channel_capacity: 1,
            ..ServerConfig::default()
        };
        let svc = ExecutionService::start(db.clone(), config).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let baseline_active = svc.active_reads();
        let baseline_query_mem = svc.governor().in_use_by(MemoryOwner::Query);
        let baseline_output_mem = svc.governor().in_use_by(MemoryOwner::OutputChannel);
        let baseline_snapshots = db.storage().open_read_txn_count();

        let request = WireRequest {
            framing: WireFramingPreference::Ndjson,
            ..wire_request(
                "MATCH (p:Person) RETURN p.name AS name",
                BTreeMap::new(),
                WireExecutionMode::Read,
            )
        };
        let response = post_query_response(app, &request).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .expect("content type"),
            "application/x-ndjson"
        );

        assert!(
        wait_until(|| {
            svc.active_reads() > baseline_active
                && db.storage().open_read_txn_count() > baseline_snapshots
                && svc.governor().in_use_by(MemoryOwner::Query) > baseline_query_mem
                && svc.governor().in_use_by(MemoryOwner::OutputChannel) > baseline_output_mem
        }),
        "the undrained body must retain the active producer, snapshot, admission, and output charges"
    );
        let inflight_err = svc
            .execute_read(
                "MATCH (p:Person) RETURN p.name LIMIT 1".into(),
                HashMap::new(),
            )
            .await
            .err()
            .expect("the live response holds the only inflight admission slot");
        assert!(
            matches!(inflight_err, ServerReadError::AdmissionFull),
            "got {inflight_err:?}"
        );

        // Model an immediate client disconnect: never drain even the primed frame.
        drop(response);

        assert!(
            wait_until(|| svc.active_reads() == baseline_active),
            "dropping the body cancels the producer and releases its execution permit"
        );
        assert!(
            wait_until(|| db.storage().open_read_txn_count() == baseline_snapshots),
            "dropping the body releases the storage snapshot"
        );
        assert!(
            wait_until(|| svc.governor().in_use_by(MemoryOwner::Query) == baseline_query_mem),
            "dropping the body releases the Query admission reservation"
        );
        assert!(
            wait_until(|| {
                svc.governor().in_use_by(MemoryOwner::OutputChannel) == baseline_output_mem
            }),
            "dropping the body releases channel-slot and owned-batch OutputChannel charges"
        );

        // The only inflight slot also returned: a follow-up read admits and completes.
        let mut followup = svc
            .execute_read(
                "MATCH (p:Person) RETURN p.name LIMIT 1".into(),
                HashMap::new(),
            )
            .await
            .expect("the inflight slot returned after disconnect");
        assert_eq!(drain(&mut followup).await, 1);

        drop(svc);
    }

    #[tokio::test]
    async fn slow_client_reclaim() {
        // Four engine batches with a capacity-1 channel: response priming owns batch 1, batch 2 remains
        // queued, and the producer waits to publish batch 3. Nobody takes the body, so the response
        // releases its read.
        const ROW_COUNT: u64 = 3073;
        const SLOW_CLIENT_TIMEOUT: Duration = Duration::from_millis(50);

        let path = tmp_path("http-slow-client");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        // Stop+join the background index scheduler before any snapshot baseline: its periodic
        // catalog-scan tick opens its own counted read snapshot, racing the exact `open_read_txn_count()`
        // assertions below under load (durability.md §5; 21c-S18 bound #4). No index/DDL work here.
        db.begin_shutdown();
        db.join().unwrap();
        seed_many(&db, ROW_COUNT);
        let config = ServerConfig {
            max_read_concurrency: 1,
            max_inflight_reads: 1,
            batch_channel_capacity: 1,
            slow_client_timeout: SLOW_CLIENT_TIMEOUT,
            ..ServerConfig::default()
        };
        let svc = ExecutionService::start(db.clone(), config).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let baseline_active = svc.active_reads();
        let baseline_queue_depth = svc.read_queue_depth();
        let baseline_query_mem = svc.governor().in_use_by(MemoryOwner::Query);
        let baseline_output_mem = svc.governor().in_use_by(MemoryOwner::OutputChannel);
        let baseline_total_mem = svc.governor().in_use();
        let baseline_snapshots = db.storage().open_read_txn_count();

        let request = WireRequest {
            framing: WireFramingPreference::Ndjson,
            ..wire_request(
                "MATCH (p:Person) RETURN p.name AS name",
                BTreeMap::new(),
                WireExecutionMode::Read,
            )
        };
        let response = post_query_response(app, &request).await;
        assert_eq!(response.status(), StatusCode::OK);

        // The response stays alive and undrained: the producer's permit and snapshot, the inflight
        // slot and every charge come back.
        assert!(
            wait_until_running(|| {
                svc.active_reads() == baseline_active
                    && db.storage().open_read_txn_count() == baseline_snapshots
                    && svc.governor().in_use() == baseline_total_mem
            })
            .await,
            "the stalled response still holds its read"
        );
        assert_eq!(svc.read_queue_depth(), baseline_queue_depth);
        assert_eq!(
            svc.governor().in_use_by(MemoryOwner::Query),
            baseline_query_mem
        );
        assert_eq!(
            svc.governor().in_use_by(MemoryOwner::OutputChannel),
            baseline_output_mem
        );
        let mut followup = svc
            .execute_read(
                "MATCH (p:Person) RETURN p.name LIMIT 1".into(),
                HashMap::new(),
            )
            .await
            .expect("the released response returns the inflight admission slot");
        assert_eq!(drain(&mut followup).await, 1);

        // What is left of the response says that it was cut.
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("the released response still ends with a terminal record");
        let text = std::str::from_utf8(&bytes).expect("NDJSON is UTF-8");
        let last = text.lines().last().expect("a terminal record");
        assert!(
            matches!(
                from_json::<WireNdjsonRecord>(last).expect("decode the final record"),
                WireNdjsonRecord::Terminal(envelope) if matches!(
                    envelope.body,
                    WireTerminalBody::Reason { reason: WireTerminalReason::Cancelled, .. }
                )
            ),
            "a stalled read ends cancelled, got {last}"
        );

        drop(svc);
    }

    /// A read handle nobody else watches is cancelled by its producer once its row channel has stayed
    /// full for the client limit, and never ends as complete.
    async fn direct_consumer_gets_no_clean_end(rows: u64, batches_taken: usize) {
        let path = tmp_path("direct-slow-consumer");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        db.begin_shutdown();
        db.join().unwrap();
        seed_many(&db, rows);
        let config = ServerConfig {
            batch_channel_capacity: 1,
            slow_client_timeout: Duration::from_millis(50),
            ..ServerConfig::default()
        };
        let svc = ExecutionService::start(db.clone(), config).expect("start service");
        let baseline_snapshots = db.storage().open_read_txn_count();
        let mut handle = svc
            .execute_read("MATCH (p:Person) RETURN p.name".into(), HashMap::new())
            .await
            .expect("the read starts");
        for _ in 0..batches_taken {
            assert!(handle.next_batch().await.expect("a batch").is_some());
        }

        assert!(
            wait_until(|| {
                svc.active_reads() == 0 && db.storage().open_read_txn_count() == baseline_snapshots
            }),
            "the producer must give up on its own"
        );
        let error = loop {
            match handle.next_batch().await {
                Ok(Some(_)) => {}
                Ok(None) => panic!("a read that was cut ended as complete"),
                Err(error) => break error,
            }
        };
        assert_eq!(error.code(), ErrorCode::Cancelled, "{error:?}");
    }

    #[tokio::test]
    async fn a_direct_consumer_that_stops_midway_gets_no_clean_end() {
        direct_consumer_gets_no_clean_end(3073, 0).await;
    }

    #[tokio::test]
    async fn a_direct_consumer_that_stops_before_the_final_batch_gets_no_clean_end() {
        direct_consumer_gets_no_clean_end(2049, 1).await;
    }

    #[tokio::test]
    async fn slow_client_on_final_batch_aborts_not_clean_eof() {
        // Exactly three engine batches with a capacity-1 channel: priming owns batch 1, batch 2 fills the
        // channel, and the exhausted final batch 3 waits to be sent. Nobody takes the body, so the
        // response releases its read and ends with a `cancelled` terminal, never a clean one. The same
        // for a producer that gives up by itself on a handle consumed directly is
        // `a_direct_consumer_that_stops_before_the_final_batch_gets_no_clean_end`.
        const ROW_COUNT: u64 = 2049;
        const SLOW_CLIENT_TIMEOUT: Duration = Duration::from_millis(50);

        let path = tmp_path("http-slow-final");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        // Stop+join the background index scheduler before any snapshot baseline: its periodic
        // catalog-scan tick opens its own counted read snapshot, racing the exact `open_read_txn_count()`
        // assertions below under load (durability.md §5; 21c-S18 bound #4). No index/DDL work here.
        db.begin_shutdown();
        db.join().unwrap();
        seed_many(&db, ROW_COUNT);
        let config = ServerConfig {
            max_read_concurrency: 1,
            max_inflight_reads: 1,
            batch_channel_capacity: 1,
            slow_client_timeout: SLOW_CLIENT_TIMEOUT,
            ..ServerConfig::default()
        };
        let svc = ExecutionService::start(db.clone(), config).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let baseline_active = svc.active_reads();
        let baseline_query_mem = svc.governor().in_use_by(MemoryOwner::Query);
        let baseline_output_mem = svc.governor().in_use_by(MemoryOwner::OutputChannel);
        let baseline_snapshots = db.storage().open_read_txn_count();

        let request = WireRequest {
            framing: WireFramingPreference::Ndjson,
            ..wire_request(
                "MATCH (p:Person) RETURN p.name AS name",
                BTreeMap::new(),
                WireExecutionMode::Read,
            )
        };
        let response = post_query_response(app, &request).await;
        if response.status() != StatusCode::OK {
            let status = response.status();
            let body = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("collect refusal body");
            panic!("{status}: {}", String::from_utf8_lossy(&body));
        }

        // Do not poll the body until the response has released its read and the producer has exited.
        assert!(
            wait_until_running(|| {
                svc.active_reads() == baseline_active
                    && db.storage().open_read_txn_count() == baseline_snapshots
            })
            .await,
            "the final-batch timeout must reclaim the producer before body collection resumes"
        );

        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("S3a-c Story 16: the stream now completes with a bounded terminal record");
        let text = std::str::from_utf8(&bytes).expect("NDJSON is UTF-8");
        let last = text.lines().last().expect("at least a terminal record");
        match from_json::<WireNdjsonRecord>(last).expect("decode the final record") {
            WireNdjsonRecord::Terminal(envelope) => match envelope.body {
                WireTerminalBody::Reason { reason, .. } => assert_eq!(
                    reason,
                    WireTerminalReason::Cancelled,
                    "the released read says it was cancelled"
                ),
                other => panic!(
                    "a timed-out final batch must never yield clean stats/EOF, got {other:?}"
                ),
            },
            other => panic!("the final line must be a terminal record, got {other:?}"),
        }

        assert!(
            wait_until_running(
                || svc.governor().in_use_by(MemoryOwner::Query) == baseline_query_mem
            )
            .await,
            "the ended body must release the Query admission reservation"
        );
        assert!(
            wait_until_running(|| {
                svc.governor().in_use_by(MemoryOwner::OutputChannel) == baseline_output_mem
            })
            .await,
            "the ended body must release channel-slot and owned-batch OutputChannel \
             charges"
        );
        assert_eq!(svc.active_reads(), baseline_active);
        assert_eq!(db.storage().open_read_txn_count(), baseline_snapshots);

        drop(svc);
    }

    #[tokio::test]
    async fn rowbatch_reservation_lifetime() {
        // Four engine batches with a capacity-1 channel: priming owns batch 1, batch 2 fills the
        // channel, and the producer waits to publish batch 3. Pulling only the joined header+first-row
        // frame leaves batch 1 current in the body and batch 2 queued in the channel.
        const ROW_COUNT: u64 = 3073;

        let path = tmp_path("rowbatch-reservation-lifetime");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        // Stop+join the background index scheduler before any snapshot baseline: its periodic
        // catalog-scan tick opens its own counted read snapshot, racing the exact `open_read_txn_count()`
        // assertions below under load (durability.md §5; 21c-S18 bound #4). No index/DDL work here.
        db.begin_shutdown();
        db.join().unwrap();
        seed_many(&db, ROW_COUNT);
        let config = ServerConfig {
            max_read_concurrency: 1,
            max_inflight_reads: 1,
            batch_channel_capacity: 1,
            ..ServerConfig::default()
        };
        let svc = ExecutionService::start(db.clone(), config).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let baseline_active = svc.active_reads();
        let baseline_output_mem = svc.governor().in_use_by(MemoryOwner::OutputChannel);
        let baseline_snapshots = db.storage().open_read_txn_count();

        // Measure this exact configuration's channel-slot-only charge through a zero-row control. Once
        // its producer has exited, the still-live handle owns the admission slot reservation but no
        // RowBatch payload reservation. This avoids naming the crate-private ServerReadMessage type
        // while still establishing the exact slot amount used by the real admission path.
        let mut empty_control = svc
            .execute_read(
                "MATCH (p:Person) RETURN p.name AS name LIMIT 0".into(),
                HashMap::new(),
            )
            .await
            .expect("zero-row control starts");
        assert!(
            wait_until(|| {
                svc.active_reads() == baseline_active
                    && db.storage().open_read_txn_count() == baseline_snapshots
            }),
            "the zero-row control producer must finish while its handle retains admission"
        );
        let channel_slot_only = svc
            .governor()
            .in_use_by(MemoryOwner::OutputChannel)
            .checked_sub(baseline_output_mem)
            .expect("the live control cannot reduce OutputChannel usage below baseline");
        assert!(
            channel_slot_only > 0,
            "capacity 1 must reserve a nonzero channel-slot amount"
        );
        assert!(
            empty_control
                .next_batch()
                .await
                .expect("zero-row control terminal is clean")
                .is_none(),
            "the control must own no RowBatch payload"
        );
        assert!(
            wait_until(|| {
                svc.governor().in_use_by(MemoryOwner::OutputChannel) == baseline_output_mem
            }),
            "consuming the zero-row control terminal must return OutputChannel usage to baseline"
        );
        drop(empty_control);

        let request = WireRequest {
            framing: WireFramingPreference::Ndjson,
            ..wire_request(
                "MATCH (p:Person) RETURN p.name AS name",
                BTreeMap::new(),
                WireExecutionMode::Read,
            )
        };
        let mut response = post_query_response(app, &request).await;
        assert_eq!(response.status(), StatusCode::OK);

        // Pull exactly one DATA frame. Priming joined the header and first row into this frame, and the
        // body deliberately retains its current RowBatch after yielding it.
        let primed_frame = response
            .body_mut()
            .frame()
            .await
            .expect("the primed frame exists")
            .expect("the primed frame is successful");
        let primed_data = match primed_frame.into_data() {
            Ok(data) => data,
            Err(_) => panic!("the primed frame must be a DATA frame"),
        };
        assert_eq!(
            std::str::from_utf8(&primed_data)
                .expect("primed NDJSON is UTF-8")
                .lines()
                .count(),
            2,
            "the single primed frame contains exactly the header and first row"
        );

        // PHASE 1: the response is alive, well within its client limit. Its OutputChannel delta must be
        // strictly greater than the independently-observed slot-only delta: the difference is retained
        // owned-RowBatch payload (current and/or queued).
        assert!(
            wait_until(|| {
                svc.governor().in_use_by(MemoryOwner::OutputChannel)
                    > baseline_output_mem + channel_slot_only
            }),
            "the live response must retain payload bytes above the channel-slot-only charge"
        );
        let retained_output_delta = svc
            .governor()
            .in_use_by(MemoryOwner::OutputChannel)
            .checked_sub(baseline_output_mem)
            .expect("the live response cannot reduce OutputChannel usage below baseline");
        assert!(
            retained_output_delta > channel_slot_only,
            "retained OutputChannel delta ({retained_output_delta}) must exceed the measured \
         channel-slot-only delta ({channel_slot_only})"
        );

        // PHASE 2: dropping the body drops both the current and queued owned batches plus the handle's
        // admission lease. Every OutputChannel charge must return exactly to the original baseline.
        drop(response);
        assert!(
        wait_until(|| {
            svc.governor().in_use_by(MemoryOwner::OutputChannel) == baseline_output_mem
        }),
        "dropping the response must release every batch payload and the channel-slot reservation"
    );
        assert!(
            wait_until(|| {
                svc.active_reads() == baseline_active
                    && db.storage().open_read_txn_count() == baseline_snapshots
            }),
            "dropping the response ends the producer"
        );

        drop(svc);
    }

    #[tokio::test]
    async fn http_stream_rejects_an_oversize_single_value() {
        const MAX_BATCH_BYTES: usize = 128;
        const OVERSIZE_VALUE_BYTES: usize = 512;

        let path = tmp_path("http-stream-oversize-value");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let long_value = "x".repeat(OVERSIZE_VALUE_BYTES);
        let w = db.storage().begin_write().expect("begin seed write");
        let person = w.intern_label("Person").expect("intern label");
        let name = w.intern_propkey("name").expect("intern property");
        let mut props = PropMap::new();
        props.insert(name, Value::Str(long_value.clone()));
        w.create_node(vec![person], props)
            .expect("create seeded node");
        w.commit().expect("commit seed");

        // Verify the newline-inclusive arithmetic used to select the cap: the header comfortably fits,
        // while the first row containing the seeded value cannot fit as one capped NDJSON record.
        let header_record = WireNdjsonRecord::Header(WireNdjsonHeader {
            format_version: WIRE_VERSION,
            columns: vec!["value".to_owned()],
        });
        let row_record = WireNdjsonRecord::Row(WireNdjsonRow {
            values: vec![WireCell::Str(long_value)],
        });
        let header_bytes = to_json(&header_record)
            .expect("encode header arithmetic")
            .len()
            + 1;
        let row_bytes = to_json(&row_record).expect("encode row arithmetic").len() + 1;
        assert!(
            header_bytes < MAX_BATCH_BYTES,
            "newline-inclusive header length {header_bytes} must fit below cap {MAX_BATCH_BYTES}"
        );
        assert!(
            row_bytes > MAX_BATCH_BYTES,
            "newline-inclusive row length {row_bytes} must exceed cap {MAX_BATCH_BYTES}"
        );

        let config = ServerConfig {
            max_batch_bytes: MAX_BATCH_BYTES,
            ..ServerConfig::default()
        };
        let svc = ExecutionService::start(db.clone(), config).expect("start service");
        assert_eq!(svc.max_batch_bytes(), MAX_BATCH_BYTES);
        let app = router(svc.clone(), 1_000_000);
        let request = WireRequest {
            framing: WireFramingPreference::Ndjson,
            ..wire_request(
                "MATCH (p:Person) RETURN p.name AS value",
                BTreeMap::new(),
                WireExecutionMode::Read,
            )
        };

        let response = post_query_response(app, &request).await;
        assert_eq!(
            response.status(),
            http_status_for(ErrorCode::ResponseBufferOverflow),
            "the oversize first row must fail during priming before a 200 response exists"
        );
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .expect("error content type"),
            "application/json",
            "the response must be the typed pre-stream error, not an NDJSON stream"
        );
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect typed error body");
        let err = decode_error(&bytes);
        assert_eq!(err.format_version, WIRE_VERSION);
        assert_eq!(
            err.message,
            ErrorCode::ResponseBufferOverflow.public_message()
        );

        // The producer holds its database share until just before it returns its permit.
        assert!(
            wait_until(|| svc.active_reads() == 0),
            "the abandoned read ends its producer"
        );
        drop(svc);
    }

    #[tokio::test]
    async fn http_ndjson_non_read_is_one_response_envelope_line() {
        let path = tmp_path("http-ndjson-write");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let request = WireRequest {
            framing: WireFramingPreference::Ndjson,
            ..wire_request(
                "CREATE (:Person {name: 'Ndjson', age: 1})",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            )
        };
        let response = post_query_response(app, &request).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .expect("content type"),
            "application/x-ndjson"
        );
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect one-record response");
        let text = std::str::from_utf8(&bytes).expect("valid UTF-8");
        assert!(text.ends_with('\n'));
        assert_eq!(text.lines().count(), 1, "non-read outcome is one record");
        let decoded: WireResponse =
            from_json(text.trim_end_matches('\n')).expect("decode response envelope");
        assert!(
            matches!(decoded.body, WireResponseBody::Write { .. }),
            "the NDJSON record is the same WireResponse envelope"
        );

        drop(svc);
    }

    /// Slice 14b — server-enforced classification cannot be bypassed by the client-supplied mode: an
    /// explicit `read` mode rejects a write (and a `PROFILE`-wrapped write, whose effective class is
    /// `Write`) with the SAME typed rejection the direct `execute_read` gives, and no mutation occurs.
    /// This is the security property of server-side classification: no mode routes a mutation
    /// to the read executor. (Supersedes the pre-14b
    /// `http_mode_read_on_write_and_mode_write_on_read_reproduce_the_direct_rejection` test, whose
    /// write-mode-on-read half is now a SUCCESS — covered positively by `http_query_modes` — since
    /// `write` mode permits reads.)
    #[tokio::test]
    async fn query_mode_cannot_bypass_classification() {
        let path = tmp_path("http-mode-no-bypass");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let baseline_nodes = db.storage().node_count().unwrap();

        // Ground truth: the direct, already-tested typed rejection this adapter must reproduce exactly.
        let direct_read_err = svc
            .execute_read(
                "CREATE (:Person {name: 'X', age: 1})".into(),
                HashMap::new(),
            )
            .await
            .err()
            .expect("execute_read rejects a write statement directly");

        let app = router(svc.clone(), 1_000_000);

        // (a) a plain write under `read` mode → rejected by classification (400), message reproduces the
        //     direct rejection exactly.
        let write_under_read = wire_request(
            "CREATE (:Person {name: 'X', age: 1})",
            BTreeMap::new(),
            WireExecutionMode::Read,
        );
        let (status, bytes) = post_query(app.clone(), &write_under_read).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            decode_error(&bytes).message,
            direct_read_err.code().public_message()
        );

        // (b) a PROFILE-WRAPPED write under `read` mode → its effective class is `Write` (PROFILE inherits
        //     the wrapped statement's class), so it is rejected by the SAME classification check, never
        //     reclassified as a (would-be-bypassable) modifier. Same 400 / same message.
        let profile_write_under_read = wire_request(
            "PROFILE CREATE (:Person {name: 'Y', age: 2})",
            BTreeMap::new(),
            WireExecutionMode::Read,
        );
        let (status_b, bytes_b) = post_query(app, &profile_write_under_read).await;
        assert_eq!(status_b, StatusCode::BAD_REQUEST);
        assert_eq!(
            decode_error(&bytes_b).message,
            direct_read_err.code().public_message()
        );

        // Neither attempt reached the write lane: the graph is unchanged.
        assert_eq!(
            db.storage().node_count().unwrap(),
            baseline_nodes,
            "a write/PROFILE-write rejected under read mode must never mutate the graph"
        );

        drop(svc);
    }

    /// Slice 14b — the three request modes over HTTP with server-enforced parsed classification: a read
    /// succeeds under `read`/`write`/`auto`; a write succeeds under `write`/`auto`; and — the Slice-14b
    /// change — a read succeeds under `write` mode (`write` permits reads). `auto` routes purely by the
    /// statement's own class.
    #[tokio::test]
    async fn http_query_modes() {
        let path = tmp_path("http-query-modes");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let read_stmt = "MATCH (p:Person) RETURN p.age";

        // A read succeeds under every mode that admits it — read, write (Slice 14b), and auto — each
        // returning a `Rows` body.
        for mode in [
            WireExecutionMode::Read,
            WireExecutionMode::Write,
            WireExecutionMode::Auto,
        ] {
            let (status, bytes) =
                post_query(app.clone(), &wire_request(read_stmt, BTreeMap::new(), mode)).await;
            assert_eq!(status, StatusCode::OK, "read under {mode:?} should succeed");
            assert!(
                matches!(decode_response(&bytes).body, WireResponseBody::Rows { .. }),
                "read under {mode:?} should return a Rows body"
            );
        }

        // A write succeeds under `write` and `auto`, returning a `Write` body and durably mutating.
        for (mode, name) in [
            (WireExecutionMode::Write, "WriteMode"),
            (WireExecutionMode::Auto, "AutoMode"),
        ] {
            let before = db.storage().node_count().unwrap();
            let stmt = format!("CREATE (:Person {{name: '{name}', age: 7}})");
            let (status, bytes) =
                post_query(app.clone(), &wire_request(&stmt, BTreeMap::new(), mode)).await;
            assert_eq!(
                status,
                StatusCode::OK,
                "write under {mode:?} should succeed"
            );
            assert!(
                matches!(decode_response(&bytes).body, WireResponseBody::Write { .. }),
                "write under {mode:?} should return a Write body"
            );
            assert_eq!(
                db.storage().node_count().unwrap(),
                before + 1,
                "write under {mode:?} durably created one node"
            );
        }

        drop(svc);
    }

    /// Slice 14e — `GET /health` reports the service lifecycle state plus its live introspection counters,
    /// read straight from the shared `ExecutionService`. Asserts every field this endpoint exposes for a
    /// freshly-started, idle service (the precedent service-level test does not cover the governor identity
    /// or the config fingerprint, so this asserts them directly). Also proves the counters move: a health
    /// probe after a durable write still reports an idle service (the write completed), with the graph
    /// reflecting the mutation.
    #[tokio::test]
    async fn http_health() {
        let path = tmp_path("http-health");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let config = ServerConfig::default();
        let expected_fingerprint = config.fingerprint();
        let svc = ExecutionService::start(db.clone(), config).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let (status, bytes) = get_health(app.clone()).await;
        assert_eq!(status, StatusCode::OK);
        let health: WireHealthResponse =
            from_json(std::str::from_utf8(&bytes).expect("valid utf8"))
                .expect("decode WireHealthResponse");

        assert_eq!(health.format_version, WIRE_VERSION);
        assert_eq!(health.state, WireServiceState::Running);
        assert_eq!(
            health.active_reads, 0,
            "an idle service has no in-flight reads"
        );
        assert_eq!(
            health.active_writes, 0,
            "an idle service has no in-flight writes"
        );
        assert_eq!(
            health.read_queue_depth, 0,
            "an idle service has an empty read admission queue"
        );
        assert_eq!(
            health.scheduler_id,
            db.scheduler_id(),
            "health reports the database's single shared scheduler identity"
        );
        assert_eq!(
            health.config_fingerprint, expected_fingerprint,
            "health reports the validated config's fingerprint"
        );
        assert_eq!(
            health.reserved_bytes,
            svc.reserved_bytes() as u64,
            "health reports the shared governor's currently-reserved bytes"
        );
        assert_eq!(
            health.capabilities,
            expected_live_capabilities(),
            "HTTP Health advertises the exact truthful S3a-d production baseline"
        );

        // A completed write leaves the service idle again; health still reports Running / zero in-flight.
        let write = wire_request(
            "CREATE (:Person {name: 'HealthWrite', age: 1})",
            BTreeMap::new(),
            WireExecutionMode::Auto,
        );
        let (wstatus, _) = post_query(app.clone(), &write).await;
        assert_eq!(wstatus, StatusCode::OK);
        let (status2, bytes2) = get_health(app).await;
        assert_eq!(status2, StatusCode::OK);
        let health2: WireHealthResponse =
            from_json(std::str::from_utf8(&bytes2).expect("valid utf8"))
                .expect("decode WireHealthResponse");
        assert_eq!(health2.state, WireServiceState::Running);
        assert_eq!(
            health2.active_writes, 0,
            "the write completed, so the service is idle again"
        );

        drop(svc);
    }

    // -------------------------------------------------------------------------------------------------
    // 8. Slice 14a: the exhaustive ErrorCode -> HTTP status mapping, malformed-request survival, the
    //    Committed commit-truthfulness fallback, and the router() response-cap floor.
    // -------------------------------------------------------------------------------------------------

    /// The exact `ErrorCode` -> HTTP status table (Design Decision D2), proven exhaustively over all 42
    /// variants via a literal `[(ErrorCode, StatusCode); 42]` array (the same convention as
    /// `grax-query`'s `error_code_variants_are_exhaustive_and_stable`), PLUS the "different semantics
    /// must not collapse" property: codes with genuinely different meanings land on distinct statuses,
    /// so a parity test can never silently accept two equally-wrong mappings. The array order mirrors
    /// the `ErrorCode` enum declaration order.
    /// The INDEPENDENT HTTP expectation helper (Slice 14a). Its `[(ErrorCode, StatusCode); 42]` table is
    /// authored here directly and is NEVER derived from `grpc_code_for` (nor vice versa). The standalone
    /// `#[test]` wrapper below and the canonical `error_mapping` alias both invoke it.
    fn assert_http_error_mapping_independent() {
        let table: [(ErrorCode, StatusCode); 42] = [
            (ErrorCode::SyntaxError, StatusCode::BAD_REQUEST),
            (ErrorCode::UnsupportedStatement, StatusCode::BAD_REQUEST),
            (ErrorCode::UnsupportedVersion, StatusCode::BAD_REQUEST),
            (ErrorCode::ResourceLimit, StatusCode::SERVICE_UNAVAILABLE),
            (ErrorCode::UndefinedVariable, StatusCode::BAD_REQUEST),
            (ErrorCode::UnknownFunction, StatusCode::BAD_REQUEST),
            (ErrorCode::InvalidQuery, StatusCode::BAD_REQUEST),
            (ErrorCode::UnknownParameter, StatusCode::BAD_REQUEST),
            (ErrorCode::InvalidArgument, StatusCode::BAD_REQUEST),
            (ErrorCode::TypeError, StatusCode::BAD_REQUEST),
            (ErrorCode::DdlRequiresAutoCommit, StatusCode::BAD_REQUEST),
            (ErrorCode::RequestTooLarge, StatusCode::PAYLOAD_TOO_LARGE),
            (ErrorCode::WriteTooLarge, StatusCode::PAYLOAD_TOO_LARGE),
            (
                ErrorCode::ArithmeticOverflow,
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (ErrorCode::CapacityError, StatusCode::INTERNAL_SERVER_ERROR),
            (ErrorCode::Cancelled, StatusCode::SERVICE_UNAVAILABLE),
            (ErrorCode::DeadlineExceeded, StatusCode::GATEWAY_TIMEOUT),
            (ErrorCode::Busy, StatusCode::TOO_MANY_REQUESTS),
            (ErrorCode::DatabaseBusy, StatusCode::SERVICE_UNAVAILABLE),
            (ErrorCode::SchedulerAlreadyRunning, StatusCode::CONFLICT),
            (
                ErrorCode::SchedulerPanicked,
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (ErrorCode::AlreadyServing, StatusCode::CONFLICT),
            (
                ErrorCode::InvalidConfiguration,
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                ErrorCode::UnsupportedFile,
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                ErrorCode::MigrationRequired,
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (ErrorCode::IoError, StatusCode::INTERNAL_SERVER_ERROR),
            (ErrorCode::CodecError, StatusCode::INTERNAL_SERVER_ERROR),
            (ErrorCode::Corruption, StatusCode::INTERNAL_SERVER_ERROR),
            (ErrorCode::NodeNotFound, StatusCode::NOT_FOUND),
            (ErrorCode::EdgeNotFound, StatusCode::NOT_FOUND),
            (ErrorCode::MissingEndpoint, StatusCode::BAD_REQUEST),
            (ErrorCode::NodeHasEdges, StatusCode::CONFLICT),
            (ErrorCode::IndexEncodingError, StatusCode::BAD_REQUEST),
            (ErrorCode::IndexAlreadyExists, StatusCode::CONFLICT),
            (ErrorCode::IndexNotFound, StatusCode::NOT_FOUND),
            (ErrorCode::IndexJobNotFound, StatusCode::NOT_FOUND),
            (ErrorCode::InternalError, StatusCode::INTERNAL_SERVER_ERROR),
            (
                ErrorCode::ResponseBufferOverflow,
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (ErrorCode::SchedulerStopped, StatusCode::CONFLICT),
            (
                ErrorCode::StorageUnavailable,
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (ErrorCode::NotPermitted, StatusCode::FORBIDDEN),
            (ErrorCode::OutcomeUnknown, StatusCode::INTERNAL_SERVER_ERROR),
        ];
        assert_eq!(table.len(), 42, "the mapping must cover exactly 42 codes");

        for (code, expected) in table {
            assert_eq!(
                http_status_for(code),
                expected,
                "{code:?} must map to {expected}"
            );
        }

        // Different semantics must NOT collapse onto one equally-wrong status.
        assert_ne!(
            http_status_for(ErrorCode::Busy),
            http_status_for(ErrorCode::DatabaseBusy),
            "client-retryable Busy (429) must not collapse into server-side DatabaseBusy (503)"
        );
        assert_eq!(
            http_status_for(ErrorCode::Busy),
            StatusCode::TOO_MANY_REQUESTS
        );
        assert_eq!(
            http_status_for(ErrorCode::DatabaseBusy),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_ne!(
            http_status_for(ErrorCode::Cancelled),
            http_status_for(ErrorCode::DeadlineExceeded),
            "Cancelled (503) must not collapse into DeadlineExceeded (504)"
        );
        assert_eq!(
            http_status_for(ErrorCode::Cancelled),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            http_status_for(ErrorCode::DeadlineExceeded),
            StatusCode::GATEWAY_TIMEOUT
        );
    }

    /// The standalone HTTP mapping test (unchanged behavior; the body moved into the shared independent
    /// helper so the canonical `error_mapping` alias can run BOTH mappings).
    #[test]
    fn http_error_mapping_is_exhaustive_and_distinguishes_semantics() {
        assert_http_error_mapping_independent();
    }

    // -------------------------------------------------------------------------------------------------
    // 8b. The exact gRPC surface (Run/Schema/Health/Cancel) and the independent exhaustive
    //     `ErrorCode` -> `tonic::Code` mapping, plus the canonical `error_mapping` alias over both.
    // -------------------------------------------------------------------------------------------------

    /// The INDEPENDENT expected gRPC mapping — a WILDCARD-FREE `match` authored directly from gRPC status
    /// semantics (decision D8). It MUST NOT call `grpc_code_for`/`http_status_for` or derive its codes
    /// from any production mapping. Being wildcard-free makes it a change detector: a future 40th
    /// `ErrorCode` variant fails to compile this match until it is consciously classified here, so a new
    /// code can never slip through unchecked (unlike a fixed-length array).
    fn expected_grpc_code(code: ErrorCode) -> tonic::Code {
        use tonic::Code;
        match code {
            ErrorCode::SyntaxError => Code::InvalidArgument,
            ErrorCode::UnsupportedStatement => Code::Unimplemented,
            ErrorCode::UnsupportedVersion => Code::FailedPrecondition,
            ErrorCode::ResourceLimit => Code::ResourceExhausted,
            ErrorCode::UndefinedVariable => Code::InvalidArgument,
            ErrorCode::UnknownFunction => Code::Unimplemented,
            ErrorCode::InvalidQuery => Code::InvalidArgument,
            ErrorCode::UnknownParameter => Code::InvalidArgument,
            ErrorCode::InvalidArgument => Code::InvalidArgument,
            ErrorCode::TypeError => Code::InvalidArgument,
            ErrorCode::DdlRequiresAutoCommit => Code::FailedPrecondition,
            ErrorCode::RequestTooLarge => Code::ResourceExhausted,
            ErrorCode::WriteTooLarge => Code::ResourceExhausted,
            ErrorCode::ArithmeticOverflow => Code::OutOfRange,
            ErrorCode::CapacityError => Code::ResourceExhausted,
            ErrorCode::Cancelled => Code::Cancelled,
            ErrorCode::DeadlineExceeded => Code::DeadlineExceeded,
            ErrorCode::Busy => Code::ResourceExhausted,
            ErrorCode::DatabaseBusy => Code::Unavailable,
            ErrorCode::SchedulerAlreadyRunning => Code::FailedPrecondition,
            ErrorCode::SchedulerPanicked => Code::Internal,
            ErrorCode::AlreadyServing => Code::FailedPrecondition,
            ErrorCode::InvalidConfiguration => Code::FailedPrecondition,
            ErrorCode::UnsupportedFile => Code::FailedPrecondition,
            ErrorCode::MigrationRequired => Code::FailedPrecondition,
            ErrorCode::IoError => Code::Unavailable,
            ErrorCode::CodecError => Code::DataLoss,
            ErrorCode::Corruption => Code::DataLoss,
            ErrorCode::NodeNotFound => Code::NotFound,
            ErrorCode::EdgeNotFound => Code::NotFound,
            ErrorCode::MissingEndpoint => Code::NotFound,
            ErrorCode::NodeHasEdges => Code::FailedPrecondition,
            ErrorCode::IndexEncodingError => Code::InvalidArgument,
            ErrorCode::IndexAlreadyExists => Code::AlreadyExists,
            ErrorCode::IndexNotFound => Code::NotFound,
            ErrorCode::IndexJobNotFound => Code::NotFound,
            ErrorCode::InternalError => Code::Internal,
            ErrorCode::ResponseBufferOverflow => Code::ResourceExhausted,
            ErrorCode::SchedulerStopped => Code::FailedPrecondition,
            ErrorCode::StorageUnavailable => Code::Unavailable,
            ErrorCode::NotPermitted => Code::PermissionDenied,
            ErrorCode::OutcomeUnknown => Code::Unknown,
        }
    }

    /// The INDEPENDENT gRPC expectation helper (decision D8). Asserts `grpc_code_for` agrees with the
    /// wildcard-free [`expected_grpc_code`] for an independently enumerated set of ALL variants, then
    /// checks the semantic distinctions. The canonical `error_mapping` alias and the standalone gRPC
    /// `#[test]` both invoke it.
    fn assert_grpc_error_mapping_independent() {
        use tonic::Code;

        // The independently enumerated set of every variant (declaration order). Completeness is
        // enforced by `expected_grpc_code`'s wildcard-free match: a new variant that is missing here
        // would also fail to compile that match, so this list can never silently under-cover.
        let all: [ErrorCode; 42] = [
            ErrorCode::SyntaxError,
            ErrorCode::UnsupportedStatement,
            ErrorCode::UnsupportedVersion,
            ErrorCode::ResourceLimit,
            ErrorCode::UndefinedVariable,
            ErrorCode::UnknownFunction,
            ErrorCode::InvalidQuery,
            ErrorCode::UnknownParameter,
            ErrorCode::InvalidArgument,
            ErrorCode::TypeError,
            ErrorCode::DdlRequiresAutoCommit,
            ErrorCode::RequestTooLarge,
            ErrorCode::WriteTooLarge,
            ErrorCode::ArithmeticOverflow,
            ErrorCode::CapacityError,
            ErrorCode::Cancelled,
            ErrorCode::DeadlineExceeded,
            ErrorCode::Busy,
            ErrorCode::DatabaseBusy,
            ErrorCode::SchedulerAlreadyRunning,
            ErrorCode::SchedulerPanicked,
            ErrorCode::AlreadyServing,
            ErrorCode::InvalidConfiguration,
            ErrorCode::UnsupportedFile,
            ErrorCode::MigrationRequired,
            ErrorCode::IoError,
            ErrorCode::CodecError,
            ErrorCode::Corruption,
            ErrorCode::NodeNotFound,
            ErrorCode::EdgeNotFound,
            ErrorCode::MissingEndpoint,
            ErrorCode::NodeHasEdges,
            ErrorCode::IndexEncodingError,
            ErrorCode::IndexAlreadyExists,
            ErrorCode::IndexNotFound,
            ErrorCode::IndexJobNotFound,
            ErrorCode::InternalError,
            ErrorCode::ResponseBufferOverflow,
            ErrorCode::SchedulerStopped,
            ErrorCode::StorageUnavailable,
            ErrorCode::NotPermitted,
            ErrorCode::OutcomeUnknown,
        ];
        assert_eq!(
            all.len(),
            42,
            "the enumerated set must cover exactly 42 codes"
        );

        for code in all {
            assert_eq!(
                grpc_code_for(code),
                expected_grpc_code(code),
                "{code:?} must map to gRPC {:?}",
                expected_grpc_code(code)
            );
        }

        // Different semantics must NOT collapse onto one equally-wrong code.
        assert_ne!(
        grpc_code_for(ErrorCode::Busy),
        grpc_code_for(ErrorCode::DatabaseBusy),
        "client-retryable Busy (ResourceExhausted) must not collapse into DatabaseBusy (Unavailable)"
    );
        assert_eq!(grpc_code_for(ErrorCode::Busy), Code::ResourceExhausted);
        assert_eq!(grpc_code_for(ErrorCode::DatabaseBusy), Code::Unavailable);
        assert_ne!(
            grpc_code_for(ErrorCode::Cancelled),
            grpc_code_for(ErrorCode::DeadlineExceeded),
            "Cancelled must not collapse into DeadlineExceeded"
        );
        assert_eq!(grpc_code_for(ErrorCode::Cancelled), Code::Cancelled);
        assert_eq!(
            grpc_code_for(ErrorCode::DeadlineExceeded),
            Code::DeadlineExceeded
        );
        // Corruption/codec (DataLoss) is not the transient-I/O family (Unavailable).
        assert_ne!(
            grpc_code_for(ErrorCode::Corruption),
            grpc_code_for(ErrorCode::IoError),
            "unrecoverable DataLoss must not collapse into transient Unavailable"
        );
        assert_eq!(grpc_code_for(ErrorCode::Corruption), Code::DataLoss);
        assert_eq!(grpc_code_for(ErrorCode::IoError), Code::Unavailable);
        // IndexAlreadyExists is a distinct AlreadyExists, not a generic FailedPrecondition conflict.
        assert_eq!(
            grpc_code_for(ErrorCode::IndexAlreadyExists),
            Code::AlreadyExists
        );
        assert_eq!(
            grpc_code_for(ErrorCode::NodeHasEdges),
            Code::FailedPrecondition
        );
        // Arithmetic overflow is OutOfRange, not a generic Internal.
        assert_eq!(
            grpc_code_for(ErrorCode::ArithmeticOverflow),
            Code::OutOfRange
        );
    }

    /// All 42 core `ErrorCode` variants have the settled independent gRPC mapping, with the
    /// semantic distinctions preserved.
    #[test]
    fn grpc_error_mapping_is_exhaustive_and_distinguishes_semantics() {
        assert_grpc_error_mapping_independent();
    }

    /// The canonical alias: runs BOTH the independent HTTP expectation helper AND the
    /// independent gRPC expectation helper. Neither expectation is derived from the other.
    #[test]
    fn error_mapping() {
        assert_http_error_mapping_independent();
        assert_grpc_error_mapping_independent();
    }

    /// The compiled `FileDescriptorSet` exposes exactly one service `Grax` in package `grax.v1` with
    /// exactly `{Run (server-streaming), Schema (unary), Health (unary), Cancel (unary)}` and no other
    /// service. The message field/oneof numbers match the hand-authored `grax-wire` prost types. Cancel
    /// is control, so this still proves the absence of index-admin / transaction / DDL RPCs.
    #[test]
    fn grpc_surface_is_run_schema_health_only() {
        use prost::Message as _;
        use prost_types::FileDescriptorSet;

        let fds =
            FileDescriptorSet::decode(GRPC_FILE_DESCRIPTOR_SET).expect("decode FileDescriptorSet");

        // Exactly one file, package `grax.v1`.
        let grax_files: Vec<_> = fds
            .file
            .iter()
            .filter(|f| f.package() == "grax.v1")
            .collect();
        assert_eq!(grax_files.len(), 1, "expected exactly one grax.v1 file");
        let file = grax_files[0];

        // Exactly one service named `Grax`.
        assert_eq!(file.service.len(), 1, "expected exactly one service");
        let service = &file.service[0];
        assert_eq!(service.name(), "Grax");

        // The method set is EXACTLY {Run, Schema, Health, Cancel}.
        let methods: BTreeMap<&str, &prost_types::MethodDescriptorProto> =
            service.method.iter().map(|m| (m.name(), m)).collect();
        let method_names: BTreeSet<&str> = methods.keys().copied().collect();
        assert_eq!(
            method_names,
            BTreeSet::from(["Run", "Schema", "Health", "Cancel"]),
            "the method set must be exactly Run/Schema/Health/Cancel"
        );
        assert_eq!(service.method.len(), 4, "exactly four distinct methods");

        // Run: client-streaming false, server-streaming true.
        let run = methods["Run"];
        assert!(!run.client_streaming(), "Run must not be client-streaming");
        assert!(run.server_streaming(), "Run must be server-streaming");
        assert_eq!(run.input_type(), ".grax.v1.RunRequest");
        assert_eq!(run.output_type(), ".grax.v1.RowBatch");

        // Schema and Health: both unary.
        for name in ["Schema", "Health"] {
            let m = methods[name];
            assert!(!m.client_streaming(), "{name} must be unary (client)");
            assert!(!m.server_streaming(), "{name} must be unary (server)");
            assert_eq!(m.input_type(), ".grax.v1.AdminRequest");
        }
        assert_eq!(methods["Schema"].output_type(), ".grax.v1.SchemaResponse");
        assert_eq!(methods["Health"].output_type(), ".grax.v1.HealthResponse");

        let cancel = methods["Cancel"];
        assert!(!cancel.client_streaming(), "Cancel must be unary (client)");
        assert!(!cancel.server_streaming(), "Cancel must be unary (server)");
        assert_eq!(cancel.input_type(), ".grax.v1.CancelRequest");
        assert_eq!(cancel.output_type(), ".grax.v1.CancelResponse");

        // -------------------------------------------------------------------------------------------
        // Descriptor/tag agreement with the hand-authored grax-wire prost types: for EVERY message
        // assert the EXACT ordered field table (name, number, proto `type`, oneof_index), the exact field
        // count, and the exact oneof declarations; and assert the exact set of message names (no extra
        // or missing message). Any drift — an extra field, a renumber, a broken oneof membership, or a
        // stray message — fails here. The referenced message `type_name` of a message-typed field is NOT
        // pinned per-field in general (a renamed/stray referenced message is instead caught by the exact
        // message-name-set assertion) — EXCEPT for the seven fields `assert_field_type_name` below checks
        // explicitly: Run's handle/deadline, `RowBatch.terminal`, `RowBatch.handle`,
        // `HealthResponse.capabilities`, and the live Cancel request's `handle`/`control`.
        // `grax-server/build.rs`'s `extern_path` mapping means
        // `tonic-prost-build` never
        // structurally validates a mapped type's body against the Rust type it names, so swapping one
        // existing message for another same-numbered, same-`Type::Message` field would satisfy every
        // OTHER check here and still compile.
        // -------------------------------------------------------------------------------------------
        use prost_types::field_descriptor_proto::Type;

        let messages: BTreeMap<&str, &prost_types::DescriptorProto> =
            file.message_type.iter().map(|m| (m.name(), m)).collect();

        // (field name, number, type, oneof_index)
        let assert_message =
            |name: &str, oneofs: &[&str], fields: &[(&str, i32, Type, Option<i32>)]| {
                let msg = messages
                    .get(name)
                    .unwrap_or_else(|| panic!("message `{name}` present in descriptor"));
                let actual_oneofs: Vec<&str> = msg.oneof_decl.iter().map(|o| o.name()).collect();
                assert_eq!(actual_oneofs, oneofs, "{name}: oneof declarations");
                assert_eq!(msg.field.len(), fields.len(), "{name}: exact field count");
                for (i, (ename, enumber, etype, eoneof)) in fields.iter().enumerate() {
                    let f = &msg.field[i];
                    assert_eq!(f.name(), *ename, "{name} field #{i} name");
                    assert_eq!(f.number(), *enumber, "{name}.{ename} number");
                    assert_eq!(f.r#type, Some(*etype as i32), "{name}.{ename} type");
                    assert_eq!(f.oneof_index, *eoneof, "{name}.{ename} oneof_index");
                }
            };
        let assert_field_type_name = |name: &str, field: &str, expected_type_name: &str| {
            let msg = messages
                .get(name)
                .unwrap_or_else(|| panic!("message `{name}` present in descriptor"));
            let f = msg
                .field
                .iter()
                .find(|f| f.name() == field)
                .unwrap_or_else(|| panic!("{name}.{field} present"));
            assert_eq!(
                f.type_name(),
                expected_type_name,
                "{name}.{field} referenced message type"
            );
        };

        // The exact set of hand-authored messages.
        let message_names: BTreeSet<&str> = file.message_type.iter().map(|m| m.name()).collect();
        assert_eq!(
            message_names,
            BTreeSet::from([
                "RunRequest",
                "Parameter",
                "AdminRequest",
                "Value",
                "NullValue",
                "ListValue",
                "MapValue",
                "MapEntry",
                "Node",
                "Edge",
                "Path",
                "RowBatch",
                "RunHeader",
                "Row",
                "Rows",
                "WriteResult",
                "DdlResult",
                "Committed",
                "PlanDocument",
                "PlanNode",
                "PlanArg",
                "PlanProfile",
                "SchemaResponse",
                "HealthResponse",
                "StorageHealth",
                "ReadinessHold",
                "ErrorDetail",
                "QueryHandle",
                "ControlMetadata",
                "ControlMetadataEntry",
                "RequestedDeadline",
                "EffectiveDeadline",
                "CancelRequest",
                "CancelResponse",
                "CapabilityId",
                "CapabilityMetadataEntry",
                "CapabilityMetadata",
                "CapabilityEntry",
                "CapabilityAdvertisement",
                "TerminalStats",
                "TerminalError",
                "TerminalReasonBody",
                "TerminalEnvelope",
            ]),
            "the exact set of hand-authored messages"
        );

        assert_message(
            "RunRequest",
            &[],
            &[
                ("format_version", 1, Type::Uint32, None),
                ("statement", 2, Type::String, None),
                ("parameters", 3, Type::Message, None),
                ("mode", 4, Type::Enum, None),
                ("query_handle", 5, Type::Message, None),
                ("requested_deadline", 6, Type::Message, None),
            ],
        );
        assert_field_type_name("RunRequest", "query_handle", ".grax.v1.QueryHandle");
        assert_field_type_name(
            "RunRequest",
            "requested_deadline",
            ".grax.v1.RequestedDeadline",
        );
        assert_message(
            "Parameter",
            &[],
            &[
                ("name", 1, Type::String, None),
                ("value", 2, Type::Message, None),
            ],
        );
        assert_message(
            "AdminRequest",
            &[],
            &[("format_version", 1, Type::Uint32, None)],
        );
        assert_message(
            "Value",
            &["kind"],
            &[
                ("null_value", 1, Type::Message, Some(0)),
                ("bool_value", 2, Type::Bool, Some(0)),
                ("int_value", 3, Type::Int64, Some(0)),
                ("double_value", 4, Type::Double, Some(0)),
                ("string_value", 5, Type::String, Some(0)),
                ("bytes_value", 6, Type::Bytes, Some(0)),
                ("list_value", 7, Type::Message, Some(0)),
                ("map_value", 8, Type::Message, Some(0)),
                ("node", 9, Type::Message, Some(0)),
                ("edge", 10, Type::Message, Some(0)),
                ("path", 11, Type::Message, Some(0)),
            ],
        );
        assert_message("NullValue", &[], &[]);
        assert_message("ListValue", &[], &[("values", 1, Type::Message, None)]);
        assert_message("MapValue", &[], &[("entries", 1, Type::Message, None)]);
        assert_message(
            "MapEntry",
            &[],
            &[
                ("key", 1, Type::String, None),
                ("value", 2, Type::Message, None),
            ],
        );
        assert_message("QueryHandle", &[], &[("value", 1, Type::String, None)]);
        assert_message(
            "ControlMetadata",
            &[],
            &[("reserved", 1, Type::Message, None)],
        );
        assert_message(
            "ControlMetadataEntry",
            &[],
            &[
                ("key", 1, Type::String, None),
                ("value", 2, Type::String, None),
            ],
        );
        assert_message(
            "RequestedDeadline",
            &[],
            &[("timeout_ms", 1, Type::Uint64, None)],
        );
        assert_message(
            "EffectiveDeadline",
            &[],
            &[
                ("timeout_ms", 1, Type::Uint64, None),
                ("clamped", 2, Type::Bool, None),
            ],
        );
        assert_message(
            "CancelRequest",
            &[],
            &[
                ("format_version", 1, Type::Uint32, None),
                ("handle", 2, Type::Message, None),
                ("control", 3, Type::Message, None),
            ],
        );
        assert_message(
            "CancelResponse",
            &[],
            &[("format_version", 1, Type::Uint32, None)],
        );
        assert_field_type_name("CancelRequest", "handle", ".grax.v1.QueryHandle");
        assert_field_type_name("CancelRequest", "control", ".grax.v1.ControlMetadata");
        assert_message("CapabilityId", &[], &[("value", 1, Type::String, None)]);
        assert_message(
            "CapabilityMetadataEntry",
            &[],
            &[
                ("key", 1, Type::String, None),
                ("value", 2, Type::String, None),
            ],
        );
        assert_message(
            "CapabilityMetadata",
            &[],
            &[("reserved", 1, Type::Message, None)],
        );
        assert_message(
            "CapabilityEntry",
            &[],
            &[
                ("id", 1, Type::Message, None),
                ("metadata", 2, Type::Message, None),
            ],
        );
        assert_message(
            "CapabilityAdvertisement",
            &[],
            &[
                ("format_version", 1, Type::Uint32, None),
                ("entries", 2, Type::Message, None),
            ],
        );
        assert_message(
            "TerminalStats",
            &[],
            &[("rows_returned", 1, Type::Uint64, None)],
        );
        assert_message(
            "TerminalError",
            &[],
            &[
                ("code", 1, Type::Enum, None),
                ("message", 2, Type::String, None),
            ],
        );
        assert_message(
            "TerminalReasonBody",
            &[],
            &[
                ("reason", 1, Type::Enum, None),
                ("stats", 2, Type::Message, None),
            ],
        );
        assert_message(
            "TerminalEnvelope",
            &["body"],
            &[
                ("format_version", 1, Type::Uint32, None),
                ("handle", 2, Type::Message, None),
                ("effective_deadline", 3, Type::Message, None),
                ("clean", 4, Type::Message, Some(0)),
                ("error", 5, Type::Message, Some(0)),
                ("reason", 6, Type::Message, Some(0)),
            ],
        );
        assert_message(
            "Node",
            &[],
            &[
                ("db", 1, Type::Bytes, None),
                ("id", 2, Type::Uint64, None),
                ("labels", 3, Type::String, None),
                ("properties", 4, Type::Message, None),
            ],
        );
        assert_message(
            "Edge",
            &[],
            &[
                ("db", 1, Type::Bytes, None),
                ("id", 2, Type::Uint64, None),
                ("type", 3, Type::String, None),
                ("src", 4, Type::Uint64, None),
                ("dst", 5, Type::Uint64, None),
                ("properties", 6, Type::Message, None),
            ],
        );
        assert_message(
            "Path",
            &[],
            &[
                ("db", 1, Type::Bytes, None),
                ("nodes", 2, Type::Uint64, None),
                ("edges", 3, Type::Uint64, None),
            ],
        );
        assert_message(
            "RowBatch",
            &["body"],
            &[
                ("format_version", 1, Type::Uint32, None),
                ("handle", 9, Type::Message, None),
                ("header", 2, Type::Message, Some(0)),
                ("rows", 3, Type::Message, Some(0)),
                ("terminal", 4, Type::Message, Some(0)),
                ("write_result", 5, Type::Message, Some(0)),
                ("ddl_result", 6, Type::Message, Some(0)),
                ("plan", 7, Type::Message, Some(0)),
                ("committed", 8, Type::Message, Some(0)),
            ],
        );
        assert_field_type_name("RowBatch", "terminal", ".grax.v1.TerminalEnvelope");
        assert_field_type_name("RowBatch", "handle", ".grax.v1.QueryHandle");
        assert_message("RunHeader", &[], &[("columns", 1, Type::String, None)]);
        assert_message("Row", &[], &[("values", 1, Type::Message, None)]);
        assert_message("Rows", &[], &[("rows", 1, Type::Message, None)]);
        assert_message(
            "WriteResult",
            &[],
            &[
                ("columns", 1, Type::String, None),
                ("rows", 2, Type::Message, None),
                ("rows_returned", 3, Type::Uint64, None),
            ],
        );
        assert_message(
            "DdlResult",
            &[],
            &[
                ("job_id", 1, Type::Uint32, None),
                ("index_id", 2, Type::Uint32, None),
                ("generation", 3, Type::Uint32, None),
                ("state", 4, Type::Enum, None),
            ],
        );
        assert_message("Committed", &[], &[]);
        assert_message("PlanDocument", &[], &[("segments", 1, Type::Message, None)]);
        assert_message(
            "PlanNode",
            &[],
            &[
                ("id", 1, Type::Uint64, None),
                ("name", 2, Type::String, None),
                ("args", 3, Type::Message, None),
                ("children", 4, Type::Message, None),
                ("profile", 5, Type::Message, None),
            ],
        );
        assert_message(
            "PlanArg",
            &[],
            &[
                ("name", 1, Type::String, None),
                ("value", 2, Type::String, None),
            ],
        );
        assert_message(
            "PlanProfile",
            &[],
            &[
                ("rows", 1, Type::Uint64, None),
                ("work", 2, Type::Uint64, None),
                ("time_coarse", 3, Type::String, None),
            ],
        );
        assert_message(
            "SchemaResponse",
            &[],
            &[
                ("format_version", 1, Type::Uint32, None),
                ("labels", 2, Type::String, None),
                ("relationship_types", 3, Type::String, None),
                ("property_keys", 4, Type::String, None),
            ],
        );
        assert_message(
            "HealthResponse",
            &[],
            &[
                ("format_version", 1, Type::Uint32, None),
                ("state", 2, Type::Enum, None),
                ("active_reads", 3, Type::Uint64, None),
                ("active_writes", 4, Type::Uint64, None),
                ("read_queue_depth", 5, Type::Uint64, None),
                ("reserved_bytes", 6, Type::Uint64, None),
                ("scheduler_id", 7, Type::Uint64, None),
                ("config_fingerprint", 8, Type::Uint64, None),
                ("capabilities", 9, Type::Message, None),
                ("storage_engine", 10, Type::String, None),
                ("schema_version", 11, Type::Uint32, None),
                ("build_version", 12, Type::String, None),
                ("storage_health", 13, Type::Message, None),
                ("memory_pressure", 14, Type::Enum, None),
                ("readiness", 15, Type::Enum, None),
                ("reasons", 16, Type::Enum, None),
                ("generation", 17, Type::Uint64, None),
                ("holds", 18, Type::Message, None),
            ],
        );
        assert_field_type_name("HealthResponse", "storage_health", ".grax.v1.StorageHealth");
        assert_field_type_name("HealthResponse", "holds", ".grax.v1.ReadinessHold");
        assert_message(
            "ReadinessHold",
            &[],
            &[
                ("reason", 1, Type::Enum, None),
                ("condition_observed", 2, Type::Enum, None),
                ("remaining_ms", 3, Type::Uint64, None),
            ],
        );
        // Each `optional` member has the one-member oneof protobuf gives it.
        assert_message(
            "StorageHealth",
            &["_observed_state", "_observed_age_ms", "_background_errors"],
            &[
                ("state", 1, Type::Enum, None),
                ("observed_state", 2, Type::Enum, Some(0)),
                ("observed_age_ms", 3, Type::Uint64, Some(1)),
                ("background_errors", 4, Type::Uint64, Some(2)),
            ],
        );
        assert_field_type_name(
            "HealthResponse",
            "capabilities",
            ".grax.v1.CapabilityAdvertisement",
        );
        assert_message(
            "ErrorDetail",
            &[],
            &[
                ("format_version", 1, Type::Uint32, None),
                ("code", 2, Type::Enum, None),
                ("message", 3, Type::String, None),
                ("partial_plan", 4, Type::Message, None),
            ],
        );

        // -------------------------------------------------------------------------------------------
        // FULL enum agreement: exact set of enums + each enum's exact (value name, number) table.
        // -------------------------------------------------------------------------------------------
        let enums: BTreeMap<&str, &prost_types::EnumDescriptorProto> =
            file.enum_type.iter().map(|e| (e.name(), e)).collect();
        let assert_enum = |name: &str, expected: &[(&str, i32)]| {
            let e = enums
                .get(name)
                .unwrap_or_else(|| panic!("enum `{name}` present in descriptor"));
            let actual: Vec<(&str, i32)> = e.value.iter().map(|v| (v.name(), v.number())).collect();
            assert_eq!(actual.len(), expected.len(), "{name}: exact value count");
            for (i, exp) in expected.iter().enumerate() {
                assert_eq!(actual[i], *exp, "{name} value #{i}");
            }
        };
        let enum_names: BTreeSet<&str> = file.enum_type.iter().map(|e| e.name()).collect();
        assert_eq!(
            enum_names,
            BTreeSet::from([
                "ExecutionMode",
                "IndexJobState",
                "ServiceState",
                "StorageHealthState",
                "MemoryPressure",
                "Readiness",
                "ReadinessReason",
                "ConditionObserved",
                "ErrorCode",
                "TerminalReason"
            ]),
            "the exact set of hand-authored enums"
        );
        assert_enum(
            "TerminalReason",
            &[
                ("TERMINAL_REASON_UNSPECIFIED", 0),
                ("TERMINAL_REASON_DEADLINE", 1),
                ("TERMINAL_REASON_CANCELLED", 2),
                ("TERMINAL_REASON_DISCONNECT", 3),
                ("TERMINAL_REASON_ADMINISTRATIVE_TERMINATION", 4),
                ("TERMINAL_REASON_COMMIT_CRITICAL", 5),
            ],
        );
        assert_enum(
            "ExecutionMode",
            &[
                ("EXECUTION_MODE_UNSPECIFIED", 0),
                ("EXECUTION_MODE_AUTO", 1),
                ("EXECUTION_MODE_READ", 2),
                ("EXECUTION_MODE_WRITE", 3),
            ],
        );
        assert_enum(
            "IndexJobState",
            &[
                ("INDEX_JOB_STATE_UNSPECIFIED", 0),
                ("INDEX_JOB_STATE_BUILDING", 1),
                ("INDEX_JOB_STATE_ONLINE", 2),
                ("INDEX_JOB_STATE_FAILED", 3),
                ("INDEX_JOB_STATE_CANCELLED", 4),
                ("INDEX_JOB_STATE_DROPPING", 5),
                ("INDEX_JOB_STATE_REMOVED", 6),
            ],
        );
        assert_enum(
            "StorageHealthState",
            &[
                ("STORAGE_HEALTH_STATE_UNSPECIFIED", 0),
                ("STORAGE_HEALTH_STATE_HEALTHY", 1),
                ("STORAGE_HEALTH_STATE_STALLED", 2),
                ("STORAGE_HEALTH_STATE_UNKNOWN", 3),
                ("STORAGE_HEALTH_STATE_WRITE_UNAVAILABLE", 4),
                ("STORAGE_HEALTH_STATE_FAILED", 5),
            ],
        );
        assert_enum(
            "MemoryPressure",
            &[
                ("MEMORY_PRESSURE_UNSPECIFIED", 0),
                ("MEMORY_PRESSURE_CLEAR", 1),
                ("MEMORY_PRESSURE_PRESSURED", 2),
                ("MEMORY_PRESSURE_UNKNOWN", 3),
            ],
        );
        assert_enum(
            "Readiness",
            &[
                ("READINESS_UNSPECIFIED", 0),
                ("READINESS_READY", 1),
                ("READINESS_DEGRADED", 2),
                ("READINESS_NOT_READY", 3),
            ],
        );
        assert_enum(
            "ReadinessReason",
            &[
                ("READINESS_REASON_UNSPECIFIED", 0),
                ("READINESS_REASON_LIFECYCLE_FAILED", 1),
                ("READINESS_REASON_STOPPED", 2),
                ("READINESS_REASON_STOPPING", 3),
                ("READINESS_REASON_DRAINING", 4),
                ("READINESS_REASON_STORAGE_FAILED", 5),
                ("READINESS_REASON_WRITE_UNAVAILABLE", 6),
                ("READINESS_REASON_WRITE_CHECK_FAILING", 7),
                ("READINESS_REASON_READ_CHECK_FAILING", 8),
                ("READINESS_REASON_STORAGE_UNKNOWN", 9),
                ("READINESS_REASON_WRITER_STOPPED", 10),
                ("READINESS_REASON_SCHEDULER_STOPPED", 11),
                ("READINESS_REASON_STALLED", 12),
                ("READINESS_REASON_MEMORY_PRESSURE", 13),
                ("READINESS_REASON_SCHEDULER_FAILING", 14),
                ("READINESS_REASON_MAINTENANCE", 15),
            ],
        );
        assert_enum(
            "ConditionObserved",
            &[
                ("CONDITION_OBSERVED_UNSPECIFIED", 0),
                ("CONDITION_OBSERVED_ABSENT", 1),
                ("CONDITION_OBSERVED_UNKNOWN", 2),
            ],
        );
        assert_enum(
            "ServiceState",
            &[
                ("SERVICE_STATE_UNSPECIFIED", 0),
                ("SERVICE_STATE_RUNNING", 1),
                ("SERVICE_STATE_DRAINING", 2),
                ("SERVICE_STATE_STOPPING", 3),
                ("SERVICE_STATE_STOPPED", 4),
                ("SERVICE_STATE_FAILED", 5),
            ],
        );
        assert_enum(
            "ErrorCode",
            &[
                ("ERROR_CODE_UNSPECIFIED", 0),
                ("ERROR_CODE_SYNTAX_ERROR", 1),
                ("ERROR_CODE_UNSUPPORTED_STATEMENT", 2),
                ("ERROR_CODE_UNSUPPORTED_VERSION", 3),
                ("ERROR_CODE_RESOURCE_LIMIT", 4),
                ("ERROR_CODE_UNDEFINED_VARIABLE", 5),
                ("ERROR_CODE_UNKNOWN_FUNCTION", 6),
                ("ERROR_CODE_INVALID_QUERY", 7),
                ("ERROR_CODE_UNKNOWN_PARAMETER", 8),
                ("ERROR_CODE_INVALID_ARGUMENT", 9),
                ("ERROR_CODE_TYPE_ERROR", 10),
                ("ERROR_CODE_DDL_REQUIRES_AUTO_COMMIT", 11),
                ("ERROR_CODE_REQUEST_TOO_LARGE", 12),
                ("ERROR_CODE_WRITE_TOO_LARGE", 13),
                ("ERROR_CODE_ARITHMETIC_OVERFLOW", 14),
                ("ERROR_CODE_CAPACITY_ERROR", 15),
                ("ERROR_CODE_CANCELLED", 16),
                ("ERROR_CODE_DEADLINE_EXCEEDED", 17),
                ("ERROR_CODE_BUSY", 18),
                ("ERROR_CODE_DATABASE_BUSY", 19),
                ("ERROR_CODE_SCHEDULER_ALREADY_RUNNING", 20),
                ("ERROR_CODE_SCHEDULER_PANICKED", 21),
                ("ERROR_CODE_ALREADY_SERVING", 22),
                ("ERROR_CODE_INVALID_CONFIGURATION", 23),
                ("ERROR_CODE_UNSUPPORTED_FILE", 24),
                ("ERROR_CODE_MIGRATION_REQUIRED", 25),
                ("ERROR_CODE_IO_ERROR", 26),
                ("ERROR_CODE_CODEC_ERROR", 27),
                ("ERROR_CODE_CORRUPTION", 28),
                ("ERROR_CODE_NODE_NOT_FOUND", 29),
                ("ERROR_CODE_EDGE_NOT_FOUND", 30),
                ("ERROR_CODE_MISSING_ENDPOINT", 31),
                ("ERROR_CODE_NODE_HAS_EDGES", 32),
                ("ERROR_CODE_INDEX_ENCODING_ERROR", 33),
                ("ERROR_CODE_INDEX_ALREADY_EXISTS", 34),
                ("ERROR_CODE_INDEX_NOT_FOUND", 35),
                ("ERROR_CODE_INDEX_JOB_NOT_FOUND", 36),
                ("ERROR_CODE_INTERNAL_ERROR", 37),
                ("ERROR_CODE_RESPONSE_BUFFER_OVERFLOW", 38),
                ("ERROR_CODE_SCHEDULER_STOPPED", 39),
                ("ERROR_CODE_STORAGE_UNAVAILABLE", 40),
                ("ERROR_CODE_NOT_PERMITTED", 41),
                ("ERROR_CODE_OUTCOME_UNKNOWN", 42),
            ],
        );
    }

    /// 19.1 build proof: the build-generated tonic service module is included under the crate-level
    /// `#![forbid(unsafe_code)]`, so the crate compiling at all proves the generated code is unsafe-free.
    /// This test names the generated `Grax` trait + `GraxServer<T>` (forcing them to type-check) and
    /// asserts the descriptor constant is non-empty — no `GraxServer<T>` implementation is required.
    #[test]
    fn grpc_generated_code_compiles_under_forbid_unsafe() {
        #[allow(dead_code)]
        type ServerAlias<T> = grax_server::GraxServer<T>;
        #[allow(dead_code)]
        fn requires_generated_trait<T: grax_server::Grax>() {}

        assert!(
            GRPC_FILE_DESCRIPTOR_SET.len() > 16,
            "the build must emit a non-empty FileDescriptorSet"
        );
    }

    /// The adapter-built `tonic::Status` is sanitized, lossless, versioned, and correlated. This
    /// decodes the real `Status` produced by `status_for` and asserts: the gRPC code matches the
    /// independent mapping; the message is EXACTLY `ErrorCode::public_message()`; the details decode to
    /// an `ErrorDetail` carrying the lossless `WireErrorCode`, the wire `format_version`, and a partial
    /// plan that round-trips; the `x-request-id` metadata is present and correct; and a sentinel raw
    /// string (representing a leaked statement/param/panic payload) appears NOWHERE in the message,
    /// details, or metadata.
    #[test]
    fn grpc_status_details_are_sanitized_lossless_and_correlated() {
        use grax_wire::{proto, WireErrorCode, WirePlanDocument, WirePlanNode, WIRE_VERSION};
        use prost::Message as _;
        use tonic::metadata::KeyAndValueRef;

        // A raw payload that MUST NOT leak into any client-visible surface.
        const SENTINEL: &str = "SECRET::MATCH (n {ssn:'123-45-6789'}) panic@src/x.rs:42";

        // A representative failure carrying an ADR-064 partial PROFILE plan (node names are controlled
        // and deliberately do NOT contain the sentinel).
        let plan = WirePlanDocument {
            segments: vec![WirePlanNode {
                id: 0,
                name: "Projection".to_owned(),
                args: vec![grax_wire::WirePlanArg {
                    name: "expr".to_owned(),
                    value: "n.name".to_owned(),
                }],
                children: vec![],
                profile: Some(grax_wire::WirePlanProfile {
                    rows: 2,
                    work: 3,
                    time_coarse: "17000".to_owned(),
                }),
            }],
        };
        let request_id = "00000000000004d2"; // server-generated hex, as ExecutionService produces
        let code = ErrorCode::ResourceLimit;

        let status = grax_server::status_for(code, request_id, Some(&plan));

        // Code from the independent mapping; message is exactly the sanitized public message.
        assert_eq!(status.code(), grpc_code_for(code));
        assert_eq!(status.code(), expected_grpc_code(code));
        assert_eq!(status.message(), code.public_message());

        // The details decode to a lossless, versioned ErrorDetail.
        let detail = proto::ErrorDetail::decode(status.details()).expect("decode ErrorDetail");
        assert_eq!(detail.format_version, WIRE_VERSION.0);
        let decoded_code = proto::ErrorCode::try_from(detail.code).expect("known error code");
        assert_eq!(
            proto::proto_error_code_to_wire(decoded_code).expect("lossless code"),
            WireErrorCode::from(code)
        );
        assert_eq!(detail.message, code.public_message());

        // The partial plan round-trips to the exact input.
        let decoded_plan = proto::plan_document_to_wire(
            detail.partial_plan.as_ref().expect("partial plan present"),
        )
        .expect("partial plan converts");
        assert_eq!(decoded_plan, plan);

        // The x-request-id metadata is present and correct.
        let correlation = status
            .metadata()
            .get("x-request-id")
            .expect("x-request-id metadata present");
        assert_eq!(correlation.to_str().expect("ascii"), request_id);

        // The sentinel raw payload appears nowhere: message, details bytes, or any metadata entry.
        assert!(
            !status.message().contains(SENTINEL),
            "message leaked raw text"
        );
        assert!(
            !String::from_utf8_lossy(status.details()).contains(SENTINEL),
            "details leaked raw text"
        );
        for entry in status.metadata().iter() {
            match entry {
                KeyAndValueRef::Ascii(key, value) => {
                    assert!(!key.as_str().contains(SENTINEL), "metadata key leaked");
                    assert!(
                        !value.to_str().unwrap_or("").contains(SENTINEL),
                        "metadata value leaked"
                    );
                }
                KeyAndValueRef::Binary(key, _) => {
                    assert!(
                        !key.as_str().contains(SENTINEL),
                        "binary metadata key leaked"
                    );
                }
            }
        }
    }

    /// 19.2 Phase 1 smoke: the in-process gRPC harness drives the three original data/admin methods on
    /// `GraxServer<GrpcAdapter>` over a current-thread runtime with no socket. `Run` streams a live read as
    /// Header → Rows → Terminal and decodes to the expected LOGICAL values (never raw protobuf bytes);
    /// `Schema` returns the interned names; `Health` returns the live service state/identities.
    #[tokio::test]
    async fn grpc_adapter_run_schema_health_smoke() {
        use grax_wire::proto;
        use support::grpc;

        let path = tmp_path("grpc-smoke");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db); // Ada, Grace, Alan + (Ada)-[:KNOWS]->(Grace)
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let adapter =
            || grax_server::GrpcAdapter::new(svc.clone(), grax_server::GrpcConfig::default());

        // ---- Run (server-streaming read): Header → Rows → Terminal ------------------------------
        let run = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: "MATCH (p:Person) RETURN p.name AS name".to_owned(),
            parameters: vec![],
            mode: proto::ExecutionMode::Read as i32,
            query_handle: next_proto_query_handle(),
            ..Default::default()
        };
        let expected_run_handle = run.query_handle.clone();
        let run_out = grpc::call_message(adapter(), "Run", &run).await;
        assert_eq!(run_out.status, tonic::Code::Ok, "Run is OK");
        let batches = run_out.decode_all::<proto::RowBatch>();
        assert_eq!(batches.len(), 3, "Header + one Rows batch + Terminal");
        for batch in &batches {
            assert_eq!(
                batch.format_version, WIRE_VERSION.0,
                "every record is versioned"
            );
        }

        // Record #1: the Header, columns exactly once.
        match batches[0].body.as_ref().expect("header body") {
            proto::row_batch::Body::Header(header) => assert_eq!(header.columns, ["name"]),
            other => panic!("expected a Header first, got {other:?}"),
        }
        // Record #2: the Rows — decode to LOGICAL WireCell values, not raw bytes.
        let names: BTreeSet<String> = match batches[1].body.as_ref().expect("rows body") {
            proto::row_batch::Body::Rows(rows) => {
                assert_eq!(rows.rows.len(), 3, "all three people stream in one batch");
                rows.rows
                    .iter()
                    .map(|row| {
                        let cells =
                            proto::row_to_wire_cells(row).expect("row decodes to WireCells");
                        match &cells[..] {
                            [grax_wire::WireCell::Str(name)] => name.clone(),
                            other => panic!("expected a single Str cell, got {other:?}"),
                        }
                    })
                    .collect()
            }
            other => panic!("expected Rows second, got {other:?}"),
        };
        assert_eq!(
            names,
            BTreeSet::from(["Ada".to_owned(), "Grace".to_owned(), "Alan".to_owned()]),
        );
        // Record #3: the terminal Terminal record with the returned-row count.
        match batches[2].body.as_ref().expect("terminal body") {
            proto::row_batch::Body::Terminal(envelope) => {
                assert_eq!(envelope.handle, expected_run_handle);
                match envelope.body.as_ref() {
                    Some(proto::terminal_envelope::Body::Clean(stats)) => {
                        assert_eq!(stats.rows_returned, 3)
                    }
                    other => panic!("expected a Clean terminal body, got {other:?}"),
                }
            }
            other => panic!("expected a Terminal last, got {other:?}"),
        }

        // ---- Schema (unary): the interned names ---------------------------------------------------
        let schema_out = grpc::call_message(
            adapter(),
            "Schema",
            &proto::AdminRequest {
                format_version: WIRE_VERSION.0,
            },
        )
        .await;
        assert_eq!(schema_out.status, tonic::Code::Ok, "Schema is OK");
        let schema = schema_out.decode_one::<proto::SchemaResponse>();
        assert_eq!(schema.format_version, WIRE_VERSION.0);
        assert!(
            schema.labels.contains(&"Person".to_owned()),
            "labels: {:?}",
            schema.labels
        );
        assert!(
            schema.relationship_types.contains(&"KNOWS".to_owned()),
            "reltypes: {:?}",
            schema.relationship_types
        );
        assert!(schema.property_keys.contains(&"name".to_owned()));
        assert!(schema.property_keys.contains(&"age".to_owned()));

        // ---- Health (unary): the live service state/identities ------------------------------------
        let health_out = grpc::call_message(
            adapter(),
            "Health",
            &proto::AdminRequest {
                format_version: WIRE_VERSION.0,
            },
        )
        .await;
        assert_eq!(health_out.status, tonic::Code::Ok, "Health is OK");
        let health = health_out.decode_one::<proto::HealthResponse>();
        assert_eq!(health.format_version, WIRE_VERSION.0);
        assert_eq!(health.state, proto::ServiceState::Running as i32);
        assert_eq!(health.scheduler_id, svc.scheduler_id());
        assert_eq!(health.config_fingerprint, svc.config_fingerprint());

        drop(svc);
    }

    /// A transport-neutral logical table (columns + rows of canonical `WireCell`s + returned-row count) —
    /// the common representation HTTP JSON and gRPC protobuf are each DECODED into before comparison, so a
    /// parity assertion never compares serialized bytes.
    #[derive(Debug, PartialEq)]
    struct LogicalTable {
        columns: Vec<String>,
        rows: Vec<Vec<WireCell>>,
        rows_returned: u64,
    }

    /// Build a gRPC `RunRequest` for the given statement/mode (no parameters).
    fn grpc_run_request(
        statement: &str,
        mode: grax_wire::proto::ExecutionMode,
    ) -> grax_wire::proto::RunRequest {
        grax_wire::proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: statement.to_owned(),
            parameters: vec![],
            mode: mode as i32,
            query_handle: next_proto_query_handle(),
            ..Default::default()
        }
    }

    /// Decode a gRPC `Run` stream into a [`LogicalTable`] plus the number of `Rows` messages observed,
    /// ENFORCING the exact state machine: exactly one `Header` FIRST, then zero or more `Rows`, then
    /// exactly one `Complete` LAST, with nothing after `Complete`. Decodes LOGICAL values via the grax-wire
    /// proto conversions — never raw protobuf bytes.
    fn grpc_run_table(outcome: &support::grpc::GrpcOutcome) -> (LogicalTable, usize) {
        use grax_wire::proto;
        assert_eq!(
            outcome.status,
            tonic::Code::Ok,
            "Run must be OK: {:?}",
            outcome.grpc_message
        );
        let batches = outcome.decode_all::<proto::RowBatch>();
        assert!(
            batches.len() >= 2,
            "a read stream is at least a Header + a Complete, got {} records",
            batches.len()
        );
        for batch in &batches {
            assert_eq!(
                batch.format_version, WIRE_VERSION.0,
                "every record is versioned"
            );
        }
        // Exactly one Header, and it is FIRST.
        let columns = match batches.first().and_then(|b| b.body.as_ref()) {
            Some(proto::row_batch::Body::Header(header)) => header.columns.clone(),
            other => panic!("the FIRST record must be a Header, got {other:?}"),
        };
        // Exactly one Terminal, and it is LAST (nothing follows it).
        let rows_returned = match batches.last().and_then(|b| b.body.as_ref()) {
            Some(proto::row_batch::Body::Terminal(envelope)) => match envelope.body.as_ref() {
                Some(proto::terminal_envelope::Body::Clean(stats)) => stats.rows_returned,
                other => panic!("expected a Clean terminal body, got {other:?}"),
            },
            other => panic!("the LAST record must be a Terminal, got {other:?}"),
        };
        // Every MIDDLE record must be a Rows message — never a second Header/Terminal or a terminal body.
        let mut rows: Vec<Vec<WireCell>> = Vec::new();
        let mut rows_messages = 0usize;
        for batch in &batches[1..batches.len() - 1] {
            match batch.body.as_ref() {
            Some(proto::row_batch::Body::Rows(chunk)) => {
                rows_messages += 1;
                for row in &chunk.rows {
                    rows.push(proto::row_to_wire_cells(row).expect("row decodes to WireCells"));
                }
            }
            other => panic!(
                "a middle record must be a Rows message (Header -> Rows* -> Terminal), got {other:?}"
            ),
        }
        }
        (
            LogicalTable {
                columns,
                rows,
                rows_returned,
            },
            rows_messages,
        )
    }

    /// Decode an HTTP JSON read/write response into the SAME [`LogicalTable`].
    fn http_table(bytes: &[u8]) -> LogicalTable {
        match decode_response(bytes).body {
            WireResponseBody::Rows {
                columns,
                rows,
                stats,
            }
            | WireResponseBody::Write {
                columns,
                rows,
                stats,
            } => LogicalTable {
                columns,
                rows,
                rows_returned: stats.rows_returned,
            },
            other => panic!("expected a tabular body, got {other:?}"),
        }
    }

    /// Decode a gRPC `Run` terminal `Plan` batch into a `WirePlanDocument`.
    fn grpc_run_plan(outcome: &support::grpc::GrpcOutcome) -> WirePlanDocument {
        use grax_wire::proto;
        assert_eq!(outcome.status, tonic::Code::Ok, "plan Run is OK");
        let batches = outcome.decode_all::<proto::RowBatch>();
        assert_eq!(batches.len(), 1, "a plan is a single terminal batch");
        match batches[0].body.as_ref().expect("plan body") {
            proto::row_batch::Body::Plan(plan) => {
                proto::plan_document_to_wire(plan).expect("plan document converts")
            }
            other => panic!("expected a Plan body, got {other:?}"),
        }
    }

    /// Decode an HTTP JSON `Plan` response into a `WirePlanDocument`.
    fn http_plan(bytes: &[u8]) -> WirePlanDocument {
        match decode_response(bytes).body {
            WireResponseBody::Plan { plan } => plan,
            other => panic!("expected a Plan body, got {other:?}"),
        }
    }

    /// Zero every `time_coarse` in a plan document so two PROFILE runs (whose elapsed times differ) compare
    /// on structure + rows/work counters only.
    fn normalize_plan_timing(document: &mut WirePlanDocument) {
        fn walk(node: &mut WirePlanNode) {
            if let Some(profile) = node.profile.as_mut() {
                profile.time_coarse = "0".to_owned();
            }
            for child in &mut node.children {
                walk(child);
            }
        }
        for segment in &mut document.segments {
            walk(segment);
        }
    }

    /// Decode a gRPC `Run` terminal `DdlResult` batch into `(job_id, index_id, generation, state)`.
    fn grpc_run_ddl(outcome: &support::grpc::GrpcOutcome) -> (u32, u32, u32, WireIndexJobState) {
        use grax_wire::proto;
        assert_eq!(outcome.status, tonic::Code::Ok, "DDL Run is OK");
        let batches = outcome.decode_all::<proto::RowBatch>();
        assert_eq!(batches.len(), 1, "a DDL result is a single terminal batch");
        match batches[0].body.as_ref().expect("ddl body") {
            proto::row_batch::Body::DdlResult(ddl) => {
                let state = proto::IndexJobState::try_from(ddl.state).expect("known job state");
                (
                    ddl.job_id,
                    ddl.index_id,
                    ddl.generation,
                    proto::proto_job_state_to_wire(state).expect("state converts"),
                )
            }
            other => panic!("expected a DdlResult body, got {other:?}"),
        }
    }

    /// A `Run` read streams one Header, MANY bounded `Rows` messages, and one Terminal
    /// carrying the returned-row count — decoded to the exact ORDERED logical row/column sequence, never
    /// raw bytes. 2,049 rows cross >= 3 ENGINE batches (over the 1,024-row engine cap), AND a small
    /// `max_response_message_bytes` further splits each engine batch into several protobuf `Rows` messages,
    /// so the message count reflects BOTH engine-batching and adapter-splitting (far more than the ~3
    /// engine batches alone), and every emitted message's `encoded_len` is asserted within the effective cap.
    #[tokio::test]
    async fn grpc_run_streams_decoded_logical_values() {
        use grax_wire::proto;
        use support::grpc;

        // 2,049 rows > 2 * SERVER_READ_BATCH_ROWS (1024) → the ENGINE emits >= 3 batches (A2).
        const N: u64 = 2049;
        const MAX_MESSAGE_BYTES: usize = 256;
        let path = tmp_path("grpc-stream");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed_many(&db, N);
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let effective_cap = MAX_MESSAGE_BYTES.min(svc.max_batch_bytes());

        let outcome = grpc::call_message(
            grax_server::GrpcAdapter::new(
                svc.clone(),
                grax_server::GrpcConfig {
                    max_response_message_bytes: MAX_MESSAGE_BYTES,
                    ..grax_server::GrpcConfig::default()
                },
            ),
            "Run",
            &grpc_run_request(
                "MATCH (p:Person) RETURN p.name AS name",
                proto::ExecutionMode::Read,
            ),
        )
        .await;

        // The exact Header -> Rows* -> Terminal state machine (enforced by grpc_run_table).
        let (table, rows_messages) = grpc_run_table(&outcome);
        assert_eq!(
            table.columns,
            ["name"],
            "columns appear exactly once, in the header"
        );
        assert_eq!(
            table.rows_returned, N,
            "the terminal Complete counts every streamed row"
        );

        // The message count reflects BOTH the >= 3 engine batches AND the adapter's per-batch splitting: it
        // is far greater than the ~3 engine batches alone (2,049 rows over a 256-byte cap ⇒ dozens of Rows
        // messages).
        assert!(
        rows_messages >= 10,
        "2,049 rows over >= 3 engine batches, each split under a 256-byte cap, must yield many more \
         than the ~3 engine batches' worth of Rows messages; got {rows_messages}"
    );
        // EVERY emitted message (Header, each Rows, Terminal) stays within the effective cap.
        for batch in outcome.decode_all::<proto::RowBatch>() {
            assert!(
                proto::row_batch_encoded_len(&batch) <= effective_cap,
                "every emitted message must stay within the effective cap ({effective_cap} bytes)"
            );
        }

        // Compare the EXACT ORDERED row vector (node-id / creation order p0..p2048), not a set.
        let names: Vec<String> = table
            .rows
            .iter()
            .map(|row| match &row[..] {
                [WireCell::Str(name)] => name.clone(),
                other => panic!("expected a single Str cell per row, got {other:?}"),
            })
            .collect();
        let expected: Vec<String> = (0..N).map(|i| format!("p{i}")).collect();
        assert_eq!(
            names, expected,
            "the streamed logical names match the exact ordered sequence p0..p2048"
        );

        drop(svc);
    }

    /// HTTP JSON and gRPC protobuf decode INDEPENDENTLY into identical logical representations
    /// — tabular values (including node/edge entities) AND EXPLAIN/PROFILE plan documents. Both transports
    /// wrap the SAME `ExecutionService`, so any difference is a pure encoding/decoding divergence.
    #[tokio::test]
    async fn grpc_parity_with_http() {
        use grax_wire::proto;
        use support::grpc;

        let path = tmp_path("grpc-parity");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db); // Ada, Grace, Alan + (Ada)-[:KNOWS]->(Grace)
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);
        let adapter =
            || grax_server::GrpcAdapter::new(svc.clone(), grax_server::GrpcConfig::default());

        // (1) Tabular values, including a node + an edge with properties.
        let read = "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a, r";
        let (http_status, http_bytes) = post_query(
            app.clone(),
            &wire_request(read, BTreeMap::new(), WireExecutionMode::Read),
        )
        .await;
        assert_eq!(http_status, StatusCode::OK);
        let http_read = http_table(&http_bytes);
        let (grpc_read, _) = grpc_run_table(
            &grpc::call_message(
                adapter(),
                "Run",
                &grpc_run_request(read, proto::ExecutionMode::Read),
            )
            .await,
        );
        assert_eq!(
            grpc_read, http_read,
            "gRPC and HTTP decode to identical logical tabular values (incl. entities)"
        );

        // (2) EXPLAIN plan document (no profile counters → exact equality).
        let explain = "EXPLAIN MATCH (p:Person) RETURN p.name";
        let (_, http_explain_bytes) = post_query(
            app.clone(),
            &wire_request(explain, BTreeMap::new(), WireExecutionMode::Auto),
        )
        .await;
        let http_explain = http_plan(&http_explain_bytes);
        let grpc_explain = grpc_run_plan(
            &grpc::call_message(
                adapter(),
                "Run",
                &grpc_run_request(explain, proto::ExecutionMode::Auto),
            )
            .await,
        );
        assert_eq!(
            grpc_explain, http_explain,
            "gRPC and HTTP decode to identical EXPLAIN plan documents"
        );

        // (3) PROFILE plan document (normalize the run-to-run `time_coarse`; keep rows/work + structure).
        let profile = "PROFILE MATCH (p:Person) RETURN p.name";
        let (_, http_profile_bytes) = post_query(
            app.clone(),
            &wire_request(profile, BTreeMap::new(), WireExecutionMode::Auto),
        )
        .await;
        let mut http_profile = http_plan(&http_profile_bytes);
        let mut grpc_profile = grpc_run_plan(
            &grpc::call_message(
                adapter(),
                "Run",
                &grpc_run_request(profile, proto::ExecutionMode::Auto),
            )
            .await,
        );
        assert!(
            grpc_profile.segments.iter().all(wire_plan_tree_is_profiled),
            "a PROFILE plan carries counters on every node"
        );
        normalize_plan_timing(&mut http_profile);
        normalize_plan_timing(&mut grpc_profile);
        assert_eq!(
            grpc_profile, http_profile,
            "gRPC and HTTP decode to identical PROFILE plan documents (ignoring elapsed time)"
        );

        // (4) The full scalar/collection/numeric matrix, DRIVEN over BOTH live transports via parameters: a
        //     JS-unsafe i64, -0.0, +inf, -inf, NaN, raw bytes, a list, and a map. Each transport encodes in
        //     its own form (tagged JSON vs native protobuf); both must DECODE to the same logical WireCells.
        let mut params: BTreeMap<String, WireCell> = BTreeMap::new();
        params.insert("i".to_owned(), WireCell::Int(9_007_199_254_740_993));
        params.insert("nz".to_owned(), WireCell::Float(-0.0));
        params.insert("pinf".to_owned(), WireCell::Float(f64::INFINITY));
        params.insert("ninf".to_owned(), WireCell::Float(f64::NEG_INFINITY));
        params.insert("nan".to_owned(), WireCell::Float(f64::NAN));
        params.insert("b".to_owned(), WireCell::Bytes(vec![0, 1, 2, 255]));
        params.insert(
            "l".to_owned(),
            WireCell::List(vec![WireCell::Int(1), WireCell::Str("x".to_owned())]),
        );
        params.insert(
            "m".to_owned(),
            WireCell::Map(BTreeMap::from([("k".to_owned(), WireCell::Int(2))])),
        );
        let matrix =
        "RETURN $i AS i, $nz AS nz, $pinf AS pinf, $ninf AS ninf, $nan AS nan, $b AS b, $l AS l, $m AS m";
        let (http_matrix_status, http_matrix_bytes) = post_query(
            app.clone(),
            &wire_request(matrix, params.clone(), WireExecutionMode::Read),
        )
        .await;
        assert_eq!(http_matrix_status, StatusCode::OK);
        let http_matrix = http_table(&http_matrix_bytes);
        let grpc_params: Vec<proto::Parameter> = params
            .iter()
            .map(|(name, cell)| proto::Parameter {
                name: name.clone(),
                value: Some(proto::wire_cell_to_value(cell)),
            })
            .collect();
        let (grpc_matrix, _) = grpc_run_table(
            &grpc::call_message(
                adapter(),
                "Run",
                &proto::RunRequest {
                    format_version: WIRE_VERSION.0,
                    statement: matrix.to_owned(),
                    parameters: grpc_params,
                    mode: proto::ExecutionMode::Read as i32,
                    query_handle: next_proto_query_handle(),
                    ..Default::default()
                },
            )
            .await,
        );
        assert_eq!(
            grpc_matrix, http_matrix,
            "gRPC and HTTP decode identical logical values for the full matrix \
         (i64 beyond JS-safe, -0.0, +/-inf, NaN, bytes, list, map)"
        );

        // (5) Path + entity value-codec parity. The v1 grammar cannot RETURN a Path, so this is proven at
        //     the shared value codec BOTH adapters use: the HTTP logical WireCell (`convert_value`) must
        //     equal the gRPC decode of its own protobuf encode (`wire_cell_to_value` then
        //     `value_to_wire_cell`) over the full ResultCell matrix — a node, an edge, a PATH, bytes, and a
        //     nested entity list.
        let http_logical =
            convert_value(&matrix_cells(), &MatrixResolver).expect("HTTP logical conversion");
        let grpc_logical = proto::value_to_wire_cell(&proto::wire_cell_to_value(&http_logical))
            .expect("gRPC value round-trips");
        assert_eq!(
        grpc_logical, http_logical,
        "the gRPC value codec preserves the full logical matrix (incl. Path/node/edge/bytes/nested \
         list) identically to the HTTP logical representation"
    );

        drop(svc);
    }

    /// `CREATE INDEX` driven through gRPC `Run` produces the SAME decoded DDL job/index/generation/
    /// state as HTTP `POST /query` on an equivalent fresh database, and the same durable catalog + job
    /// record — proving DDL has no path except `Run` and matches HTTP logically and durably.
    #[tokio::test]
    async fn grpc_ddl_via_run_matches_http_query() {
        use grax_wire::proto;
        use support::grpc;

        const CREATE: &str = "CREATE INDEX ON :Person(name)";

        // Database A: CREATE INDEX over gRPC Run.
        let path_grpc = tmp_path("grpc-ddl-grpc");
        let _g_grpc = TempPath(path_grpc.clone());
        let db_grpc = TemporaryDatabase::create(&path_grpc, |path| Database::create(path))
            .expect("create grpc db");
        seed(&db_grpc);
        let svc_grpc = ExecutionService::start(db_grpc.clone(), ServerConfig::default())
            .expect("start grpc svc");
        let grpc_out = grpc::call_message(
            grax_server::GrpcAdapter::new(svc_grpc.clone(), grax_server::GrpcConfig::default()),
            "Run",
            &grpc_run_request(CREATE, proto::ExecutionMode::Auto),
        )
        .await;
        let (g_job, g_index, g_generation, g_state) = grpc_run_ddl(&grpc_out);
        assert_eq!(
            g_state,
            WireIndexJobState::Building,
            "a fresh CREATE INDEX registers a Building job"
        );

        // Database B: the SAME statement over HTTP /query on an equivalent fresh database.
        let path_http = tmp_path("grpc-ddl-http");
        let _g_http = TempPath(path_http.clone());
        let db_http = TemporaryDatabase::create(&path_http, |path| Database::create(path))
            .expect("create http db");
        seed(&db_http);
        let svc_http = ExecutionService::start(db_http.clone(), ServerConfig::default())
            .expect("start http svc");
        let app = router(svc_http.clone(), 1_000_000);
        let (http_status, http_bytes) = post_query(
            app,
            &wire_request(CREATE, BTreeMap::new(), WireExecutionMode::Auto),
        )
        .await;
        assert_eq!(
            http_status,
            StatusCode::OK,
            "CREATE INDEX over HTTP succeeds"
        );
        let (h_job, h_index, h_generation, h_state) = decode_ddl(&http_bytes);

        // The decoded DDL registration shapes agree field-for-field (both fresh-DB-deterministic).
        assert_eq!(
            (g_job, g_index, g_generation, g_state),
            (h_job, h_index, h_generation, h_state),
            "gRPC and HTTP register the same durable index-DDL identifiers/state"
        );

        // The durable catalog + job record on the gRPC database confirm the registration (not the envelope
        // alone): the current index definition maps to the same (index_id, generation), and the durable job
        // record is a Building job with matching ids.
        let view = db_grpc.storage().snapshot_read().expect("read view");
        let (label_id, prop_id) = {
            let catalog = db_grpc.storage().catalog().expect("catalog");
            (
                catalog
                    .label_id("Person")
                    .expect("label lookup")
                    .expect("Person interned"),
                catalog
                    .propkey_id("name")
                    .expect("prop lookup")
                    .expect("name interned"),
            )
        };
        let (def_index, def_generation) = view
            .index_definition(label_id.get(), prop_id.get())
            .expect("definition lookup")
            .expect("the CREATE INDEX is durably present");
        assert_eq!(
            def_index.get(),
            g_index,
            "durable definition index id matches"
        );
        assert_eq!(
            def_generation.get(),
            g_generation,
            "durable definition generation matches"
        );
        let job = view
            .index_job(g_job)
            .expect("job lookup")
            .expect("the durable job record is present");
        assert_eq!(job.index_id.get(), g_index, "durable job index id matches");
        assert_eq!(
            job.generation.get(),
            g_generation,
            "durable job generation matches"
        );
        // A build (Create) job. Its LIFECYCLE status is not asserted: the shared index scheduler advances
        // a fresh registration Building -> Online asynchronously, so the durable status is a moving target
        // (the wire `state` above already pins the registration-time Building state, which HTTP matches).
        assert_eq!(
            job.kind,
            grax_storage::JobKind::Create,
            "the durable job record is a build job"
        );

        drop(svc_grpc);
        drop(svc_http);
    }

    /// 19.2 ADR-037 commit-truthfulness over gRPC, deterministically forced: with a tiny
    /// `max_response_message_bytes` (only the minimal `Committed` fits, so every DETAILED result
    /// overflows), a COMMITTED Write / index-DDL / write-PROFILE each returns a terminal `Committed`
    /// (never a false error implying rollback) AND its mutation is proven durable by re-querying; an
    /// UNCOMMITTED EXPLAIN whose plan overflows returns a Status (NOT `Committed`) with NO side effect.
    #[tokio::test]
    async fn grpc_commit_truthfulness_committed_fallback() {
        use grax_wire::proto;
        use support::grpc;

        // A cap at the minimal Committed floor: any detailed WriteResult/DdlResult/Plan overflows it.
        fn tiny_adapter(svc: &Arc<ExecutionService>) -> grax_server::GrpcAdapter {
            grax_server::GrpcAdapter::new(
                svc.clone(),
                grax_server::GrpcConfig {
                    max_response_message_bytes: grax_wire::proto::committed_row_batch_encoded_len(),
                    ..grax_server::GrpcConfig::default()
                },
            )
        }
        // The single terminal batch body of a committed non-read Run.
        fn single_body(outcome: &grpc::GrpcOutcome) -> proto::row_batch::Body {
            assert_eq!(
                outcome.status,
                tonic::Code::Ok,
                "a committed result is OK: {:?}",
                outcome.grpc_message
            );
            let batches = outcome.decode_all::<proto::RowBatch>();
            assert_eq!(batches.len(), 1, "one terminal batch");
            assert!(
                batches[0].handle.is_some(),
                "a non-read terminal confirms its admitted query handle"
            );
            batches[0].body.clone().expect("a terminal body")
        }

        // (i) A committed Write whose WriteResult overflows → Committed; the node is durable.
        {
            let path = tmp_path("grpc-commit-write");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            let svc = ExecutionService::start(db.clone(), ServerConfig::default())
                .expect("start service");
            let baseline = db.storage().node_count().unwrap();
            let out = grpc::call_message(
                tiny_adapter(&svc),
                "Run",
                &grpc_run_request(
                    "CREATE (n:GrpcCommit37 {k: 1}) RETURN n",
                    proto::ExecutionMode::Write,
                ),
            )
            .await;
            assert!(
                matches!(single_body(&out), proto::row_batch::Body::Committed(_)),
                "a committed Write whose detail overflows returns Committed, never a false error"
            );
            assert_eq!(
                db.storage().node_count().unwrap(),
                baseline + 1,
                "the write is durably committed despite the Committed fallback"
            );
            drop(svc);
        }
        // (ii) A committed index-DDL whose DdlResult overflows → Committed; the index is durable.
        {
            let path = tmp_path("grpc-commit-ddl");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed(&db); // interns Person + name
            let svc = ExecutionService::start(db.clone(), ServerConfig::default())
                .expect("start service");
            let out = grpc::call_message(
                tiny_adapter(&svc),
                "Run",
                &grpc_run_request("CREATE INDEX ON :Person(name)", proto::ExecutionMode::Auto),
            )
            .await;
            assert!(
                matches!(single_body(&out), proto::row_batch::Body::Committed(_)),
                "a committed index-DDL whose detail overflows returns Committed"
            );
            // Durable: the index definition is present.
            let (label_id, prop_id) = {
                let catalog = db.storage().catalog().expect("catalog");
                (
                    catalog.label_id("Person").unwrap().unwrap(),
                    catalog.propkey_id("name").unwrap().unwrap(),
                )
            };
            let view = db.storage().snapshot_read().expect("read view");
            assert!(
                view.index_definition(label_id.get(), prop_id.get())
                    .expect("definition lookup")
                    .is_some(),
                "the CREATE INDEX is durably registered despite the Committed fallback"
            );
            drop(svc);
        }
        // (iii) A committed write-PROFILE whose Plan overflows → Committed; the CREATE is durable.
        {
            let path = tmp_path("grpc-commit-wprofile");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            let svc = ExecutionService::start(db.clone(), ServerConfig::default())
                .expect("start service");
            let baseline = db.storage().node_count().unwrap();
            let out = grpc::call_message(
                tiny_adapter(&svc),
                "Run",
                &grpc_run_request(
                    "PROFILE CREATE (:GrpcCommitProfile37)",
                    proto::ExecutionMode::Auto,
                ),
            )
            .await;
            assert!(
                matches!(single_body(&out), proto::row_batch::Body::Committed(_)),
                "a committed write-PROFILE whose plan overflows returns Committed"
            );
            assert_eq!(
                db.storage().node_count().unwrap(),
                baseline + 1,
                "the profiled write is durably committed despite the Committed fallback"
            );
            drop(svc);
        }
        // (iv) An UNCOMMITTED EXPLAIN whose plan overflows → a Status (NOT Committed), with no side effect.
        {
            let path = tmp_path("grpc-explain-overflow");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed(&db);
            let svc = ExecutionService::start(db.clone(), ServerConfig::default())
                .expect("start service");
            let baseline = db.storage().node_count().unwrap();
            let out = grpc::call_message(
                tiny_adapter(&svc),
                "Run",
                &grpc_run_request(
                    "EXPLAIN MATCH (p:Person) RETURN p.name",
                    proto::ExecutionMode::Auto,
                ),
            )
            .await;
            assert_eq!(
                out.status,
                tonic::Code::ResourceExhausted,
                "an uncommitted EXPLAIN whose plan overflows is a Status, never Committed"
            );
            assert!(
                out.messages.is_empty(),
                "the overflow Status carries no terminal message"
            );
            assert_eq!(
                db.storage().node_count().unwrap(),
                baseline,
                "EXPLAIN has no side effect"
            );
            drop(svc);
        }
    }

    // ================================================================================================
    // Phase 5 Slice 19.3 — shared-Arc/governor identity, public Schema/Health gates, malformed survival,
    // the loopback-default listener, and the resolved-feature/no-start policy gates.
    // ================================================================================================

    /// HTTP and gRPC adapters hold POINTER-IDENTICAL clones of the ONE started
    /// `ExecutionService`, and that service, both adapters, and the database all observe the SAME
    /// `MemoryGovernor` — a single shared budget, not a transport-local one. An intentionally-held real
    /// governor reservation is observed IDENTICALLY through BOTH live Health surfaces. Finally the EXACT
    /// adapter objects are converted into their production Tower services (`into_router`/`into_service`)
    /// and driven, proving the identity holds through to the served surface.
    #[tokio::test]
    async fn http_and_grpc_share_explicit_service_arc_and_database_governor() {
        use grax_wire::proto;
        use support::grpc;

        let path = tmp_path("share-arc-governor");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);

        // Exactly ONE ExecutionService::start for the whole surface under test.
        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start once");

        // Build BOTH production adapters from two explicit Arc::clone(&service) — no second start.
        let http_adapter = HttpAdapter::new(Arc::clone(&service), 1_000_000, 4 * 1024 * 1024);
        let grpc_adapter = GrpcAdapter::new(Arc::clone(&service), GrpcConfig::default());

        // (A1) Pointer identity: the original, the HTTP adapter's, and the gRPC adapter's service Arc are
        //      the SAME allocation.
        assert!(
            Arc::ptr_eq(&service, http_adapter.execution_service()),
            "the HTTP adapter holds the started service Arc"
        );
        assert!(
            Arc::ptr_eq(&service, grpc_adapter.execution_service()),
            "the gRPC adapter holds the started service Arc"
        );
        assert!(
            Arc::ptr_eq(
                http_adapter.execution_service(),
                grpc_adapter.execution_service()
            ),
            "both adapters hold pointer-identical clones of the same service"
        );

        // (A2) One governor: HTTP-governor, gRPC-governor, and db.governor() all satisfy `is_same`
        //      (Arc::ptr_eq under the hood — never a second budget).
        let db_gov: &MemoryGovernor = db.governor();
        let http_gov = http_adapter.execution_service().governor();
        let grpc_gov = grpc_adapter.execution_service().governor();
        assert!(http_gov.is_same(db_gov), "HTTP governor is the db governor");
        assert!(grpc_gov.is_same(db_gov), "gRPC governor is the db governor");
        assert!(
            http_gov.is_same(grpc_gov),
            "both adapters share one governor"
        );

        // Hold a REAL reservation through db.governor(); it must be visible on the one shared budget.
        const HELD: usize = 64 * 1024;
        let baseline = service.reserved_bytes();
        let held = db_gov
            .try_reserve(MemoryOwner::Logging, HELD)
            .expect("reserve on the shared governor");
        assert_eq!(
            service.reserved_bytes(),
            baseline + HELD,
            "the held reservation is visible on the shared governor"
        );

        // Convert the EXACT adapters into their production Tower services and DRIVE both Health surfaces
        // WHILE the reservation is held. gRPC Health first (consumes grpc_adapter via into_service):
        let grpc_health_out = grpc::call_message(
            grpc_adapter,
            "Health",
            &proto::AdminRequest {
                format_version: WIRE_VERSION.0,
            },
        )
        .await;
        assert_eq!(grpc_health_out.status, tonic::Code::Ok, "gRPC Health is OK");
        let grpc_health = grpc_health_out.decode_one::<proto::HealthResponse>();

        // HTTP Health next (consumes http_adapter via into_router):
        let http_app = http_adapter.into_router();
        let (http_status, http_bytes) = get_health(http_app).await;
        assert_eq!(http_status, StatusCode::OK, "HTTP Health is 200");
        let http_health: WireHealthResponse =
            from_json(std::str::from_utf8(&http_bytes).expect("utf8")).expect("decode health");

        // Identical scheduler_id / config_fingerprint / counters via BOTH surfaces, matching the service.
        assert_eq!(grpc_health.scheduler_id, service.scheduler_id());
        assert_eq!(http_health.scheduler_id, service.scheduler_id());
        assert_eq!(grpc_health.config_fingerprint, service.config_fingerprint());
        assert_eq!(http_health.config_fingerprint, service.config_fingerprint());
        assert_eq!(grpc_health.active_reads, http_health.active_reads);
        assert_eq!(grpc_health.active_writes, http_health.active_writes);
        assert_eq!(grpc_health.read_queue_depth, http_health.read_queue_depth);

        // The intentionally-held shared reservation is observed IDENTICALLY through both surfaces.
        assert_eq!(
            grpc_health.reserved_bytes, http_health.reserved_bytes,
            "both surfaces observe the same reserved-bytes on the shared governor"
        );
        assert_eq!(
            grpc_health.reserved_bytes,
            (baseline + HELD) as u64,
            "both surfaces observe the intentionally-held reservation"
        );

        drop(held);
        drop(service);
    }

    /// `Schema` returns exactly the governed native schema lists in stable ascending
    /// dictionary-id order, and passes INDEPENDENTLY of Run/Health (no other RPC is called here). The
    /// seed interns `Person`; `name` then `age`; `KNOWS` — so the lists are exactly those, in that order.
    #[tokio::test]
    async fn grpc_schema() {
        use grax_wire::proto;
        use support::grpc;

        let path = tmp_path("grpc-schema");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        let out = grpc::call_message(
            GrpcAdapter::new(svc.clone(), GrpcConfig::default()),
            "Schema",
            &proto::AdminRequest {
                format_version: WIRE_VERSION.0,
            },
        )
        .await;
        assert_eq!(
            out.status,
            tonic::Code::Ok,
            "Schema is OK: {:?}",
            out.grpc_message
        );
        let schema = out.decode_one::<proto::SchemaResponse>();
        assert_eq!(schema.format_version, WIRE_VERSION.0);
        // Exact ascending dictionary-id order (interning order in `seed`).
        assert_eq!(
            schema.labels,
            ["Person"],
            "labels in ascending dictionary-id order"
        );
        assert_eq!(
            schema.property_keys,
            ["name", "age"],
            "property keys in ascending dictionary-id (interning) order"
        );
        assert_eq!(
            schema.relationship_types,
            ["KNOWS"],
            "relationship types in ascending dictionary-id order"
        );
        // The x-request-id correlation metadata is present on the success response.
        assert!(out.request_id.is_some(), "Schema response is correlated");

        drop(svc);
    }

    /// `Health` returns the shared live state/counters/identities and passes INDEPENDENTLY of
    /// Run/Schema. On a fresh idle service: state Running, zero counters, and the service's own scheduler
    /// id / config fingerprint.
    #[tokio::test]
    async fn grpc_health() {
        use grax_wire::proto;
        use support::grpc;

        let path = tmp_path("grpc-health");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        let out = grpc::call_message(
            GrpcAdapter::new(svc.clone(), GrpcConfig::default()),
            "Health",
            &proto::AdminRequest {
                format_version: WIRE_VERSION.0,
            },
        )
        .await;
        assert_eq!(
            out.status,
            tonic::Code::Ok,
            "Health is OK: {:?}",
            out.grpc_message
        );
        let health = out.decode_one::<proto::HealthResponse>();
        assert_eq!(health.format_version, WIRE_VERSION.0);
        assert_eq!(
            health.state,
            proto::ServiceState::Running as i32,
            "state Running"
        );
        assert_eq!(health.active_reads, 0, "no active reads on an idle service");
        assert_eq!(
            health.active_writes, 0,
            "no active writes on an idle service"
        );
        assert_eq!(
            health.read_queue_depth, 0,
            "no queued reads on an idle service"
        );
        assert_eq!(health.scheduler_id, svc.scheduler_id(), "live scheduler id");
        assert_eq!(
            health.config_fingerprint,
            svc.config_fingerprint(),
            "live config fingerprint"
        );
        assert_eq!(
            health.capabilities,
            Some(proto::wire_capability_advertisement_to_proto(
                &expected_live_capabilities()
            )),
            "gRPC Health advertises the exact truthful S3a-d production baseline"
        );
        assert!(out.request_id.is_some(), "Health response is correlated");

        drop(svc);
    }

    /// Every malformed/truncated/oversize gRPC request is a sanitized non-OK Status, produces no
    /// mutation, correlates with an `x-request-id`, and does NOT poison the service — a valid Health
    /// request on the SAME service immediately afterward succeeds. A SENTINEL embedded in the malformed
    /// bytes appears NOWHERE in any Status message/details/metadata or captured `grax_server::access` log.
    #[tokio::test]
    async fn grpc_malformed_request_is_sanitized_and_server_survives() {
        use grax_wire::proto;
        use support::grpc;

        // A raw payload that MUST NOT leak into any client-visible surface or captured log.
        const SENTINEL: &str = "SENTINEL::MATCH (n {ssn:'123-45-6789'}) panic@src/x.rs:42";

        let capture = support::install_capture();
        let baseline_events = capture.lock().unwrap().len();

        let path = tmp_path("grpc-malformed-survives");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db); // so the survival Health has a real schema and a subsequent read could return rows
                   // A modest whole-request cap so an over-cap declared length is easy to craft.
        let cfg = GrpcConfig {
            max_request_bytes: 1024,
            ..GrpcConfig::default()
        };
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let adapter = || GrpcAdapter::new(svc.clone(), cfg);
        let baseline_nodes = db.storage().node_count().unwrap();

        // A raw framed-bytes gRPC call (bypassing the message encoder) → its fully-collected outcome.
        async fn raw_call(adapter: GrpcAdapter, method: &str, raw: Vec<u8>) -> grpc::GrpcOutcome {
            grpc::call(adapter, method, bytes::Bytes::from(raw))
                .await
                .finish()
                .await
        }

        // Assert one malformed outcome is a sanitized, correlated, non-OK Status carrying no SENTINEL — and
        // that EXACTLY ONE `grax_server::access` event correlates with that request's id (the wrapper logs
        // a codec-level failure once; the adapter logs a handler-reached failure once; never both).
        fn assert_sanitized(
            outcome: &grpc::GrpcOutcome,
            label: &str,
            capture: &std::sync::Arc<std::sync::Mutex<Vec<support::CapturedEvent>>>,
        ) {
            assert_ne!(
                outcome.status,
                tonic::Code::Ok,
                "{label}: a malformed request must be a non-OK Status"
            );
            let id = outcome.request_id.as_deref().unwrap_or_else(|| {
                panic!("{label}: the failure is correlated with an x-request-id")
            });
            if let Some(message) = &outcome.grpc_message {
                assert!(
                    !message.contains(SENTINEL),
                    "{label}: Status message leaked the sentinel"
                );
            }
            if let Some(details) = &outcome.details {
                assert!(
                    !String::from_utf8_lossy(details).contains(SENTINEL),
                    "{label}: Status details leaked the sentinel"
                );
            }
            assert!(
                !id.contains(SENTINEL),
                "{label}: request id leaked the sentinel"
            );
            // Exactly ONE access event correlates with this request id.
            let events = capture.lock().unwrap();
            let count = events
                .iter()
                .filter(|e| e.target == support::TARGET_ACCESS && e.field("request_id") == Some(id))
                .count();
            assert_eq!(
            count, 1,
            "{label}: exactly one grax_server::access event must correlate with request id {id}"
        );
        }

        // (1) A truncated 5-byte gRPC prefix (only 3 bytes) — incomplete framing.
        assert_sanitized(
            &raw_call(adapter(), "Run", vec![0u8, 0, 0]).await,
            "truncated prefix",
            &capture,
        );

        // (2) A prefix declaring a length LARGER than the available bytes (declared 500, ≤ cap, but only
        //     8 bytes follow) — an incomplete message.
        let mut short = vec![0u8];
        short.extend_from_slice(&500u32.to_be_bytes());
        short.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
        assert_sanitized(
            &raw_call(adapter(), "Run", short).await,
            "declared > available",
            &capture,
        );

        // (3) A declared length OVER the configured cap → the rich RequestTooLarge preflight rejects it
        //     BEFORE decode (gRPC ResourceExhausted), never materializing the request.
        let mut over_cap = vec![0u8];
        over_cap.extend_from_slice(&100_000u32.to_be_bytes());
        over_cap.extend_from_slice(&[0u8; 8]);
        let over_cap_out = raw_call(adapter(), "Run", over_cap).await;
        assert_sanitized(&over_cap_out, "declared > cap", &capture);
        assert_eq!(
            over_cap_out.status,
            tonic::Code::ResourceExhausted,
            "an over-cap declared length is a rich RequestTooLarge (ResourceExhausted)"
        );

        // (4) An invalid protobuf body that CARRIES THE SENTINEL: a length-delimited field 3 declaring a
        //     4-billion-byte length with only the sentinel following → a prost decode failure. The framed
        //     length is small (≤ cap), so it passes the preflight and reaches (and fails) the codec.
        let mut invalid = vec![0x1Au8]; // field 3 (parameters), wire type 2 (length-delimited)
        invalid.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]); // an enormous length varint
        invalid.extend_from_slice(SENTINEL.as_bytes());
        assert_sanitized(
            &raw_call(adapter(), "Run", grpc::frame(&invalid).to_vec()).await,
            "invalid protobuf body (sentinel-bearing)",
            &capture,
        );

        // (5) A missing required value oneof (a Parameter with a name but no value).
        let missing_oneof = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: "RETURN $p AS p".to_owned(),
            parameters: vec![proto::Parameter {
                name: "p".to_owned(),
                value: None,
            }],
            mode: proto::ExecutionMode::Read as i32,
            query_handle: next_proto_query_handle(),
            ..Default::default()
        };
        assert_sanitized(
            &grpc::call_message(adapter(), "Run", &missing_oneof).await,
            "missing value oneof",
            &capture,
        );

        // (6) An unspecified/unknown execution mode.
        let bad_mode = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: "RETURN 1".to_owned(),
            parameters: vec![],
            mode: proto::ExecutionMode::Unspecified as i32,
            query_handle: next_proto_query_handle(),
            ..Default::default()
        };
        assert_sanitized(
            &grpc::call_message(adapter(), "Run", &bad_mode).await,
            "unspecified mode",
            &capture,
        );

        // (7) Duplicate parameters (the same name twice).
        let dup_params = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: "RETURN $p AS p".to_owned(),
            parameters: vec![
                proto::Parameter {
                    name: "p".to_owned(),
                    value: Some(proto::wire_cell_to_value(&WireCell::Int(1))),
                },
                proto::Parameter {
                    name: "p".to_owned(),
                    value: Some(proto::wire_cell_to_value(&WireCell::Int(2))),
                },
            ],
            mode: proto::ExecutionMode::Read as i32,
            query_handle: next_proto_query_handle(),
            ..Default::default()
        };
        assert_sanitized(
            &grpc::call_message(adapter(), "Run", &dup_params).await,
            "duplicate parameters",
            &capture,
        );

        // (8) An unsupported format version.
        for version in [WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1] {
            let bad_version = proto::RunRequest {
                format_version: version,
                statement: "RETURN 1".to_owned(),
                parameters: vec![],
                mode: proto::ExecutionMode::Read as i32,
                ..Default::default()
            };
            let bad_version_out = grpc::call_message(adapter(), "Run", &bad_version).await;
            assert_sanitized(&bad_version_out, "unsupported version", &capture);
            assert_eq!(
                bad_version_out.status,
                tonic::Code::FailedPrecondition,
                "an unsupported version is UnsupportedVersion (FailedPrecondition)"
            );
        }

        // (9) The admin calls refuse another version too.
        for format_version in [WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1] {
            for method in ["Schema", "Health"] {
                let request = proto::AdminRequest { format_version };
                let out = grpc::call_message(adapter(), method, &request).await;
                assert_sanitized(&out, "unsupported admin version", &capture);
                assert_eq!(
                    out.status,
                    tonic::Code::FailedPrecondition,
                    "{method} must refuse version {format_version}"
                );
            }
        }

        // NO mutation resulted from any malformed request.
        assert_eq!(
            db.storage().node_count().unwrap(),
            baseline_nodes,
            "no malformed request produced a mutation"
        );

        // The SENTINEL appears in NO captured event field (across this test's whole run).
        let events = capture.lock().unwrap().clone();
        for event in &events[baseline_events.min(events.len())..] {
            support::assert_no_sentinel(&event.fields, SENTINEL);
        }

        // SURVIVAL: a valid Health request on the SAME service immediately afterward succeeds.
        let health_out = grpc::call_message(
            adapter(),
            "Health",
            &proto::AdminRequest {
                format_version: WIRE_VERSION.0,
            },
        )
        .await;
        assert_eq!(
            health_out.status,
            tonic::Code::Ok,
            "the server survived every malformed request and serves the next one: {:?}",
            health_out.grpc_message
        );
        let health = health_out.decode_one::<proto::HealthResponse>();
        assert_eq!(
            health.state,
            proto::ServiceState::Running as i32,
            "still Running"
        );

        drop(svc);
    }

    /// S3a-c request-policy proof: mandatory handles and optional requested deadlines are validated
    /// before admission over gRPC and HTTP; zero policy values reject, while valid values execute.
    #[tokio::test]
    async fn mandatory_handle_and_requested_deadline_preserve_timeout_precedence() {
        use grax_wire::proto;
        use support::grpc;

        let path = tmp_path("reserved-fields-live-timeout");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let adapter = || GrpcAdapter::new(svc.clone(), GrpcConfig::default());
        let baseline_nodes = db.storage().node_count().unwrap();

        let plain_run = || proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: "MATCH (p:Person) RETURN p.name AS name".to_owned(),
            parameters: vec![],
            mode: proto::ExecutionMode::Read as i32,
            query_handle: next_proto_query_handle(),
            ..Default::default()
        };
        // A genuine mutation statement so a rejected-vs-dispatched request is an observable
        // difference (a rejected read leaves storage unchanged either way, which would make a
        // no-mutation assertion vacuous).
        const MUTATING_STMT: &str = "CREATE (n:Person {name: 'reserved-field-must-not-create'})";
        let plain_write_run = || proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: MUTATING_STMT.to_owned(),
            parameters: vec![],
            mode: proto::ExecutionMode::Write as i32,
            query_handle: next_proto_query_handle(),
            ..Default::default()
        };

        // A canonical mandatory handle succeeds over gRPC.
        let canonical = grpc::call_message(adapter(), "Run", &plain_run()).await;
        assert_eq!(
            canonical.status,
            tonic::Code::Ok,
            "a canonical query handle must succeed"
        );

        // Sub-millisecond canonicalization is proven by the pure policy test; use a generous live
        // timeout here so transport scheduling cannot make this success assertion timing-sensitive.
        let canonical_generous_timeout =
            grpc::call_message_with_header(adapter(), "Run", &plain_run(), "grpc-timeout", "10S")
                .await;
        assert_eq!(
            canonical_generous_timeout.status,
            tonic::Code::Ok,
            "a generous grpc-timeout must still let a canonical request succeed, got {:?}",
            canonical_generous_timeout.grpc_message
        );

        // Missing/malformed handles and zero policy values reject before mutation dispatch.
        for (label, request) in [
            (
                "missing query_handle",
                proto::RunRequest {
                    query_handle: None,
                    ..plain_write_run()
                },
            ),
            (
                "noncanonical query_handle",
                proto::RunRequest {
                    query_handle: Some(proto::QueryHandle {
                        value: format!("{}B", "A".repeat(21)),
                    }),
                    ..plain_write_run()
                },
            ),
            (
                "zero requested_deadline",
                proto::RunRequest {
                    requested_deadline: Some(proto::RequestedDeadline { timeout_ms: 0 }),
                    ..plain_write_run()
                },
            ),
            (
                "noncanonical handle and requested_deadline",
                proto::RunRequest {
                    query_handle: Some(proto::QueryHandle {
                        value: format!("{}B", "A".repeat(21)),
                    }),
                    requested_deadline: Some(proto::RequestedDeadline { timeout_ms: 5_000 }),
                    ..plain_write_run()
                },
            ),
        ] {
            let out = grpc::call_message(adapter(), "Run", &request).await;
            assert_eq!(
                out.status,
                tonic::Code::InvalidArgument,
                "{label}: invalid control input must be rejected, got {:?}",
                out.grpc_message
            );

            // The same rejection under a live, generous grpc-timeout stays InvalidArgument.
            let out_with_timeout =
                grpc::call_message_with_header(adapter(), "Run", &request, "grpc-timeout", "10S")
                    .await;
            assert_eq!(
                out_with_timeout.status,
                tonic::Code::InvalidArgument,
                "{label} under a live grpc-timeout must remain InvalidArgument, got {:?}",
                out_with_timeout.grpc_message
            );

            // No node was created by this rejected mutation — the request never reached dispatch.
            assert_eq!(
                db.storage().node_count().unwrap(),
                baseline_nodes,
                "{label}: rejected input must not create a node"
            );
        }

        let requested_write = || proto::RunRequest {
            requested_deadline: Some(proto::RequestedDeadline { timeout_ms: 5_000 }),
            ..plain_write_run()
        };
        let requested_out = grpc::call_message(adapter(), "Run", &requested_write()).await;
        assert_eq!(requested_out.status, tonic::Code::Ok);
        let dual_source = grpc::call_message_with_header(
            adapter(),
            "Run",
            &requested_write(),
            "grpc-timeout",
            "10S",
        )
        .await;
        assert_eq!(dual_source.status, tonic::Code::Ok);
        assert_eq!(db.storage().node_count().unwrap(), baseline_nodes + 2);

        // Version precedence: an unsupported version wins even when the handle is malformed.
        for version in [WIRE_VERSION.0 - 1, WIRE_VERSION.0 + 1] {
            let unsupported_and_malformed = proto::RunRequest {
                format_version: version,
                query_handle: Some(proto::QueryHandle {
                    value: format!("{}B", "A".repeat(21)),
                }),
                ..plain_write_run()
            };
            let precedence_out =
                grpc::call_message(adapter(), "Run", &unsupported_and_malformed).await;
            assert_eq!(
                precedence_out.status,
                tonic::Code::FailedPrecondition,
                "the version check must win over handle validation, got {:?}",
                precedence_out.grpc_message
            );
        }
        assert_eq!(
            db.storage().node_count().unwrap(),
            baseline_nodes + 2,
            "the unsupported-version request must not create a node"
        );

        let admission_handle = next_proto_query_handle();
        let malformed_statement = proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: "THIS IS NOT VALID @".to_owned(),
            parameters: vec![],
            mode: proto::ExecutionMode::Read as i32,
            query_handle: admission_handle.clone(),
            ..Default::default()
        };
        let malformed_out = grpc::call_message(adapter(), "Run", &malformed_statement).await;
        assert_eq!(malformed_out.status, tonic::Code::InvalidArgument);
        let retained_retry = proto::RunRequest {
            statement: "RETURN 1".to_owned(),
            ..malformed_statement
        };
        let retained_out = grpc::call_message(adapter(), "Run", &retained_retry).await;
        assert_eq!(
            retained_out.status,
            tonic::Code::InvalidArgument,
            "the handle registered before parse remains retained after admission failure"
        );

        // Equivalent invalid HTTP inputs reject before mutation.
        let app = router(svc.clone(), 1_000_000);
        for (label, extra_fields) in [
            ("missing query_handle", serde_json::json!({})),
            (
                "noncanonical query_handle",
                serde_json::json!({"query_handle": format!("{}B", "A".repeat(21))}),
            ),
            (
                "zero requested_deadline",
                serde_json::json!({
                    "query_handle": next_query_handle().as_str(),
                    "requested_deadline": {"timeout_ms": 0}
                }),
            ),
            (
                "noncanonical handle and requested_deadline",
                serde_json::json!({
                    "query_handle": format!("{}B", "A".repeat(21)),
                    "requested_deadline": {"timeout_ms": 5000}
                }),
            ),
        ] {
            let mut body = serde_json::json!({
                "statement": MUTATING_STMT,
                "params": {},
                "mode": "write",
                "framing": "json",
                "format_version": WIRE_VERSION.0,
            });
            body.as_object_mut()
                .unwrap()
                .extend(extra_fields.as_object().unwrap().clone());
            let (status, bytes) = post_raw(app.clone(), body.to_string()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{label}: HTTP status");
            let err = decode_error(&bytes);
            assert_eq!(
                err.message,
                ErrorCode::InvalidArgument.public_message(),
                "{label}: invalid control input maps to the sanitized InvalidArgument message"
            );
            assert_eq!(
                db.storage().node_count().unwrap(),
                baseline_nodes + 2,
                "{label}: rejected input must not create a node over HTTP"
            );
        }

        let requested_http = WireRequest {
            requested_deadline: Some(grax_wire::WireRequestedDeadline { timeout_ms: 5_000 }),
            ..wire_request(MUTATING_STMT, BTreeMap::new(), WireExecutionMode::Write)
        };
        let (requested_status, _) = post_query(app.clone(), &requested_http).await;
        assert_eq!(requested_status, StatusCode::OK);
        assert_eq!(db.storage().node_count().unwrap(), baseline_nodes + 3);

        // A canonical handle over HTTP succeeds.
        let ok_req = wire_request(
            "MATCH (p:Person) RETURN p.name AS name",
            BTreeMap::new(),
            WireExecutionMode::Auto,
        );
        let (status2, _bytes2) = post_query(app, &ok_req).await;
        assert_eq!(
            status2,
            StatusCode::OK,
            "a canonical handle must succeed over HTTP"
        );

        drop(svc);
    }

    /// Seed one `Person` node whose `name` is `bytes` bytes long — a response cell drawn from STORAGE (not
    /// a request parameter, which the inbound cap would reject), so a READ/write can emit a cell larger than
    /// `MAX_VALUE_BYTES`.
    fn seed_oversize_name(db: &Database, bytes: usize) {
        let w = db.storage().begin_write().expect("begin seed write");
        let person = w.intern_label("Person").expect("intern label");
        let name = w.intern_propkey("name").expect("intern propkey");
        let mut props = PropMap::new();
        props.insert(name, Value::Str("x".repeat(bytes)));
        w.create_node(vec![person], props).expect("create node");
        w.commit().expect("commit seed");
    }

    /// Seed one `Person` node whose `deep` property is a list nested PAST `MAX_NESTING_DEPTH`.
    fn seed_over_deep(db: &Database) {
        let w = db.storage().begin_write().expect("begin seed write");
        let person = w.intern_label("Person").expect("intern label");
        let deep = w.intern_propkey("deep").expect("intern propkey");
        let mut value = Value::Int(1);
        for _ in 0..(MAX_NESTING_DEPTH + 5) {
            value = Value::List(vec![value]);
        }
        let mut props = PropMap::new();
        props.insert(deep, value);
        w.create_node(vec![person], props).expect("create node");
        w.commit().expect("commit seed");
    }

    /// 19.3 / A13 / D9: per-cell response limits hold EVEN when the whole-message byte cap is well ABOVE
    /// 1 MiB. (i) A read cell over `MAX_VALUE_BYTES` is a `ResourceExhausted` Status. (ii) A read value
    /// nested past `MAX_NESTING_DEPTH` is stopped during execution by the result-nesting cap
    /// (`max_result_nesting_depth`, 64); in this single-row read no row exists yet, so the stream is
    /// the Header and an in-band `ResourceLimit` error terminal under a real status-0 trailer; the
    /// response converter's own nesting rejection is witnessed by `grpc.rs` `phase5_tests`. (iii) A
    /// COMMITTED write whose detailed row overflows still returns `Committed` (ADR-037) and stays
    /// durable. Cases (i) and (iii) FAIL against an unchecked response path (which would
    /// stream/return the over-limit cell).
    #[tokio::test]
    async fn grpc_response_enforces_per_cell_limits_above_the_message_cap() {
        use grax_wire::proto;
        use support::grpc;

        // Byte caps well ABOVE MAX_VALUE_BYTES (1 MiB), so the per-cell ceiling is the binding limit.
        fn big_cap_config() -> ServerConfig {
            ServerConfig {
                max_batch_bytes: 4 * 1024 * 1024,
                ..ServerConfig::default()
            }
        }
        fn big_cap_adapter(svc: &Arc<ExecutionService>) -> GrpcAdapter {
            GrpcAdapter::new(
                svc.clone(),
                GrpcConfig {
                    max_response_message_bytes: 8 * 1024 * 1024,
                    ..GrpcConfig::default()
                },
            )
        }
        const OVERSIZE: usize = MAX_VALUE_BYTES + 4096;

        // (i) A READ whose single cell exceeds MAX_VALUE_BYTES → ResponseBufferOverflow Status (never a
        //     clean/partial stream), despite the 8 MiB message cap.
        {
            let path = tmp_path("grpc-resp-oversize-read");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed_oversize_name(&db, OVERSIZE);
            let svc = ExecutionService::start(db.clone(), big_cap_config()).expect("start service");
            assert!(
            svc.max_batch_bytes() > MAX_VALUE_BYTES,
            "the whole-message cap is above MAX_VALUE_BYTES, so it cannot mask the per-cell check"
        );
            let out = grpc::call_message(
                big_cap_adapter(&svc),
                "Run",
                &grpc_run_request(
                    "MATCH (p:Person) RETURN p.name AS name",
                    proto::ExecutionMode::Read,
                ),
            )
            .await;
            assert_eq!(
                out.status,
                tonic::Code::ResourceExhausted,
                "an over-MAX_VALUE_BYTES read cell is a ResponseBufferOverflow Status: {:?}",
                out.grpc_message
            );
            let has_terminal = out
                .decode_all::<proto::RowBatch>()
                .iter()
                .any(|b| matches!(b.body, Some(proto::row_batch::Body::Terminal(_))));
            assert!(
                !has_terminal,
                "the stream terminated with a Status, never a clean/partial Terminal"
            );
            // The producer holds its database share until just before it returns its permit.
            assert!(
                wait_until(|| svc.active_reads() == 0),
                "the abandoned read ends its producer"
            );
            drop(svc);
        }

        // (ii) A READ whose value is nested past MAX_NESTING_DEPTH → stopped by the execution result-
        //      nesting cap before any row: Header, then a ResourceLimit error terminal, no Rows, and a
        //      real (not synthesized) status-0 trailer.
        {
            let path = tmp_path("grpc-resp-over-deep-read");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed_over_deep(&db);
            let svc = ExecutionService::start(db.clone(), big_cap_config()).expect("start service");
            let out = grpc::call_message(
                big_cap_adapter(&svc),
                "Run",
                &grpc_run_request(
                    "MATCH (p:Person) RETURN p.deep AS deep",
                    proto::ExecutionMode::Read,
                ),
            )
            .await;
            assert_eq!(
                (out.status, out.status_source),
                (tonic::Code::Ok, grpc::StatusSource::Trailers),
                "the error terminal is in-band, under a real status-0 trailer: {:?}",
                out.grpc_message
            );
            let batches = out.decode_all::<proto::RowBatch>();
            assert_eq!(
                batches.len(),
                2,
                "exactly a Header and one terminal, never Rows"
            );
            assert!(
                matches!(batches[0].body, Some(proto::row_batch::Body::Header(_))),
                "the Header comes first"
            );
            let Some(proto::row_batch::Body::Terminal(terminal)) = &batches[1].body else {
                panic!("the second message is the terminal: {:?}", batches[1].body);
            };
            let Some(proto::terminal_envelope::Body::Error(error)) = &terminal.body else {
                panic!("the terminal is an error terminal: {:?}", terminal.body);
            };
            assert_eq!(
                error.code,
                proto::ErrorCode::ResourceLimit as i32,
                "the result-nesting cap is a ResourceLimit error"
            );
            drop(svc);
        }

        // (iii) A COMMITTED write whose detailed row overflows MAX_VALUE_BYTES → Committed (ADR-037) +
        //       durable, despite the 8 MiB message cap (which would otherwise return the full WriteResult).
        {
            let path = tmp_path("grpc-resp-oversize-write");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed_oversize_name(&db, OVERSIZE); // a Person with a > 1 MiB name to copy
            let svc = ExecutionService::start(db.clone(), big_cap_config()).expect("start service");
            let baseline = db.storage().node_count().unwrap();
            let out = grpc::call_message(
                big_cap_adapter(&svc),
                "Run",
                &grpc_run_request(
                    "MATCH (p:Person) CREATE (c:Copy {v: p.name}) RETURN c.v AS v",
                    proto::ExecutionMode::Write,
                ),
            )
            .await;
            assert_eq!(
                out.status,
                tonic::Code::Ok,
                "a committed write is OK: {:?}",
                out.grpc_message
            );
            let batches = out.decode_all::<proto::RowBatch>();
            assert_eq!(batches.len(), 1, "one terminal batch");
            assert!(
            matches!(batches[0].body, Some(proto::row_batch::Body::Committed(_))),
            "a committed write whose detailed row overflows MAX_VALUE_BYTES returns Committed, never a \
             false error implying rollback"
        );
            assert_eq!(
                db.storage().node_count().unwrap(),
                baseline + 1,
                "the CREATE is durably committed despite the Committed fallback"
            );
            drop(svc);
        }
    }

    // ================================================================================================
    // H1 (R11/U-44): the protobuf response carrier budget inside the logical 64. Owner decision
    // 2026-12-10: reads refuse with a typed InvalidArgument Status; committed writes fall back to the
    // correlated Committed acknowledgement. Deep values are seeded through storage, never request
    // parameters (whose own decodable bound is H2's).
    // ================================================================================================

    fn core_list(depth: usize, leaf: Value) -> Value {
        (0..depth).fold(leaf, |value, _| Value::List(vec![value]))
    }

    fn core_map(depth: usize, leaf: Value) -> Value {
        (0..depth).fold(leaf, |value, _| {
            Value::Map(BTreeMap::from([("k".to_owned(), value)]))
        })
    }

    /// The wire cell of an int/list/map storage value.
    fn wire_of(value: &Value) -> WireCell {
        match value {
            Value::Int(n) => WireCell::Int(*n),
            Value::List(items) => WireCell::List(items.iter().map(wire_of).collect()),
            Value::Map(map) => WireCell::Map(
                map.iter()
                    .map(|(key, value)| (key.clone(), wire_of(value)))
                    .collect(),
            ),
            other => panic!("unexpected seeded value {other:?}"),
        }
    }

    /// The protobuf `Value` the server would emit for an int/list/map storage value (unchecked).
    fn proto_of(value: &Value) -> grax_wire::proto::Value {
        grax_wire::proto::wire_cell_to_value(&wire_of(value))
    }

    /// One node per `(label, value)`, with the value under property `v`, in one seed commit.
    fn seed_labelled_values(db: &Database, cases: &[(String, Value)]) {
        let w = db.storage().begin_write().expect("begin seed write");
        let v = w.intern_propkey("v").expect("intern propkey");
        for (label, value) in cases {
            let label = w.intern_label(label).expect("intern label");
            let mut props = PropMap::new();
            props.insert(v, value.clone());
            w.create_node(vec![label], props).expect("create node");
        }
        w.commit().expect("commit seed");
    }

    /// Only depth can reject: the unchecked would-be message fits the per-cell cap and `cap`.
    fn assert_fits_by_bytes(batch: &grax_wire::proto::RowBatch, cap: usize, label: &str) {
        let len = grax_wire::proto::row_batch_encoded_len(batch);
        assert!(
            len < MAX_VALUE_BYTES && len <= cap,
            "{label}: the would-be message ({len} bytes) fits every byte cap"
        );
    }

    /// H_READ_DEPTH_TEST. Live gRPC reads at the protobuf carrier boundaries: lists 48/49, maps 32/33,
    /// both shapes at 64/65, a mixed chain at and just past the budget and the node entity wrapper.
    /// Every emitted message is decoded with stock prost and the status source is the real trailers.
    #[tokio::test]
    async fn grpc_read_response_depth_boundaries() {
        use grax_wire::proto::{self, row_batch::Body};
        use support::grpc;

        #[derive(Clone, Copy, Debug)]
        enum Expect {
            Fits,
            Refused,
            ResourceLimit,
        }
        let mixed = |outer_lists: usize| {
            core_list(
                outer_lists,
                core_map(8, core_list(12, core_map(8, Value::Int(1)))),
            )
        };
        let cases: Vec<(&str, Value, bool, Expect)> = vec![
            ("RL48", core_list(48, Value::Int(1)), false, Expect::Fits),
            ("RL49", core_list(49, Value::Int(1)), false, Expect::Refused),
            ("RM32", core_map(32, Value::Int(1)), false, Expect::Fits),
            ("RM33", core_map(33, Value::Int(1)), false, Expect::Refused),
            ("RL64", core_list(64, Value::Int(1)), false, Expect::Refused),
            ("RM64", core_map(64, Value::Int(1)), false, Expect::Refused),
            (
                "RL65",
                core_list(65, Value::Int(1)),
                false,
                Expect::ResourceLimit,
            ),
            (
                "RM65",
                core_map(65, Value::Int(1)),
                false,
                Expect::ResourceLimit,
            ),
            // 24 list and 16 map levels: 97 nested messages; one more list level is 99.
            ("RMixAt", mixed(12), false, Expect::Fits),
            ("RMixPast", mixed(13), false, Expect::Refused),
            // `RETURN p`: the node's property map is one map level around `v`.
            ("RNode31", core_map(31, Value::Int(1)), true, Expect::Fits),
            (
                "RNode32",
                core_map(32, Value::Int(1)),
                true,
                Expect::Refused,
            ),
        ];

        let path = tmp_path("grpc-read-depth-boundaries");
        let _g = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let seeds: Vec<(String, Value)> = cases
            .iter()
            .map(|(label, value, _, _)| ((*label).to_owned(), value.clone()))
            .collect();
        seed_labelled_values(&db, &seeds);
        let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");

        for (label, value, entity, expect) in &cases {
            // The whole emitted cell, a node with the same shape for the entity cases.
            let cell = if *entity {
                WireCell::Node(grax_wire::WireNode {
                    db: DatabaseId(u128::MAX),
                    id: NodeId(u64::MAX),
                    labels: vec![(*label).to_owned()],
                    props: BTreeMap::from([("v".to_owned(), wire_of(value))]),
                })
            } else {
                wire_of(value)
            };
            let raw = proto::RowBatch {
                format_version: WIRE_VERSION.0,
                handle: None,
                body: Some(Body::Rows(proto::Rows {
                    rows: vec![proto::Row {
                        values: vec![proto::wire_cell_to_value(&cell)],
                    }],
                })),
            };
            let read_cap = GrpcConfig::default()
                .max_response_message_bytes
                .min(svc.max_batch_bytes());
            assert_fits_by_bytes(&raw, read_cap, label);
            let statement = if *entity {
                format!("MATCH (p:{label}) RETURN p AS v")
            } else {
                format!("MATCH (p:{label}) RETURN p.v AS v")
            };
            let out = grpc::call_message(
                GrpcAdapter::new(svc.clone(), GrpcConfig::default()),
                "Run",
                &grpc_run_request(&statement, proto::ExecutionMode::Read),
            )
            .await;
            assert_eq!(
                out.status_source,
                grpc::StatusSource::Trailers,
                "{label}: a real trailer status after the Header"
            );
            // Stock prost decodes every emitted message (panics otherwise).
            let batches = out.decode_all::<proto::RowBatch>();
            assert!(
                matches!(
                    batches.first().and_then(|b| b.body.as_ref()),
                    Some(Body::Header(_))
                ),
                "{label}: the Header comes first"
            );
            match expect {
                Expect::Fits => {
                    assert_eq!(
                        out.status,
                        tonic::Code::Ok,
                        "{label}: {:?}",
                        out.grpc_message
                    );
                    assert_eq!(batches.len(), 3, "{label}: Header, Rows, terminal");
                    let Some(Body::Rows(rows)) = &batches[1].body else {
                        panic!("{label}: Rows follow the Header: {:?}", batches[1].body);
                    };
                    assert_eq!(rows.rows.len(), 1, "{label}");
                    let emitted = &rows.rows[0].values[0];
                    if *entity {
                        let Some(proto::value::Kind::Node(node)) = &emitted.kind else {
                            panic!("{label}: a node cell");
                        };
                        assert_eq!(node.properties.len(), 1, "{label}");
                        assert_eq!(
                            node.properties[0].value.as_ref(),
                            Some(&proto_of(value)),
                            "{label}"
                        );
                    } else {
                        assert_eq!(emitted, &proto_of(value), "{label}");
                    }
                    let Some(Body::Terminal(terminal)) = &batches[2].body else {
                        panic!("{label}: a terminal ends the stream");
                    };
                    assert_eq!(
                        terminal.body,
                        Some(proto::terminal_envelope::Body::Clean(
                            proto::TerminalStats { rows_returned: 1 }
                        )),
                        "{label}"
                    );
                }
                Expect::Refused => {
                    assert_eq!(
                        out.status,
                        tonic::Code::InvalidArgument,
                        "{label}: the typed refusal: {:?}",
                        out.grpc_message
                    );
                    assert_eq!(
                        batches.len(),
                        1,
                        "{label}: only the Header; no Rows, no Clean terminal"
                    );
                    let detail = <proto::ErrorDetail as prost::Message>::decode(
                        out.details.clone().expect("a versioned ErrorDetail"),
                    )
                    .expect("decode ErrorDetail");
                    assert_eq!(
                        detail.code,
                        proto::ErrorCode::InvalidArgument as i32,
                        "{label}"
                    );
                    assert_eq!(
                        detail.message,
                        ErrorCode::InvalidArgument.public_message(),
                        "{label}"
                    );
                    assert!(out.request_id.is_some(), "{label}: correlated");
                }
                Expect::ResourceLimit => {
                    assert_eq!(
                        out.status,
                        tonic::Code::Ok,
                        "{label}: {:?}",
                        out.grpc_message
                    );
                    assert_eq!(batches.len(), 2, "{label}: Header and terminal, no Rows");
                    let Some(Body::Terminal(terminal)) = &batches[1].body else {
                        panic!("{label}: the terminal follows the Header");
                    };
                    let Some(proto::terminal_envelope::Body::Error(error)) = &terminal.body else {
                        panic!("{label}: an error terminal: {:?}", terminal.body);
                    };
                    assert_eq!(
                        error.code,
                        proto::ErrorCode::ResourceLimit as i32,
                        "{label}: V2 max_result_nesting_depth"
                    );
                }
            }
        }
        // The producer holds its database share until just before it returns its permit.
        assert!(
            wait_until(|| svc.active_reads() == 0),
            "the abandoned read ends its producer"
        );
        drop(svc);
    }

    /// H_WRITE_DEPTH_TEST. Live committed tabular writes at the protobuf carrier boundaries: lists
    /// 48/49, maps 32/33 and both shapes at 64. At budget the detailed `WriteResult` decodes; past it
    /// the correlated payload-free `Committed` is returned under a real OK trailer, though the detail
    /// would fit every byte cap. Each mutation is durable exactly once, checked independently.
    #[tokio::test]
    async fn grpc_committed_write_response_depth_boundaries() {
        use grax_wire::proto::{self, row_batch::Body};
        use support::grpc;

        let cases: Vec<(&str, Value, bool)> = vec![
            ("WL48", core_list(48, Value::Int(1)), true),
            ("WL49", core_list(49, Value::Int(1)), false),
            ("WM32", core_map(32, Value::Int(1)), true),
            ("WM33", core_map(33, Value::Int(1)), false),
            ("WL64", core_list(64, Value::Int(1)), false),
            ("WM64", core_map(64, Value::Int(1)), false),
        ];

        let path = tmp_path("grpc-write-depth-boundaries");
        let _g = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let seeds: Vec<(String, Value)> = cases
            .iter()
            .map(|(label, value, _)| ((*label).to_owned(), value.clone()))
            .collect();
        seed_labelled_values(&db, &seeds);
        let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");

        for (label, value, detailed) in &cases {
            let request = grpc_run_request(
                &format!("MATCH (s:{label}) CREATE (c:{label}Copy {{v: s.v}}) RETURN c.v AS v"),
                proto::ExecutionMode::Write,
            );
            let handle = request.query_handle.clone();
            // The batches the server builds, from the wire conversion the production path uses.
            let terminal = |body: &WireResponseBody| proto::RowBatch {
                handle: handle.clone(),
                ..proto::wire_body_to_terminal_row_batch(body)
            };
            let detail = terminal(&WireResponseBody::Write {
                columns: vec!["v".to_owned()],
                rows: vec![vec![wire_of(value)]],
                stats: grax_wire::WireStats { rows_returned: 1 },
            });
            assert_fits_by_bytes(
                &detail,
                GrpcConfig::default().max_response_message_bytes,
                label,
            );

            let baseline = db.storage().node_count().unwrap();
            let out = grpc::call_message(
                GrpcAdapter::new(svc.clone(), GrpcConfig::default()),
                "Run",
                &request,
            )
            .await;
            assert_eq!(
                (out.status, out.status_source),
                (tonic::Code::Ok, grpc::StatusSource::Trailers),
                "{label}: a committed write is OK under a real trailer: {:?}",
                out.grpc_message
            );
            let batches = out.decode_all::<proto::RowBatch>();
            assert_eq!(batches.len(), 1, "{label}: one terminal batch");
            assert_eq!(batches[0].handle, handle, "{label}: the echoed handle");
            if *detailed {
                assert!(
                    matches!(batches[0].body, Some(Body::WriteResult(_))),
                    "{label}: a detailed WriteResult"
                );
                assert_eq!(batches[0], detail, "{label}: the detailed WriteResult");
            } else {
                assert!(
                    matches!(batches[0].body, Some(Body::Committed(_))),
                    "{label}: the payload-free Committed"
                );
                assert_eq!(
                    batches[0],
                    terminal(&WireResponseBody::Committed),
                    "{label}: the correlated Committed acknowledgement"
                );
            }

            // Durable exactly once, observed independently of the response.
            assert_eq!(db.storage().node_count().unwrap(), baseline + 1, "{label}");
            let count = grpc::call_message(
                GrpcAdapter::new(svc.clone(), GrpcConfig::default()),
                "Run",
                &grpc_run_request(
                    &format!("MATCH (c:{label}Copy) RETURN count(c) AS n"),
                    proto::ExecutionMode::Read,
                ),
            )
            .await;
            assert_eq!(count.status, tonic::Code::Ok, "{label}");
            let counted = count
                .decode_all::<proto::RowBatch>()
                .into_iter()
                .find_map(|batch| match batch.body {
                    Some(Body::Rows(rows)) => Some(rows.rows[0].values[0].clone()),
                    _ => None,
                });
            assert_eq!(
                counted.and_then(|value| value.kind),
                Some(proto::value::Kind::IntValue(1)),
                "{label}: exactly one copy committed"
            );
        }
        drop(svc);
    }

    /// H_REQUEST_DEPTH_TEST (H2, HC3; owner decision 2026-12-10: `InvalidArgument`). A Run parameter
    /// past the stock prost request decode budget (null-leaf list 49, map 33, list 64) never reaches
    /// the handler; the production `GrpcService` answers with a trailers-only, typed, correlated
    /// `InvalidArgument` logged once, with no admission, registration or mutation. At budget (list 48,
    /// map 32) the request reaches the handler and a shallow response succeeds. The decoder budget is
    /// not the logical 64, and an unrelated decode failure stays an untyped `Internal`.
    #[tokio::test]
    async fn grpc_run_request_parameter_depth_boundaries() {
        use grax_wire::proto::{self, row_batch::Body};
        use support::grpc;

        fn null_list(depth: usize) -> WireCell {
            (0..depth).fold(WireCell::Null, |cell, _| WireCell::List(vec![cell]))
        }
        fn null_map(depth: usize) -> WireCell {
            (0..depth).fold(WireCell::Null, |cell, _| {
                WireCell::Map(BTreeMap::from([("k".to_owned(), cell)]))
            })
        }
        fn run(statement: &str, mode: proto::ExecutionMode, cell: &WireCell) -> proto::RunRequest {
            proto::RunRequest {
                parameters: vec![proto::Parameter {
                    name: "p".to_owned(),
                    value: Some(proto::wire_cell_to_value(cell)),
                }],
                ..grpc_run_request(statement, mode)
            }
        }
        fn access_events(
            capture: &std::sync::Arc<std::sync::Mutex<Vec<support::CapturedEvent>>>,
            id: &str,
        ) -> Vec<support::CapturedEvent> {
            capture
                .lock()
                .unwrap()
                .iter()
                .filter(|e| e.target == support::TARGET_ACCESS && e.field("request_id") == Some(id))
                .cloned()
                .collect()
        }
        // Accepted: Header, one `false` row, Clean, under a real OK trailer.
        fn assert_accepted(out: &grpc::GrpcOutcome, label: &str) {
            assert_eq!(
                (out.status, out.status_source),
                (tonic::Code::Ok, grpc::StatusSource::Trailers),
                "{label}: {:?}",
                out.grpc_message
            );
            let batches = out.decode_all::<proto::RowBatch>();
            assert_eq!(batches.len(), 3, "{label}: Header, Rows, terminal");
            assert!(matches!(batches[0].body, Some(Body::Header(_))), "{label}");
            let Some(Body::Rows(rows)) = &batches[1].body else {
                panic!("{label}: rows follow the Header");
            };
            assert_eq!(
                rows.rows[0].values[0].kind,
                Some(proto::value::Kind::BoolValue(false)),
                "{label}: the shallow response"
            );
            let Some(Body::Terminal(terminal)) = &batches[2].body else {
                panic!("{label}: a terminal ends the stream");
            };
            assert!(
                matches!(
                    terminal.body,
                    Some(proto::terminal_envelope::Body::Clean(_))
                ),
                "{label}"
            );
        }

        let capture = support::install_capture();
        let path = tmp_path("grpc-request-depth-boundaries");
        let _g = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");
        let adapter = || GrpcAdapter::new(svc.clone(), GrpcConfig::default());
        const SHALLOW: &str = "RETURN $p IS NULL AS absent";

        for (label, cell) in [("list 48", null_list(48)), ("map 32", null_map(32))] {
            let out = grpc::call_message(
                adapter(),
                "Run",
                &run(SHALLOW, proto::ExecutionMode::Read, &cell),
            )
            .await;
            assert_accepted(&out, label);
        }

        let baseline_nodes = db.storage().node_count().unwrap();
        let rejected = [
            ("list 49", null_list(49), proto::ExecutionMode::Read),
            ("map 33", null_map(33), proto::ExecutionMode::Read),
            (
                "list 64",
                null_list(MAX_NESTING_DEPTH),
                proto::ExecutionMode::Read,
            ),
            ("write list 49", null_list(49), proto::ExecutionMode::Write),
        ];
        let mut rejected_handle = None;
        for (label, cell, mode) in rejected {
            let statement = if mode == proto::ExecutionMode::Write {
                "CREATE (:H2DepthMarker) RETURN $p IS NULL AS absent"
            } else {
                SHALLOW
            };
            let request = run(statement, mode, &cell);
            // The decoder budget, not the logical 64: the cell is valid and the handler's own
            // parameter conversion would accept the very request.
            assert_eq!(cell.validate(), Ok(()), "{label}");
            assert!(proto::run_request_params(&request).is_ok(), "{label}");
            assert!(
                proto::message_encoded_len(&request) < 4096,
                "{label}: far below every byte cap"
            );

            let out = grpc::call_message(adapter(), "Run", &request).await;
            assert_eq!(
                (out.status, out.status_source),
                (tonic::Code::InvalidArgument, grpc::StatusSource::Headers),
                "{label}: a trailers-only typed rejection: {:?}",
                out.grpc_message
            );
            assert!(out.messages.is_empty(), "{label}: no message at all");
            assert_eq!(
                out.grpc_message.as_deref(),
                Some(ErrorCode::InvalidArgument.public_message()),
                "{label}: the sanitized public message, no prost text"
            );
            let detail = <proto::ErrorDetail as prost::Message>::decode(
                out.details.clone().expect("a versioned ErrorDetail"),
            )
            .expect("decode ErrorDetail");
            assert_eq!(
                detail,
                proto::ErrorDetail {
                    format_version: WIRE_VERSION.0,
                    code: proto::ErrorCode::InvalidArgument as i32,
                    message: ErrorCode::InvalidArgument.public_message().to_owned(),
                    partial_plan: None,
                },
                "{label}"
            );
            let id = out.request_id.clone().expect("correlated");
            let events = access_events(&capture, &id);
            assert_eq!(events.len(), 1, "{label}: logged exactly once");
            assert_eq!(
                events[0].field("status"),
                Some((tonic::Code::InvalidArgument as i32).to_string().as_str()),
                "{label}"
            );
            assert_eq!(
                events[0].field("code"),
                Some("Some(InvalidArgument)"),
                "{label}"
            );
            rejected_handle = Some(request.query_handle.clone());
        }

        // No admission, registration or mutation: nothing ran, and the last rejected call's query
        // handle is still free for an accepted request.
        assert_eq!(db.storage().node_count().unwrap(), baseline_nodes);
        assert_eq!(
            (
                svc.active_reads(),
                svc.active_writes(),
                svc.read_queue_depth()
            ),
            (0, 0, 0)
        );
        let reuse = proto::RunRequest {
            query_handle: rejected_handle.expect("a rejected handle"),
            ..run(SHALLOW, proto::ExecutionMode::Read, &null_list(1))
        };
        assert_accepted(
            &grpc::call_message(adapter(), "Run", &reuse).await,
            "handle reuse",
        );

        // Control: an unrelated decode failure (a truncated `parameters` field) stays untyped.
        let out = grpc::call(adapter(), "Run", grpc::frame(&[0x1a, 0x05, 0x01]))
            .await
            .finish()
            .await;
        assert_eq!(
            (out.status, out.status_source),
            (tonic::Code::Internal, grpc::StatusSource::Headers),
            "{:?}",
            out.grpc_message
        );
        let message = out.grpc_message.as_deref().unwrap_or_default();
        assert_ne!(message, ErrorCode::InvalidArgument.public_message());
        assert!(
            !message.contains("recursion limit reached"),
            "only the marker separates this from the depth legs"
        );
        assert!(
            out.details.as_ref().is_none_or(|details| {
                <proto::ErrorDetail as prost::Message>::decode(details.clone()).is_err()
            }),
            "no Grax ErrorDetail on an unrelated decode failure"
        );
        let id = out.request_id.clone().expect("correlated");
        let events = access_events(&capture, &id);
        assert_eq!(events.len(), 1, "logged exactly once");
        assert_eq!(events[0].field("code"), Some("None"));
        drop(svc);
    }

    /// A streaming request body that yields ONE 5-byte gRPC envelope frame, then RECORDS (and errors) on
    /// ANY further poll — so the preflight test can prove the over-cap envelope is rejected after ONLY the
    /// 5 bytes, without the later frame ever being polled. Deliberately NOT a `Full<Bytes>` (which delivers
    /// everything in one frame and so cannot detect buffering / a delayed rejection / wrong precedence).
    struct OverCapPrefixBody {
        /// The 5-byte over-cap envelope, yielded once.
        envelope: Option<bytes::Bytes>,
        /// Incremented on every poll AFTER the envelope was delivered (must stay 0 for a true peek).
        polls_after_envelope: Arc<AtomicUsize>,
    }

    impl http_body::Body for OverCapPrefixBody {
        type Data = bytes::Bytes;
        type Error = std::io::Error;

        fn poll_frame(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<http_body::Frame<bytes::Bytes>, std::io::Error>>> {
            let this = self.get_mut();
            if let Some(envelope) = this.envelope.take() {
                return Poll::Ready(Some(Ok(http_body::Frame::data(envelope))));
            }
            // The preflight must NEVER reach this frame: it rejected the over-cap envelope after 5 bytes.
            this.polls_after_envelope.fetch_add(1, Ordering::SeqCst);
            Poll::Ready(Some(Err(std::io::Error::other(
                "the preflight must reject the over-cap envelope without polling this frame",
            ))))
        }
    }

    /// The BLOCKING-issue proof: the request-size preflight is a TRUE streaming 5-byte peek (D9). A body
    /// delivers ONLY the 5-byte over-cap envelope in its first frame; its next poll would flag itself and
    /// return an error. The preflight must reject with a rich, correlated `RequestTooLarge`
    /// (`ResourceExhausted`) AFTER reading only those 5 bytes — never polling the later frame (so the
    /// over-cap body is not materialized and precedence is `RequestTooLarge`-wins, never the frame's
    /// `IoError`). Unlike the complete-`Full<Bytes>` over-cap case, this detects buffering / delayed
    /// rejection / wrong precedence.
    #[tokio::test]
    async fn grpc_preflight_peeks_only_the_envelope_before_rejecting_over_cap() {
        let path = tmp_path("grpc-preflight-peek");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        // A tiny whole-request cap so a 5-byte envelope can declare a length far over it.
        let cfg = GrpcConfig {
            max_request_bytes: 64,
            ..GrpcConfig::default()
        };
        let service = GrpcAdapter::new(svc.clone(), cfg).into_service();

        let polls_after_envelope = Arc::new(AtomicUsize::new(0));
        // A 5-byte envelope declaring 100_000 bytes (>> the 64-byte cap).
        let mut envelope = vec![0u8]; // the compression flag
        envelope.extend_from_slice(&100_000u32.to_be_bytes());
        let body = OverCapPrefixBody {
            envelope: Some(bytes::Bytes::from(envelope)),
            polls_after_envelope: polls_after_envelope.clone(),
        };
        let request = HttpRequest::builder()
            .header("host", "localhost")
            .method("POST")
            .version(axum::http::Version::HTTP_2)
            .uri("/grax.v1.Grax/Run")
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(body)
            .expect("build streaming gRPC request");

        let response = service
            .oneshot(request)
            .await
            .expect("the gRPC service is Infallible");

        // The over-cap envelope is rejected — a rich, correlated RequestTooLarge — reading ONLY the 5 bytes.
        let status = tonic::Status::from_header_map(response.headers())
            .expect("a gRPC status rides the trailers-only error head");
        assert_eq!(
        status.code(),
        tonic::Code::ResourceExhausted,
        "an over-cap declared length is RequestTooLarge, never the later frame's IoError (precedence)"
    );
        assert_eq!(
            status.message(),
            ErrorCode::RequestTooLarge.public_message(),
            "the rejection carries the sanitized public message"
        );
        assert!(
            response.headers().get("x-request-id").is_some(),
            "the preflight rejection is correlated with x-request-id"
        );
        assert_eq!(
        polls_after_envelope.load(Ordering::SeqCst),
        0,
        "the preflight rejected after ONLY the 5-byte envelope — the later frame was never polled"
    );

        drop(svc);
    }

    // -------------------------------------------------------------------------------------------------
    // 19.3 listener: the loopback-default gRPC listener + the resolved-feature / no-start policy gates.
    // -------------------------------------------------------------------------------------------------

    /// Bind a gRPC listener for a socket-binding acceptance test. **Fails closed**: a denied or otherwise
    /// failed bind fails the named test; it is never downgraded to a skip (the same rule `phase6_gate.rs`
    /// applies to its remote-surface rows). The gate host can bind loopback.
    async fn bind_grpc_required(
        cfg: &GrpcConfig,
        test: &str,
    ) -> (tokio::net::TcpListener, SocketAddr) {
        require_grpc_bind(bind_grpc_listener(cfg).await, test)
    }

    /// The decision point for [`bind_grpc_required`], synchronous and generic so a synthetic error can
    /// drive it (a real `PermissionDenied` cannot be provoked portably). **Every** `Err` panics with the
    /// fatal marker and the test's own name; there is no branch that yields a skip.
    fn require_grpc_bind<T>(result: Result<T, GrpcListenerError>, test: &str) -> T {
        match result {
            Ok(value) => value,
            Err(GrpcListenerError::Io(e)) if e.kind() == std::io::ErrorKind::PermissionDenied => {
                panic!("{test}: HARD ACCEPTANCE FAILURE -- the environment denied the gRPC bind ({e}); a denied bind fails the row and is never a skip")
            }
            Err(e) => panic!("{test}: HARD ACCEPTANCE FAILURE -- bind_grpc_listener failed: {e:?}"),
        }
    }

    /// Probe a free loopback port with a throwaway bind (the address is then handed to `serve_grpc`,
    /// which binds internally). Fails closed exactly like [`bind_grpc_required`].
    fn probe_loopback_addr_required(test: &str) -> SocketAddr {
        require_probe_addr(std::net::TcpListener::bind(("127.0.0.1", 0)), test)
    }

    /// The decision point for [`probe_loopback_addr_required`]: every `Err` fails the named test.
    fn require_probe_addr(
        result: std::io::Result<std::net::TcpListener>,
        test: &str,
    ) -> SocketAddr {
        match result {
            Ok(listener) => listener.local_addr().expect("probe local_addr"),
            Err(e) => panic!(
                "{test}: HARD ACCEPTANCE FAILURE -- the probe bind failed ({e}); a denied bind fails the row and is never a skip"
            ),
        }
    }

    /// The four gRPC listener acceptance tests fail closed: a denied (or failed) bind, driven through the real decision helpers with
    /// each row's own test name, fails that row with the fatal marker and its name.
    #[test]
    fn grpc_bind_denial_fails_each_row_through_the_real_decision_helpers() {
        const ROWS: [&str; 4] = [
            "grpc_listener_default_is_loopback",
            "grpc_listener_remote_with_ack_warns_once",
            "grpc_listener_runs_on_current_thread",
            "serve_grpc_does_not_start_a_service",
        ];
        type Case = (&'static str, Box<dyn Fn() + std::panic::RefUnwindSafe>);
        fn denied() -> std::io::Error {
            std::io::Error::from(std::io::ErrorKind::PermissionDenied)
        }
        fn message(payload: Box<dyn std::any::Any + Send>) -> String {
            payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_else(|| "<non-string panic payload>".to_owned())
        }
        // Tie the four names to the real tests: each test's own function body (comment lines removed)
        // must still contain its fail-closed bind call, so a row cannot quietly revert to a skip, drop
        // the bind, or be renamed behind this probe.
        let source = include_str!("phase5_gate.rs");
        for test in ROWS {
            let header = format!("async fn {test}() {{\n");
            let start = source
                .find(&header)
                .unwrap_or_else(|| panic!("{test}: the acceptance test is missing"))
                + header.len();
            let body = &source[start..];
            let end = body
                .find("\n    }\n")
                .unwrap_or_else(|| panic!("{test}: cannot find the end of the test body"));
            let code: String = body[..end]
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n");
            let required = [
                format!("bind_grpc_required(&cfg, \"{test}\")"),
                format!("probe_loopback_addr_required(\"{test}\")"),
            ];
            assert!(
                required.iter().any(|call| code.contains(call.as_str())),
                "{test} no longer binds through a fail-closed helper"
            );
            for banned in [
                "SKIP",
                "return",
                "PermissionDenied",
                "/*",
                "TcpListener::bind",
                "if let",
                "let Ok",
                "let Some",
                "let Err",
                ".ok()",
                "is_ok()",
            ] {
                assert!(
                    !code.contains(banned),
                    "{test} must not contain `{banned}`: a skip branch, an early exit or a hidden call"
                );
            }
        }
        for test in ROWS {
            let cases: [Case; 3] = [
                (
                    "gRPC PermissionDenied",
                    Box::new(move || {
                        require_grpc_bind::<()>(Err(GrpcListenerError::Io(denied())), test)
                    }),
                ),
                (
                    "gRPC InvalidConfiguration",
                    Box::new(move || {
                        require_grpc_bind::<()>(Err(GrpcListenerError::InvalidConfiguration), test)
                    }),
                ),
                (
                    "probe PermissionDenied",
                    Box::new(move || {
                        let _ = require_probe_addr(Err(denied()), test);
                    }),
                ),
            ];
            for (label, case) in cases {
                let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(case))
                    .expect_err(&format!("{test}: {label} must fail the row, not skip"));
                let text = message(payload);
                assert!(
                    text.contains("HARD ACCEPTANCE FAILURE") && text.contains(test),
                    "{test}: {label} must fail with the marker and the row's name, got: {text}"
                );
            }
        }
    }

    /// `GrpcConfig::default()` binds loopback with an OS-assigned port and the safe field values; a real
    /// loopback bind succeeds and emits NO non-loopback warning.
    #[tokio::test]
    async fn grpc_listener_default_is_loopback() {
        let cfg = GrpcConfig::default();
        assert!(cfg.bind_addr.ip().is_loopback(), "default bind is loopback");
        assert_eq!(
            cfg.bind_addr.port(),
            0,
            "default requests an OS-assigned port"
        );
        assert!(
            !cfg.allow_insecure_remote,
            "default does not acknowledge remote"
        );
        assert_eq!(cfg.max_request_bytes, 4 * 1024 * 1024);
        assert_eq!(cfg.max_response_message_bytes, 10 * 1024 * 1024);

        let warns = Arc::new(AtomicUsize::new(0));
        let (listener, addr) = {
            let _sub = tracing::subscriber::set_default(WarnCounter {
                count: warns.clone(),
            });
            bind_grpc_required(&cfg, "grpc_listener_default_is_loopback").await
        };
        assert_eq!(
            warns.load(Ordering::SeqCst),
            0,
            "a loopback bind emits no non-loopback warning"
        );
        assert!(
            addr.ip().is_loopback(),
            "assigned address is loopback, got {addr}"
        );
        assert_ne!(addr.port(), 0, "the OS assigned a concrete port");
        drop(listener);
    }

    /// A non-loopback bind without the acknowledgement is rejected as `InvalidConfiguration` (never an
    /// `Io`/bind error), and an undersized byte cap is rejected the same way.
    ///
    /// The HOST-INDEPENDENT "before bind" proof is STRUCTURAL, not address-dependent: `bind_grpc_listener`
    /// computes `resolve_grpc_bind_addr(cfg)?` (a pure, I/O-free validation that returns the validated
    /// address as a token) BEFORE it can call `TcpListener::bind`, and the in-crate unit test
    /// `grpc::phase5_tests::resolve_grpc_bind_addr_gates_non_loopback_without_ack_before_any_bind` proves that pure
    /// step rejects a non-loopback address without ack. So no bind is ever attempted on validation failure,
    /// regardless of whether the host could assign the address — the `192.0.2.1` (TEST-NET-1) input here is
    /// incidental, not load-bearing. This end-to-end test just confirms the public API surfaces
    /// `InvalidConfiguration` (and never `Io`).
    #[tokio::test]
    async fn grpc_listener_remote_without_ack_is_rejected_before_bind() {
        let cfg = GrpcConfig {
            bind_addr: SocketAddr::from(([192, 0, 2, 1], 50051)),
            allow_insecure_remote: false,
            ..GrpcConfig::default()
        };
        let err = bind_grpc_listener(&cfg)
            .await
            .expect_err("an un-acknowledged non-loopback bind is rejected");
        assert!(
            matches!(err, GrpcListenerError::InvalidConfiguration),
            "a validate-before-bind rejection is InvalidConfiguration, got {err:?}"
        );
        assert!(
        !matches!(err, GrpcListenerError::Io(_)),
        "no bind syscall was attempted (an Io error would mean a bind-then-reject impl), got {err:?}"
    );
        assert_eq!(err.code(), ErrorCode::InvalidConfiguration);
        assert!(
            err.to_string().contains("allow_insecure_remote"),
            "the message names the acknowledgement requirement, got {err}"
        );

        // An undersized response-message cap on an OTHERWISE valid (loopback) config triggers the same
        // rejection, decided before any bind syscall.
        let undersized = GrpcConfig {
            max_response_message_bytes: 0,
            ..GrpcConfig::default()
        };
        let err = bind_grpc_listener(&undersized)
            .await
            .expect_err("a sub-floor response cap is rejected");
        assert!(matches!(err, GrpcListenerError::InvalidConfiguration));
        assert_eq!(err.code(), ErrorCode::InvalidConfiguration);
    }

    /// An acknowledged non-loopback bind starts and emits EXACTLY ONE prominent WARN.
    #[tokio::test]
    async fn grpc_listener_remote_with_ack_warns_once() {
        let cfg = GrpcConfig {
            bind_addr: SocketAddr::from(([0, 0, 0, 0], 0)),
            allow_insecure_remote: true,
            ..GrpcConfig::default()
        };
        let warns = Arc::new(AtomicUsize::new(0));
        let (listener, addr) = {
            let _sub = tracing::subscriber::set_default(WarnCounter {
                count: warns.clone(),
            });
            bind_grpc_required(&cfg, "grpc_listener_remote_with_ack_warns_once").await
        };
        assert_eq!(
            warns.load(Ordering::SeqCst),
            1,
            "exactly one WARN is emitted at bind for the acknowledged non-loopback gRPC listener"
        );
        assert_ne!(addr.port(), 0, "the OS assigned a concrete port");
        drop(listener);
    }

    /// The CRITICAL current-thread proof: `serve_grpc` binds a real loopback socket and serves HTTP/2 on a
    /// CURRENT-THREAD tokio runtime (`#[tokio::test]` default). A raw client completes the HTTP/2 preface +
    /// SETTINGS handshake and reads the server's SETTINGS frame back — proving the accept loop AND the
    /// per-connection protocol task (`tokio::spawn` under `serve_with_incoming`) ran on the current-thread
    /// runtime with NO `rt-multi-thread`. Then a clean shutdown (abort). Fails closed if the bind is denied.
    #[tokio::test]
    async fn grpc_listener_runs_on_current_thread() {
        let path = tmp_path("grpc-current-thread");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        // Probe a free loopback port (and detect a socket-denying sandbox) with a throwaway bind, then
        // hand that address to `serve_grpc`, which binds internally.
        let addr = probe_loopback_addr_required("grpc_listener_runs_on_current_thread");

        let cfg = GrpcConfig {
            bind_addr: addr,
            allow_insecure_remote: false, // loopback needs no acknowledgement
            ..GrpcConfig::default()
        };
        // Drive the REAL public serving entry point as a task ON THE CURRENT-THREAD runtime.
        let serve_svc = svc.clone();
        let server = tokio::spawn(async move { serve_grpc(serve_svc, cfg).await });

        // Per RFC 7540 the server's connection preface (its first frame) MUST be a SETTINGS frame
        // (type 0x4), so parsing the frame header and asserting type == 0x4 precisely proves the h2
        // server accept loop + connection task ran.
        let frame_header = grpc_http2_settings_frame_header_retrying(addr).await;

        // A 9-byte HTTP/2 frame header is [24-bit length][8-bit type][8-bit flags][32-bit stream id];
        // byte index 3 is the frame TYPE. The server's mandatory first frame is SETTINGS (0x4).
        assert_eq!(
        frame_header[3], 0x4,
        "the current-thread serve_grpc answered the HTTP/2 handshake with a SETTINGS frame (type 0x4), \
         proving the accept loop + connection task ran without rt-multi-thread"
    );

        server.abort();
        let _ = server.await;
        drop(svc);
        poll_claim_released(&db).await;
    }

    /// `serve_grpc` takes an EXISTING `Arc<ExecutionService>` and never starts a second service: while it
    /// serves over a clone of the one started service's Arc, a second `ExecutionService::start` on the same
    /// database is refused (`AlreadyServing`); after the server task is torn down AND the local service Arc
    /// dropped, a fresh start succeeds — so `serve_grpc` held no independent serving claim of its own.
    #[tokio::test]
    async fn serve_grpc_does_not_start_a_service() {
        let path = tmp_path("serve-grpc-no-start");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start once");

        // Probe a free loopback port for serve_grpc.
        let addr = probe_loopback_addr_required("serve_grpc_does_not_start_a_service");
        let cfg = GrpcConfig {
            bind_addr: addr,
            ..GrpcConfig::default()
        };
        // serve_grpc consumes a CLONE of the one started service's Arc — it cannot start (its signature
        // takes an already-started Arc, and the source-scan gate proves no `ExecutionService::start` call).
        let serve_svc = svc.clone();
        let server = tokio::spawn(async move { serve_grpc(serve_svc, cfg).await });

        // Confirm serve_grpc actually bound (a bare loopback connect succeeds), so it genuinely ran using
        // the shared service without starting its own.
        let connected = tokio::task::spawn_blocking(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                match std::net::TcpStream::connect(addr) {
                    Ok(_) => break true,
                    Err(_) if Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    Err(_) => break false,
                }
            }
        })
        .await
        .expect("connect task joins");
        assert!(
            connected,
            "serve_grpc bound the socket using the shared service"
        );

        // The ONE claim is still held by `svc` — a second start on the same database is refused. If
        // serve_grpc had started its own service, this would still fail; the point is it uses the shared one.
        let second = ExecutionService::start(db.clone(), ServerConfig::default());
        assert!(
            second.is_err(),
            "the single serving claim is held; a second start is refused while serving"
        );
        assert_eq!(
            second.err().map(|e| e.code()),
            Some(ErrorCode::AlreadyServing)
        );

        // Tear down: abort + await the serve task (drops its Arc clones), then drop the local service Arc.
        server.abort();
        let _ = server.await;
        drop(svc);

        // 22a-s22: the bind-confirmation probe above ran a real connection, so tonic's accept loop
        // spawned a separate, detached per-connection task holding its own service-Arc clone;
        // `server.abort()` cancels only the outer accept-loop task, not that independent task, which
        // notices the peer is gone and drops its clone on its own schedule. Poll for the underlying
        // claim to actually reach zero before asserting a fresh start succeeds — via an ASYNC poll
        // (`poll_claim_released`, mirroring `poll_service_state_until`'s shape): this is a current-thread
        // `#[tokio::test]`, so a synchronous `wait_until` (`std::thread::yield_now()` only) would never
        // return control to the runtime and the lingering per-connection task would never be polled to
        // notice its peer is gone and drop its own clone.
        poll_claim_released(&db).await;

        // With no lingering claim from serve_grpc, a fresh start now succeeds — proving serve_grpc held no
        // independent serving claim of its own.
        let fresh = ExecutionService::start(db.clone(), ServerConfig::default())
            .expect("a fresh service starts once serve_grpc + the original service are gone");
        drop(fresh);
    }

    /// The resolved-feature policy gate at the test layer (mirrors the xtask `feature-policy`): the
    /// resolved `grax-server` feature graph enables tonic `codegen`+`server` but NO `rt-multi-thread`
    /// anywhere. Fails closed if `cargo tree` cannot run: the gate runs under cargo.
    #[test]
    fn grpc_feature_graph_has_no_rt_multi_thread() {
        let output = require_cargo_tree(
            std::process::Command::new(env!("CARGO"))
                .args(["tree", "-p", "grax-server", "-e", "features"])
                .output(),
            "grpc_feature_graph_has_no_rt_multi_thread",
        );
        let tree = String::from_utf8_lossy(&output.stdout);
        assert!(
            !tree.contains("rt-multi-thread"),
            "rt-multi-thread must not appear anywhere in grax-server's resolved feature graph"
        );
        assert!(
            tree.contains("tonic feature \"server\""),
            "tonic's server feature must be enabled"
        );
        assert!(
            tree.contains("tonic feature \"codegen\""),
            "tonic's codegen feature must be enabled"
        );
    }

    /// The no-convenience-start structural guard (decision D10): a source scan proves the HTTP and gRPC
    /// LISTENER modules never call `ExecutionService::start` — both `serve_http` and `serve_grpc` take an
    /// already-started `Arc<ExecutionService>`, so a future convenience start can never slip into a listener.
    #[test]
    fn listeners_never_call_execution_service_start() {
        for (name, src) in [
            ("listener.rs", include_str!("../src/listener.rs")),
            ("grpc.rs", include_str!("../src/grpc.rs")),
        ] {
            for start in [
                "ExecutionService::start(",
                "ExecutionService::start_hosted(",
            ] {
                assert!(
                    !src.contains(start),
                    "{name} must not call {start}..) — a listener takes an existing Arc"
                );
            }
        }
    }

    /// A malformed request body is a sanitized client error (`400`, decodable as OUR typed
    /// `WireErrorResponse` — never axum's plaintext rejection), and the server SURVIVES it: a second,
    /// well-formed request against the SAME router/service still succeeds.
    #[tokio::test]
    async fn http_malformed_request_is_sanitized_and_server_survives() {
        let path = tmp_path("http-malformed-survives");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db); // so a subsequent well-formed read returns rows
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        // A malformed body → a sanitized 400 client error (Slice 14a, D2b: a bad request body is now a
        // `400`, not the Slice-13 provisional `500`), decodable as OUR typed WireErrorResponse.
        let (status, bytes) = post_raw(app.clone(), "{ this is not valid json ".to_owned()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let err = decode_error(&bytes);
        assert_eq!(
            err.message,
            ErrorCode::CodecError.public_message(),
            "the malformed body maps to the sanitized CodecError message, never a raw parser dump"
        );

        // The server SURVIVED: a second, well-formed request against the SAME router/service succeeds.
        let ok_req = wire_request(
            "MATCH (p:Person) RETURN p.name AS name",
            BTreeMap::new(),
            WireExecutionMode::Auto,
        );
        let (status2, bytes2) = post_query(app, &ok_req).await;
        assert_eq!(
            status2,
            StatusCode::OK,
            "the server survived the malformed request and serves the next one"
        );
        match decode_response(&bytes2).body {
            WireResponseBody::Rows { rows, .. } => {
                assert_eq!(rows.len(), 3, "all three seeded people stream back")
            }
            other => panic!("expected a Rows body, got {other:?}"),
        }

        drop(svc);
    }

    #[tokio::test]
    async fn http_registers_query_handle_before_service_admission_and_echoes_exact_identity() {
        let path = tmp_path("http-handle-admission");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);
        let handle = next_query_handle();

        let malformed = WireRequest {
            query_handle: handle.clone(),
            ..wire_request(
                "THIS IS NOT VALID @",
                BTreeMap::new(),
                WireExecutionMode::Read,
            )
        };
        let (malformed_status, _) = post_query(app.clone(), &malformed).await;
        assert_eq!(malformed_status, StatusCode::BAD_REQUEST);

        let retained_retry = WireRequest {
            query_handle: handle,
            ..wire_request("RETURN 1", BTreeMap::new(), WireExecutionMode::Read)
        };
        let (retry_status, retry_body) = post_query(app.clone(), &retained_retry).await;
        assert_eq!(retry_status, StatusCode::BAD_REQUEST);
        assert_eq!(
            decode_error(&retry_body).message,
            ErrorCode::InvalidArgument.public_message(),
            "a handle registered before parse remains retained after admission failure"
        );

        let valid = wire_request("RETURN 1", BTreeMap::new(), WireExecutionMode::Read);
        let expected_handle = valid.query_handle.clone();
        let (status, body) = post_query(app, &valid).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            decode_response(&body).handle,
            Some(expected_handle),
            "the buffered response confirms the exact admitted identity"
        );
    }

    /// The Slice 14a / D5 commit-truthfulness fallback: a durably-committed write whose full detailed
    /// result CANNOT fit the configured response cap is reported as `200 OK`/`Committed`, never a client
    /// error — and the mutation is verified durably committed through the embedded facade afterward.
    /// The router cap is pinned to `MIN_RESPONSE_BYTES` exactly, so the entity detail overflows while
    /// the fallback's own `Committed` envelope still fits at the floor.
    #[tokio::test]
    async fn http_committed_write_outcome_never_reports_client_error_after_durable_commit() {
        let path = tmp_path("http-committed-fallback");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        // Kept around so the embedded facade can read directly against the SAME shared database.
        let embedded_db = db.clone();
        let baseline = db.storage().node_count().unwrap();

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), MIN_RESPONSE_BYTES);

        // A write returning a node has a detailed tagged result larger than the minimum response cap.
        // Per D5, the post-commit overflow falls back to `200 OK`/`Committed` rather than propagating a
        // client error (ADR-037).
        let write_req = WireRequest {
            requested_deadline: Some(grax_wire::WireRequestedDeadline {
                timeout_ms: 300_001,
            }),
            ..wire_request(
                "CREATE (n:Person {name: 'Committed', age: 5}) RETURN n",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            )
        };
        let (status, bytes) = post_query(app, &write_req).await;
        assert_eq!(
        status,
        StatusCode::OK,
        "a committed write whose detailed result cannot be encoded is 200/Committed, never an error"
    );
        let fallback = decode_response(&bytes);
        assert!(
            matches!(fallback.body, WireResponseBody::Committed),
            "the fallback body is the payload-free Committed acknowledgement"
        );
        assert_eq!(
            fallback.effective_deadline,
            Some(grax_wire::WireEffectiveDeadline {
                timeout_ms: 300_000,
                clamped: true,
            }),
            "the fallback reports the admission-normalized deadline"
        );

        // The mutation DURABLY happened, verified through the embedded facade against the SAME database.
        assert_eq!(
            embedded_db.storage().node_count().unwrap(),
            baseline + 1,
            "the CREATE durably committed even though its RETURN could not be encoded"
        );
        let rs = embedded_db
            .session()
            .run(
                "MATCH (p:Person) WHERE p.name = $n RETURN p.age AS age",
                grax::params! { "n" => "Committed" },
            )
            .expect("embedded read succeeds against the same database");
        assert_eq!(
            rs.rows.len(),
            1,
            "the committed node is visible through the embedded facade"
        );

        drop(svc);
    }

    /// `router()` itself asserts the response-cap floor (Slice 14a, corrected in iteration 4): a cap
    /// below `MIN_RESPONSE_BYTES` panics at construction — the hard backstop that makes the `Committed`
    /// fallback's encode attempt infallible for EVERY caller of `router()`, not just ones that went
    /// through `HttpConfig`. Uses `catch_unwind` to prove the panic and continue.
    #[tokio::test]
    async fn router_rejects_a_response_cap_below_the_min_floor() {
        let path = tmp_path("router-floor");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        // A cap exactly at the floor is accepted (no panic).
        let _ok = router(svc.clone(), MIN_RESPONSE_BYTES);

        // A cap one byte below the floor panics at construction.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            router(svc.clone(), MIN_RESPONSE_BYTES - 1)
        }));
        assert!(
            result.is_err(),
            "router() must panic for a response cap below MIN_RESPONSE_BYTES"
        );

        drop(svc);
    }

    // -------------------------------------------------------------------------------------------------
    // 9. Slice 14d: EXPLAIN + executing PROFILE through POST /query, via the bounded dispatch lanes.
    // -------------------------------------------------------------------------------------------------

    /// The exact 14d acceptance test: `EXPLAIN` and an executing `PROFILE` route through `POST /query` via
    /// the bounded dispatch lanes (read admission for a Read-class modifier, the writer lane for a
    /// Write/Ddl-class one), each yielding a `200 OK` plan document. It proves, distinguishably over
    /// HTTP: (1) `EXPLAIN` of a read succeeds under BOTH explicit `read` mode AND `auto` (proving 14b's
    /// read-mode dispatch fix — a modifier under explicit `read` mode is no longer blanket-rejected);
    /// (2) a read-`PROFILE` under `read` mode succeeds with NO mutation; (3) a `PROFILE`-write succeeds
    /// AND durably commits, verified through the embedded facade (the mandatory commit-truthfulness proof,
    /// ADR-037); (4) a `PROFILE`-of-DDL is a GENUINE failure (`UnsupportedStatement` → `400`, ADR-064
    /// `profile_on_ddl_is_failed`) registering NO index — proving the real rejection is
    /// HTTP-distinguishable from (1)-(3)'s `200` plan success.
    #[tokio::test]
    async fn http_explain_profile_core() {
        let path = tmp_path("http-explain-profile");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        // `seed` interns Person/name and gives a nonzero baseline node count.
        seed(&db);
        // Kept around so the embedded facade can read directly against the SAME shared database.
        let embedded_db = db.clone();
        let baseline_nodes = db.storage().node_count().unwrap();

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        // (1) EXPLAIN of a read under BOTH explicit `read` mode AND `auto` → 200 / Plan.
        for mode in [WireExecutionMode::Read, WireExecutionMode::Auto] {
            let (status, bytes) = post_query(
                app.clone(),
                &wire_request(
                    "EXPLAIN MATCH (p:Person) RETURN p.age",
                    BTreeMap::new(),
                    mode,
                ),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "EXPLAIN under {mode:?} succeeds");
            match decode_response(&bytes).body {
                WireResponseBody::Plan { plan } => {
                    assert!(!plan.segments.is_empty(), "EXPLAIN returns a real plan")
                }
                other => panic!("EXPLAIN under {mode:?} must return Plan, got {other:?}"),
            }
        }

        // (2) PROFILE of a read under explicit `read` mode → 200 / Plan, and NO mutation.
        let (status, bytes) = post_query(
            app.clone(),
            &wire_request(
                "PROFILE MATCH (p:Person) RETURN p.age",
                BTreeMap::new(),
                WireExecutionMode::Read,
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "a read PROFILE under read mode succeeds"
        );
        match decode_response(&bytes).body {
            WireResponseBody::Plan { plan } => assert!(
                plan.segments.iter().all(wire_plan_tree_is_profiled),
                "a read PROFILE returns counters on every operator"
            ),
            other => panic!("a read PROFILE must return Plan, got {other:?}"),
        }
        assert_eq!(
            embedded_db.storage().node_count().unwrap(),
            baseline_nodes,
            "a read PROFILE must not mutate the graph"
        );

        // (3) PROFILE of a write → 200 / Plan, AND the node is durably created (verified through the
        //     embedded facade) — the mandatory proof that a committed PROFILE-write is reported truthfully.
        let (status, bytes) = post_query(
            app.clone(),
            &wire_request(
                "PROFILE CREATE (:Person {name: 'Prof', age: 9})",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "a PROFILE-write succeeds");
        match decode_response(&bytes).body {
            WireResponseBody::Plan { plan } => assert!(
                plan.segments.iter().all(wire_plan_tree_is_profiled),
                "a PROFILE-write returns counters on every operator"
            ),
            other => panic!("a PROFILE-write must return Plan, got {other:?}"),
        }
        assert_eq!(
            embedded_db.storage().node_count().unwrap(),
            baseline_nodes + 1,
            "the PROFILE CREATE durably committed one node"
        );
        let rs = embedded_db
            .session()
            .run(
                "MATCH (p:Person) WHERE p.name = $n RETURN p.age AS age",
                grax::params! { "n" => "Prof" },
            )
            .expect("embedded read succeeds against the same database");
        assert_eq!(
            rs.rows.len(),
            1,
            "the PROFILE-created node is visible through the embedded facade"
        );

        // (4) PROFILE of DDL → a GENUINE failure (ADR-064 `profile_on_ddl_is_failed` → UnsupportedStatement
        //     → 400), with NO index registered — HTTP-distinguishable from (1)-(3)'s 200/Plan.
        let (status, bytes) = post_query(
            app.clone(),
            &wire_request(
                "PROFILE CREATE INDEX ON :Person(name)",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "a PROFILE-of-DDL is a genuine failure, not a Committed success"
        );
        match decode_terminal_envelope(&bytes).body {
            WireTerminalBody::Error { message, .. } => {
                assert_eq!(
                    message,
                    ErrorCode::UnsupportedStatement.public_message(),
                    "the failure is the ADR-064 profile_on_ddl_is_failed rejection"
                );
            }
            other => panic!("expected an Error terminal body, got {other:?}"),
        }

        // The failed PROFILE-of-DDL registered no index (Person/name were interned by the seed).
        let (label_id, prop_id) = {
            let cat = embedded_db.storage().catalog().expect("catalog");
            (
                cat.label_id("Person")
                    .expect("label lookup")
                    .expect("Person interned"),
                cat.propkey_id("name")
                    .expect("prop lookup")
                    .expect("name interned"),
            )
        };
        let view = embedded_db.storage().snapshot_read().expect("read view");
        assert_eq!(
            view.index_definition(label_id.get(), prop_id.get())
                .expect("definition lookup"),
            None,
            "a rejected PROFILE CREATE INDEX registers no index"
        );

        drop(svc);
    }

    fn expected_explain_match_plan() -> WirePlanDocument {
        WirePlanDocument {
        segments: vec![WirePlanNode {
            id: 0,
            name: "Projection".to_owned(),
            args: vec![
                WirePlanArg {
                    name: "distinct".to_owned(),
                    value: "false".to_owned(),
                },
                WirePlanArg {
                    name: "items".to_owned(),
                    value: "[ReturnItem { expr: Expr { kind: PropertyAccess(Expr { kind: Variable(\
                            \"p\"), span: Span { start: 32, end: 33 } }, \"age\"), span: Span { start: \
                            32, end: 37 } }, alias: None, span: Span { start: 32, end: 37 } }]"
                        .to_owned(),
                },
            ],
            children: vec![WirePlanNode {
                id: 1,
                name: "LabelScan".to_owned(),
                args: vec![
                    WirePlanArg {
                        name: "slot".to_owned(),
                        value: "Slot(0)".to_owned(),
                    },
                    WirePlanArg {
                        name: "label".to_owned(),
                        value: "LabelId(0)".to_owned(),
                    },
                    WirePlanArg {
                        name: "residual_labels".to_owned(),
                        value: "[]".to_owned(),
                    },
                    WirePlanArg {
                        name: "prop_filters".to_owned(),
                        value: "[]".to_owned(),
                    },
                    WirePlanArg {
                        name: "pushed_where".to_owned(),
                        value: "[]".to_owned(),
                    },
                ],
                children: vec![],
                profile: None,
            }],
            profile: None,
        }],
    }
    }

    /// Slice 17c: EXPLAIN returns the exact recursive plan over both success framings, never rows or the
    /// Slice-14 `Committed` placeholder, and does not mutate the graph.
    #[tokio::test]
    async fn explain_profile_over_wire() {
        let path = tmp_path("explain-profile-over-wire");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let baseline = db.storage().node_count().expect("node count");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        for framing in [WireFramingPreference::Json, WireFramingPreference::Ndjson] {
            let mut request = wire_request(
                "EXPLAIN MATCH (p:Person) RETURN p.age",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            );
            request.framing = framing;
            let (status, bytes) = post_query(app.clone(), &request).await;
            assert_eq!(status, StatusCode::OK);
            let encoded = match framing {
                WireFramingPreference::Json => bytes.as_slice(),
                WireFramingPreference::Ndjson => bytes
                    .strip_suffix(b"\n")
                    .expect("a non-read NDJSON result is exactly one terminated record"),
            };
            assert_eq!(
                decode_response(encoded).body,
                WireResponseBody::Plan {
                    plan: expected_explain_match_plan(),
                },
                "the decoded {framing:?} response is the exact plan tree"
            );
        }

        assert_eq!(
            db.storage().node_count().expect("node count"),
            baseline,
            "EXPLAIN is side-effect-free"
        );
        drop(svc);
    }

    fn assert_profile_counters_are_wire_exact(node: &WirePlanNode) {
        let profile = node
            .profile
            .as_ref()
            .unwrap_or_else(|| panic!("PROFILE node `{}` has no counter block", node.name));
        let nanos = profile.time_coarse.parse::<u128>().unwrap_or_else(|_| {
            panic!("`{}` is not decimal u128 nanoseconds", profile.time_coarse)
        });
        assert_eq!(
            nanos.to_string(),
            profile.time_coarse,
            "time_coarse is canonical decimal total nanoseconds"
        );
        for child in &node.children {
            assert_profile_counters_are_wire_exact(child);
        }
    }

    /// Slice 17c: a writer-lane PROFILE executes and commits remotely, while returning the complete plan
    /// with a `{rows,work,time_coarse}` block on every operator.
    #[tokio::test]
    async fn profile_write_executes_remote() {
        let path = tmp_path("profile-write-executes-remote");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let baseline = db.storage().node_count().expect("node count");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), 1_000_000);

        let (status, bytes) = post_query(
            app,
            &wire_request(
                "PROFILE CREATE (:ProfiledRemote {name: 'landed'})",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let plan = match decode_response(&bytes).body {
            WireResponseBody::Plan { plan } => plan,
            other => panic!("PROFILE-write must return Plan, got {other:?}"),
        };
        assert!(!plan.segments.is_empty());
        for segment in &plan.segments {
            assert_profile_counters_are_wire_exact(segment);
        }
        assert!(
            plan.segments.iter().any(|segment| {
                segment.name == "Create"
                    && segment
                        .profile
                        .as_ref()
                        .is_some_and(|profile| profile.rows > 0)
            }),
            "the Create operator reports real row counters: {plan:?}"
        );
        assert_eq!(
            db.storage().node_count().expect("node count"),
            baseline + 1,
            "PROFILE CREATE committed the node"
        );
        let result = db
            .session()
            .run(
                "MATCH (n:ProfiledRemote) RETURN n.name AS name",
                grax::params! {},
            )
            .expect("the committed node is remotely visible");
        assert_eq!(result.rows.len(), 1);
        drop(svc);
    }

    /// Slice 17c's exact DTO proof: ids, names, source-ordered args, recursive children, counters, and
    /// total nanoseconds all map without loss; absent child profile is omitted rather than `null`.
    #[test]
    fn plan_document_fields_and_profile_counters_are_exact() {
        let outcome = StatementOutcome::Plan {
            plan: PublicPlanDocument {
                segments: vec![PublicPlanNode {
                    id: 7,
                    name: "Root".to_owned(),
                    args: vec![
                        PublicPlanArg {
                            name: "second".to_owned(),
                            value: "2".to_owned(),
                        },
                        PublicPlanArg {
                            name: "first".to_owned(),
                            value: "1".to_owned(),
                        },
                    ],
                    children: vec![PublicPlanNode {
                        id: 8,
                        name: "Child".to_owned(),
                        args: vec![],
                        children: vec![],
                        profile: None,
                    }],
                    profile: Some(PublicPlanProfile {
                        rows: 3,
                        work: 5,
                        time_coarse: Duration::new(12, 345),
                    }),
                }],
            },
        };
        let wire = convert_outcome(outcome, &MatrixResolver).expect("plan converts");
        let expected_plan = WirePlanDocument {
            segments: vec![WirePlanNode {
                id: 7,
                name: "Root".to_owned(),
                args: vec![
                    WirePlanArg {
                        name: "second".to_owned(),
                        value: "2".to_owned(),
                    },
                    WirePlanArg {
                        name: "first".to_owned(),
                        value: "1".to_owned(),
                    },
                ],
                children: vec![WirePlanNode {
                    id: 8,
                    name: "Child".to_owned(),
                    args: vec![],
                    children: vec![],
                    profile: None,
                }],
                profile: Some(WirePlanProfile {
                    rows: 3,
                    work: 5,
                    time_coarse: "12000000345".to_owned(),
                }),
            }],
        };
        assert_eq!(
            wire.body,
            WireResponseBody::Plan {
                plan: expected_plan,
            }
        );
        assert_eq!(
            to_json(&wire).expect("plan encodes"),
            format!(
                r#"{{"format_version":{},"handle":null,"effective_deadline":null,"body":{{"kind":"plan","plan":{{"segments":[{{"id":7,"name":"Root","args":[{{"name":"second","value":"2"}},{{"name":"first","value":"1"}}],"children":[{{"id":8,"name":"Child","args":[],"children":[]}}],"profile":{{"rows":3,"work":5,"time_coarse":"12000000345"}}}}]}}}}}}"#,
                WIRE_VERSION.0
            )
        );
    }

    /// Slice 17c keeps ADR-037 truthful for a plan generated by a committed writer-lane mutation, while
    /// a read-lane EXPLAIN with the same delivery failure returns its typed encoding error.
    #[tokio::test]
    async fn plan_encode_failure_is_lane_aware_and_commit_truthful() {
        let path = tmp_path("plan-encode-failure-lanes");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let baseline = db.storage().node_count().expect("node count");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let app = router(svc.clone(), MIN_RESPONSE_BYTES);

        let (status, bytes) = post_query(
            app.clone(),
            &wire_request(
                "PROFILE CREATE (:CommittedProfileFallback)",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(matches!(
            decode_response(&bytes).body,
            WireResponseBody::Committed
        ));
        assert_eq!(
            db.storage().node_count().expect("node count"),
            baseline + 1,
            "the writer-lane PROFILE mutation landed before its plan overflowed"
        );

        let (status, bytes) = post_query(
            app,
            &wire_request(
                "EXPLAIN MATCH (p:Person) RETURN p.age",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        let error = decode_error(&bytes);
        assert_eq!(error.code, WireErrorCode::ResponseBufferOverflow);
        assert_eq!(
            error.message,
            ErrorCode::ResponseBufferOverflow.public_message()
        );
        assert!(
            error.partial_plan.is_none(),
            "an encode failure is not a partial execution failure"
        );
        drop(svc);
    }

    // The deterministic, discriminating dropped-future resource-lifetime proof for the read-class dispatch
    // path lives as a LIBRARY unit test in `src/read_executor.rs`
    // (`dropped_dispatch_future_keeps_admission_charged_until_the_blocking_task_completes`): it needs the
    // executor's private `#[cfg(test)]` `dispatch_drive_hold` latch — invisible to this integration crate —
    // to park the blocking task with admission charged and prove a dropped caller future leaves it charged
    // until the task actually completes (a bounded-polling integration test here could not distinguish a
    // correct impl from a buggy release-on-drop one).

    // -------------------------------------------------------------------------------------------------
    // 14f. The real loopback-default HTTP listener: `bind_listener`/`serve_http`, the `allow_insecure_
    //      remote` acknowledgement gate, and the prominent non-loopback warning. These are the FIRST
    //      tests that bind a real socket and run `axum::serve` (the scoped tokio `net`+`time` exception).
    // -------------------------------------------------------------------------------------------------

    /// A minimal `tracing::Subscriber` that counts WARN-level events emitted by `grax-server` code —
    /// mirrors `src/querylog_capture.rs`'s hand-rolled subscriber pattern, but filters on LEVEL+target
    /// rather than the querylog target, so it isolates `listener.rs`'s one non-loopback bind warning from
    /// any incidental axum/hyper events. Installed thread-locally via `tracing::subscriber::set_default`;
    /// on the current-thread test runtime the warn fires on the same thread as the `bind_listener().await`,
    /// so a thread-local default sees it.
    struct WarnCounter {
        count: Arc<AtomicUsize>,
    }

    impl Subscriber for WarnCounter {
        fn enabled(&self, _m: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _s: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _s: &Id, _v: &Record<'_>) {}
        fn record_follows_from(&self, _s: &Id, _f: &Id) {}
        fn event(&self, event: &Event<'_>) {
            let md = event.metadata();
            if *md.level() == Level::WARN && md.target().starts_with("grax_server") {
                self.count.fetch_add(1, Ordering::SeqCst);
            }
        }
        fn enter(&self, _s: &Id) {}
        fn exit(&self, _s: &Id) {}
    }

    /// Issue a REAL socket-level `GET <path>` against `addr` from the blocking pool (a raw `std::net`
    /// client — deliberately NOT a tokio/hyper client, so no `io-util`/HTTP-client dependency is pulled
    /// in beyond the `net` feature this slice already adds). Runs on `spawn_blocking` so the current-thread
    /// runtime stays free to poll the spawned `axum::serve` task and accept the connection. Returns the
    /// response's status line (its first line).
    async fn http_get_status_line(addr: SocketAddr, path: &str) -> String {
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || {
            use std::io::{Read, Write};
            let mut stream =
                std::net::TcpStream::connect(addr).expect("connect to the bound listener");
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .expect("set read timeout");
            let request =
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
            stream
                .write_all(request.as_bytes())
                .expect("write the request");
            stream.flush().expect("flush the request");
            let mut buf = Vec::new();
            // `Connection: close` makes hyper close the socket after the full response, so `read_to_end`
            // returns cleanly at EOF.
            stream.read_to_end(&mut buf).expect("read the response");
            let text = String::from_utf8_lossy(&buf);
            text.lines().next().unwrap_or_default().to_owned()
        })
        .await
        .expect("the blocking client task joins")
    }

    /// Bind an HTTP listener for a socket-binding acceptance test. **Fails closed**: a denied or otherwise
    /// failed bind fails the named test and is never downgraded to a skip (the rule `phase6_gate.rs` applies
    /// to its remote-surface rows). The gate host can bind loopback.
    async fn bind_http_required(
        cfg: &HttpConfig,
        test: &str,
    ) -> (tokio::net::TcpListener, SocketAddr) {
        require_http_bind(bind_listener(cfg).await, test)
    }

    /// The decision point for [`bind_http_required`], synchronous and generic so a synthetic error can
    /// drive it. **Every** `Err` panics with the fatal marker and the test's own name.
    fn require_http_bind<T>(result: Result<T, ListenerError>, test: &str) -> T {
        match result {
            Ok(value) => value,
            Err(ListenerError::Io(e)) if e.kind() == std::io::ErrorKind::PermissionDenied => {
                panic!("{test}: HARD ACCEPTANCE FAILURE -- the environment denied the HTTP bind ({e}); a denied bind fails the row and is never a skip")
            }
            Err(e) => panic!("{test}: HARD ACCEPTANCE FAILURE -- bind_listener failed: {e:?}"),
        }
    }

    /// Like [`probe_loopback_addr_required`], but the port must differ from `taken` (the HTTP probe's),
    /// so two live listeners never share a port.
    fn probe_distinct_loopback_addr_required(test: &str, taken: SocketAddr) -> SocketAddr {
        loop {
            let addr = probe_loopback_addr_required(test);
            if addr.port() != taken.port() {
                return addr;
            }
        }
    }

    /// The decision point for the `cargo tree` feature-graph probe: a command that cannot be spawned, or
    /// that exits unsuccessfully, fails the row (with its stderr) instead of skipping it.
    fn require_cargo_tree(
        result: std::io::Result<std::process::Output>,
        test: &str,
    ) -> std::process::Output {
        match result {
            Ok(output) if output.status.success() => output,
            Ok(output) => panic!(
                "{test}: HARD ACCEPTANCE FAILURE -- `cargo tree` exited with {} ({}); the gate runs under cargo, so this fails the row and is never a skip",
                output.status,
                String::from_utf8_lossy(&output.stderr).trim()
            ),
            Err(e) => panic!(
                "{test}: HARD ACCEPTANCE FAILURE -- `cargo tree` could not be run ({e}); the gate runs under cargo, so this fails the row and is never a skip"
            ),
        }
    }

    /// The non-gRPC rows that used to skip (`cargo tree` and the HTTP listener rows) fail closed: a denied
    /// bind, an unrunnable `cargo tree` or a failing one, driven through the real decision helpers with each
    /// row's own name, fails that row with the fatal marker and its name; and each row's own body still
    /// binds through a fail-closed helper and contains no skip pattern.
    #[test]
    fn http_and_tooling_denial_fails_each_row_through_the_real_decision_helpers() {
        const HTTP_BIND_ROWS: [&str; 3] = [
            "listener_default_is_loopback",
            "listener_safe_default",
            "listener_remote_with_ack_starts_and_warns",
        ];
        /// Every direct probe site that used to skip: (row, probe label, helper). The label is the exact
        /// string the real test passes, so a failure names the tail and protocol that was denied.
        const PROBE_SITES: [(&str, &str, &str); 6] = [
            (
                "serve_http_serves_a_real_connection",
                "serve_http_serves_a_real_connection",
                "probe_loopback_addr_required",
            ),
            (
                "lifecycle_shutdown_states_and_join_order",
                "lifecycle_shutdown_states_and_join_order (real-listener tail, HTTP probe)",
                "probe_loopback_addr_required",
            ),
            (
                "lifecycle_shutdown_states_and_join_order",
                "lifecycle_shutdown_states_and_join_order (real-listener tail, gRPC probe)",
                "probe_distinct_loopback_addr_required",
            ),
            (
                "lifecycle_shutdown_states_and_join_order",
                "lifecycle_shutdown_states_and_join_order (listener-stop-failure tail, gRPC probe)",
                "probe_loopback_addr_required",
            ),
            (
                "one_service_writer_scheduler_and_governor_across_live_surfaces",
                "one_service_writer_scheduler_and_governor_across_live_surfaces (HTTP probe)",
                "probe_loopback_addr_required",
            ),
            (
                "one_service_writer_scheduler_and_governor_across_live_surfaces",
                "one_service_writer_scheduler_and_governor_across_live_surfaces (gRPC probe)",
                "probe_distinct_loopback_addr_required",
            ),
        ];
        const CARGO_ROW: &str = "grpc_feature_graph_has_no_rt_multi_thread";

        fn text_of(payload: Box<dyn std::any::Any + Send>) -> String {
            payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_else(|| "<non-string panic payload>".to_owned())
        }
        fn must_fail(label: &str, test: &str, case: impl FnOnce()) {
            let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(case))
                .expect_err(&format!("{test}: {label} must fail the row, not skip"));
            let text = text_of(payload);
            assert!(
                text.contains("HARD ACCEPTANCE FAILURE") && text.contains(test),
                "{test}: {label} must fail with the marker and the row's name, got: {text}"
            );
        }
        fn denied() -> std::io::Error {
            std::io::Error::from(std::io::ErrorKind::PermissionDenied)
        }
        /// The code of the named test (line comments removed), from its header to its closing brace.
        fn code_of(source: &str, test: &str) -> String {
            let header = [
                format!("async fn {test}() {{\n"),
                format!("fn {test}() {{\n"),
            ]
            .into_iter()
            .find_map(|h| source.find(&h).map(|at| at + h.len()))
            .unwrap_or_else(|| panic!("{test}: the acceptance test is missing"));
            let body = &source[header..];
            let end = body
                .find("\n    }\n")
                .unwrap_or_else(|| panic!("{test}: cannot find the end of the test body"));
            body[..end]
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n")
        }
        fn assert_free_of(code: &str, test: &str, banned: &[&str]) {
            for pattern in banned {
                assert!(
                    !code.contains(pattern),
                    "{test} must not contain `{pattern}`: a skip branch, an early exit or a hidden call"
                );
            }
        }

        // The decision helpers, driven with denials.
        for test in HTTP_BIND_ROWS {
            must_fail("HTTP PermissionDenied", test, || {
                require_http_bind::<()>(Err(ListenerError::Io(denied())), test)
            });
            must_fail("HTTP InvalidConfiguration", test, || {
                require_http_bind::<()>(Err(ListenerError::InvalidConfiguration), test)
            });
        }
        for (_, label, _) in PROBE_SITES {
            must_fail("probe denied", label, || {
                let _ = require_probe_addr(Err(denied()), label);
            });
        }
        must_fail("`cargo tree` cannot be spawned", CARGO_ROW, || {
            let _ = require_cargo_tree(Err(denied()), CARGO_ROW);
        });
        {
            let failing = std::process::Command::new(env!("CARGO"))
                .arg("--this-is-not-a-cargo-flag")
                .output()
                .expect("cargo itself must be runnable here");
            assert!(
                !failing.status.success(),
                "the probe command must really exit unsuccessfully"
            );
            must_fail("`cargo tree` exits unsuccessfully", CARGO_ROW, || {
                let _ = require_cargo_tree(Ok(failing), CARGO_ROW);
            });
        }

        // Each row's own body still goes through the helper and holds no skip pattern.
        let source = include_str!("phase5_gate.rs");
        let strict = [
            "SKIP",
            "return;",
            "=> return",
            " return ",
            "PermissionDenied",
            "/*",
            "TcpListener::bind",
            "if let",
            "let Ok",
            "let Some",
            "let Err",
            ".ok()",
            "is_ok()",
        ];
        for test in HTTP_BIND_ROWS {
            let code = code_of(source, test);
            assert!(
                code.contains(&format!("bind_http_required(&cfg, \"{test}\")")),
                "{test} no longer binds through bind_http_required"
            );
            assert_free_of(&code, test, &strict);
        }
        {
            let code = code_of(source, CARGO_ROW);
            assert!(
                code.contains(&format!("\"{CARGO_ROW}\",")) && code.contains("require_cargo_tree("),
                "{CARGO_ROW} no longer runs `cargo tree` through require_cargo_tree"
            );
            assert_free_of(
                &code,
                CARGO_ROW,
                &[
                    "SKIP",
                    "unavailable",
                    "/*",
                    "return;",
                    "=> return",
                    " return ",
                ],
            );
        }
        // The probe rows are long multi-surface tests with legitimate `if let` elsewhere, so the scan is
        // narrower: every one of the six probe sites must still be its exact fail-closed call with its
        // exact label inside its own row, and the rows hold no skip marker, raw probe bind or bare early
        // return.
        for (test, label, helper) in PROBE_SITES {
            let code = code_of(source, test);
            let compact: String = code.split_whitespace().collect();
            assert!(
                compact.contains(
                    &format!("{helper}(\"{label}\"")
                        .split_whitespace()
                        .collect::<String>()
                ),
                "{label}: the probe no longer goes through {helper}"
            );
            assert_free_of(
                &code,
                test,
                &[
                    "SKIP",
                    "PermissionDenied",
                    "TcpListener::bind",
                    "/*",
                    "return;",
                    "=> return",
                ],
            );
        }
    }

    /// `HttpConfig::default()` binds loopback with an OS-assigned port and the safe field values.
    #[tokio::test]
    async fn listener_default_is_loopback() {
        let cfg = HttpConfig::default();
        // The locked Default field values (Design Decision D7).
        assert!(
            cfg.bind_addr.ip().is_loopback(),
            "the default bind address is loopback"
        );
        assert_eq!(
            cfg.bind_addr.port(),
            0,
            "the default requests an OS-assigned port"
        );
        assert!(
            !cfg.allow_insecure_remote,
            "the default does not acknowledge an insecure remote bind"
        );
        assert_eq!(
            cfg.max_response_bytes,
            10 * 1024 * 1024,
            "the default response cap is 10 MiB"
        );
        assert_eq!(
            cfg.max_request_bytes,
            4 * 1024 * 1024,
            "the default request cap is 4 MiB"
        );

        // A real bind succeeds and the OS-assigned address is loopback with a real (non-zero) port. The
        // scoped `WarnCounter` proves a LOOPBACK bind emits NO non-loopback warning (a buggy impl that
        // warned here would fail the `== 0` assertion). Fails closed if the bind is denied (see
        // `bind_http_required`).
        let warns = Arc::new(AtomicUsize::new(0));
        let (listener, addr) = {
            let _sub = tracing::subscriber::set_default(WarnCounter {
                count: warns.clone(),
            });
            bind_http_required(&cfg, "listener_default_is_loopback").await
        };
        assert_eq!(
            warns.load(Ordering::SeqCst),
            0,
            "a loopback bind emits no non-loopback warning"
        );
        assert!(
            addr.ip().is_loopback(),
            "the real assigned address is loopback, got {addr}"
        );
        assert_ne!(addr.port(), 0, "the OS assigned a concrete port");
        drop(listener);
    }

    /// The canonical safe-default baseline: bind with the default (loopback) config and prove a REAL
    /// accepted connection is served a `200` from `GET /health`.
    #[tokio::test]
    async fn listener_safe_default() {
        let path = tmp_path("listener_safe_default");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        let cfg = HttpConfig::default();
        // Scoped `WarnCounter` proves the LOOPBACK bind emits NO non-loopback warning; fails closed
        // if the bind is denied (see `bind_http_required`).
        let warns = Arc::new(AtomicUsize::new(0));
        let (listener, addr) = {
            let _sub = tracing::subscriber::set_default(WarnCounter {
                count: warns.clone(),
            });
            bind_http_required(&cfg, "listener_safe_default").await
        };
        assert_eq!(
            warns.load(Ordering::SeqCst),
            0,
            "a loopback bind emits no non-loopback warning"
        );
        assert!(
            addr.ip().is_loopback(),
            "safe default is loopback, got {addr}"
        );

        let max = cfg.max_response_bytes;
        let serve_svc = svc.clone();
        // Spawn the real server on the current-thread runtime; it polls cooperatively while the blocking
        // client below runs on the blocking pool.
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router(serve_svc, max).into_make_service()).await;
        });

        let status_line = http_get_status_line(addr, "/health").await;
        assert!(
            status_line.contains("200"),
            "GET /health over the real loopback socket returns 200, got {status_line:?}"
        );

        server.abort();
        let _ = server.await;
        drop(svc);
        poll_claim_released(&db).await;
    }

    /// A non-loopback bind without the acknowledgement is rejected BEFORE any socket syscall (validate-
    /// before-bind), and an undersized response cap is rejected the same way — both with
    /// `ErrorCode::InvalidConfiguration`.
    #[tokio::test]
    async fn listener_remote_without_ack_is_rejected() {
        // `0.0.0.0` (the unspecified wildcard) is NOT loopback, so without `allow_insecure_remote` it is
        // rejected. `InvalidConfiguration` is produced by the pure `resolve_bind_addr` BEFORE any
        // `TcpListener::bind` runs, so no socket is ever opened (validate-before-bind, Principle 7).
        let cfg = HttpConfig {
            bind_addr: SocketAddr::from(([0, 0, 0, 0], 0)),
            allow_insecure_remote: false,
            ..HttpConfig::default()
        };
        let err = bind_listener(&cfg)
            .await
            .expect_err("0.0.0.0 without allow_insecure_remote is rejected");
        assert!(
            matches!(err, ListenerError::InvalidConfiguration),
            "the un-acknowledged non-loopback bind is an InvalidConfiguration, got {err:?}"
        );
        assert_eq!(
            err.code(),
            ErrorCode::InvalidConfiguration,
            "the listener error maps to the shared InvalidConfiguration code"
        );
        // Its Display carries a precise, operator-facing message, not the generic public_message() text.
        assert!(
            err.to_string().contains("allow_insecure_remote"),
            "the message names the acknowledgement requirement, got {err}"
        );

        // A `max_response_bytes` below the D5/D7 floor is rejected the same way — here on an OTHERWISE
        // valid (loopback) config, so ONLY the cap floor triggers the rejection.
        let undersized = HttpConfig {
            max_response_bytes: MIN_RESPONSE_BYTES - 1,
            ..HttpConfig::default()
        };
        let err = bind_listener(&undersized)
            .await
            .expect_err("a sub-floor response cap is rejected");
        assert!(
            matches!(err, ListenerError::InvalidConfiguration),
            "an undersized response cap is an InvalidConfiguration, got {err:?}"
        );
        assert_eq!(err.code(), ErrorCode::InvalidConfiguration);
    }

    /// An acknowledged non-loopback bind starts, emits EXACTLY ONE prominent WARN, and serves a real
    /// accepted connection a `200`.
    #[tokio::test]
    async fn listener_remote_with_ack_starts_and_warns() {
        let path = tmp_path("listener_with_ack");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        let cfg = HttpConfig {
            bind_addr: SocketAddr::from(([0, 0, 0, 0], 0)),
            allow_insecure_remote: true,
            ..HttpConfig::default()
        };

        // Capture the bind-time warning with a thread-local subscriber (see `WarnCounter`). Fails
        // closed if the bind is denied (see `bind_http_required`).
        let warns = Arc::new(AtomicUsize::new(0));
        let (listener, addr) = {
            let _sub = tracing::subscriber::set_default(WarnCounter {
                count: warns.clone(),
            });
            bind_http_required(&cfg, "listener_remote_with_ack_starts_and_warns").await
        };
        assert_eq!(
        warns.load(Ordering::SeqCst),
        1,
        "exactly one WARN-level event is emitted at bind for the acknowledged non-loopback listener"
    );
        assert_ne!(addr.port(), 0, "the OS assigned a concrete port");

        // `0.0.0.0` binds all interfaces (including loopback), so connect via loopback on the real port.
        let connect_addr = SocketAddr::from(([127, 0, 0, 1], addr.port()));
        let max = cfg.max_response_bytes;
        let serve_svc = svc.clone();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router(serve_svc, max).into_make_service()).await;
        });

        let status_line = http_get_status_line(connect_addr, "/health").await;
        assert!(
        status_line.contains("200"),
        "a real client connection to the acknowledged listener is served 200, got {status_line:?}"
    );

        server.abort();
        let _ = server.await;
        drop(svc);
        poll_claim_released(&db).await;
    }

    /// Like [`http_get_status_line`], but tolerates the brief window in which a server that binds INSIDE a
    /// spawned task (e.g. [`serve_http`], which binds only once its future is first polled) has not yet
    /// begun accepting: it retries `connect` on `ConnectionRefused`/`ConnectionReset` for a bounded time.
    /// The `bind_listener`-based tests don't need this (they bind the socket to completion BEFORE spawning
    /// the serve loop, so the listen socket already queues connects), but the direct `serve_http` test
    /// does — the internal bind races the client.
    async fn http_get_status_line_retrying(addr: SocketAddr, path: &str) -> String {
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || {
            use std::io::{Read, Write};
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut stream = loop {
                match std::net::TcpStream::connect(addr) {
                    Ok(s) => break s,
                    Err(e)
                        if matches!(
                            e.kind(),
                            std::io::ErrorKind::ConnectionRefused
                                | std::io::ErrorKind::ConnectionReset
                        ) && Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    Err(e) => panic!("connect to the serve_http listener failed: {e}"),
                }
            };
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .expect("set read timeout");
            let request =
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
            stream
                .write_all(request.as_bytes())
                .expect("write the request");
            stream.flush().expect("flush the request");
            let mut buf = Vec::new();
            stream.read_to_end(&mut buf).expect("read the response");
            String::from_utf8_lossy(&buf)
                .lines()
                .next()
                .unwrap_or_default()
                .to_owned()
        })
        .await
        .expect("the blocking client task joins")
    }

    /// A real-socket `POST /query` against a `serve_http` listener (22b): same connect-retry idiom as
    /// [`http_get_status_line_retrying`], but carries a JSON-encoded `WireRequest` body and returns the
    /// status line plus the decoded response body, for a test that must inspect a write's outcome
    /// rather than just a health-check status.
    async fn http_post_query_retrying(
        addr: SocketAddr,
        req: &WireRequest,
    ) -> (String, WireResponse) {
        let body = to_json(req).expect("encode request");
        tokio::task::spawn_blocking(move || {
            use std::io::{Read, Write};
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut stream = loop {
                match std::net::TcpStream::connect(addr) {
                    Ok(s) => break s,
                    Err(e)
                        if matches!(
                            e.kind(),
                            std::io::ErrorKind::ConnectionRefused
                                | std::io::ErrorKind::ConnectionReset
                        ) && Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    Err(e) => panic!("connect to the serve_http listener failed: {e}"),
                }
            };
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .expect("set read timeout");
            let request = format!(
                "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream
                .write_all(request.as_bytes())
                .expect("write the request head");
            stream
                .write_all(body.as_bytes())
                .expect("write the request body");
            stream.flush().expect("flush the request");
            let mut buf = Vec::new();
            stream.read_to_end(&mut buf).expect("read the response");
            let text = String::from_utf8_lossy(&buf);
            let status_line = text.lines().next().unwrap_or_default().to_owned();
            let body_start = text.find("\r\n\r\n").map(|i| i + 4).unwrap_or(text.len());
            let response_body = decode_response(buf[body_start..].as_ref());
            (status_line, response_body)
        })
        .await
        .expect("the blocking client task joins")
    }

    /// Connects to a `serve_grpc` listener, sends the HTTP/2 client connection preface plus an empty
    /// SETTINGS frame, and returns the 9-byte frame header of the server's first response frame. The
    /// whole connect/write/read attempt is retried for a bounded time on definitive peer-closure
    /// errors: the probe-socket-to-server-bind handoff can let a connection succeed and then reset
    /// before the real listener accepts it, especially under a concurrent full-suite Linux run. Each
    /// retry uses a fresh stream. Per RFC 7540 the server's connection preface (its first frame) MUST
    /// be a SETTINGS frame (type 0x4, at header byte index 3), so a caller asserting that still proves
    /// the h2 accept loop + connection task ran; a persistent failure remains fatal at the deadline.
    async fn grpc_http2_settings_frame_header_retrying(addr: SocketAddr) -> [u8; 9] {
        tokio::task::spawn_blocking(move || {
            use std::io::{Read, Write};
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let attempt = (|| -> std::io::Result<[u8; 9]> {
                    let mut stream = std::net::TcpStream::connect(addr)?;
                    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
                    stream.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")?;
                    stream.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0])?;
                    stream.flush()?;
                    let mut header = [0u8; 9];
                    stream.read_exact(&mut header)?;
                    Ok(header)
                })();

                match attempt {
                    Ok(header) => return header,
                    Err(error)
                        if matches!(
                            error.kind(),
                            std::io::ErrorKind::ConnectionRefused
                                | std::io::ErrorKind::ConnectionReset
                                | std::io::ErrorKind::ConnectionAborted
                                | std::io::ErrorKind::BrokenPipe
                                | std::io::ErrorKind::UnexpectedEof
                        ) && Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    Err(error) => {
                        panic!("complete the serve_grpc HTTP/2 SETTINGS handshake: {error}")
                    }
                }
            }
        })
        .await
        .expect("the blocking client task joins")
    }

    /// Slice 14f follow-on — the PUBLIC `serve_http` entry point itself, driven end-to-end. Unlike the
    /// `bind_listener`-based listener tests (which bind first, then serve), `serve_http` binds the socket
    /// INTERNALLY, so this is the one test that exercises `serve_http`'s own bind→serve composition over a
    /// real accepted connection (closing the reviewer-flagged gap that `serve_http` was only compile-checked).
    /// A throwaway probe bind both discovers a free loopback port to hand to `serve_http` (which reports no
    /// address of its own) and fails the row closed if the bind is denied.
    #[tokio::test]
    async fn serve_http_serves_a_real_connection() {
        let path = tmp_path("serve-http-e2e");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        // Probe for a free loopback port (and detect a socket-denying sandbox) with a throwaway bind, then
        // hand that exact address to `serve_http`, which binds internally and exposes no address itself.
        let addr = probe_loopback_addr_required("serve_http_serves_a_real_connection");

        let cfg = HttpConfig {
            bind_addr: addr,
            allow_insecure_remote: false, // loopback needs no acknowledgement
            max_response_bytes: 1_000_000,
            max_request_bytes: 4 * 1024 * 1024,
        };
        // Drive the REAL public serving entry point on a background task (its accept loop runs until abort).
        let serve_svc = svc.clone();
        let server = tokio::spawn(async move { serve_http(serve_svc, cfg).await });

        // A genuine client connection, retrying until `serve_http`'s internal bind has completed.
        let status_line = http_get_status_line_retrying(addr, "/health").await;
        assert!(
        status_line.contains("200"),
        "serve_http serves GET /health over a real loopback socket with 200, got {status_line:?}"
    );

        server.abort();
        let _ = server.await;
        drop(svc);
        poll_claim_released(&db).await;
    }

    // ================================================================================================
    // Phase 5 Slice 18.1 — HTTP index write wrappers + GET /index-jobs/{id} + shared admin infra.
    // ================================================================================================

    /// Seed one `Person` node whose `name` property is an UNENCODABLE list value (ADR-030), so a
    /// `CREATE INDEX ON :Person(name)` backfill fails and the job reaches `Failed`.
    fn seed_unencodable(db: &Database) {
        let w = db.storage().begin_write().unwrap();
        let person = w.intern_label("Person").unwrap();
        let name = w.intern_propkey("name").unwrap();
        let mut m = PropMap::new();
        m.insert(
            name,
            Value::List(vec![Value::Int(1), Value::Int(2), Value::Int(3)]),
        );
        w.create_node(vec![person], m).unwrap();
        w.commit().unwrap();
    }

    /// `http_index_ddl_jobs` (A1, A3): each terminal state on its OWN fresh service, plus the not-found /
    /// malformed-id / duplicate-create / absent-drop edge cases.
    #[tokio::test]
    async fn http_index_ddl_jobs() {
        // ---- Online: seed matching nodes, POST -> 202 building, wake -> online (progress present) ----
        {
            let path = tmp_path("ddl-jobs-online");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed(&db);
            let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");
            let app = router(svc.clone(), 1_000_000);

            let (status, bytes) = post_indexes(app.clone(), "Person", "name").await;
            assert_eq!(
                status,
                StatusCode::ACCEPTED,
                "POST /indexes returns 202 Accepted"
            );
            // The Ddl-only contract (D1): a successful wrapper response is EXACTLY a `Ddl` body — never a
            // `Rows`/`Write`/`Plan` body (a non-`Ddl` completed outcome becomes InternalError/500,
            // not 202-encoded). `decode_ddl` panics on any other variant, so this pins the contract.
            assert!(
                matches!(decode_response(&bytes).body, WireResponseBody::Ddl { .. }),
                "a 202 wrapper POST response is exactly a Ddl body (the Ddl-only contract)"
            );
            let (job_id, _index_id, _generation, state) = decode_ddl(&bytes);
            assert_eq!(
            state,
            WireIndexJobState::Building,
            "the 202 body's deterministic registration state is building (no racy immediate GET)"
        );

            let job = poll_job_until(&app, &db, job_id, WireIndexJobState::Online).await;
            assert_eq!(job.job_id, job_id);
            assert_eq!(job.kind, WireJobKind::Create);
            assert_eq!(job.label, "Person");
            assert_eq!(job.property, "name");
            assert!(
                job.progress.is_some(),
                "an online create job has recorded progress"
            );

            // ---- Removed: DELETE after online -> 202, wake -> the drop job reaches removed ----
            let (drop_status, drop_bytes) = delete_indexes(app.clone(), "Person", "name").await;
            assert_eq!(
                drop_status,
                StatusCode::ACCEPTED,
                "DELETE /indexes returns 202"
            );
            let (drop_job_id, _, _, drop_state) = decode_ddl(&drop_bytes);
            assert_eq!(drop_state, WireIndexJobState::Dropping);
            let removed = poll_job_until(&app, &db, drop_job_id, WireIndexJobState::Removed).await;
            assert_eq!(removed.kind, WireJobKind::Drop);

            drop(svc);
        }

        // ---- Cancelled: scheduler STOPPED so the create cannot advance; DELETE cancels it ----
        {
            let path = tmp_path("ddl-jobs-cancelled");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed(&db);
            // Stop the shared scheduler up front, so the create job stays Building (cannot advance).
            db.begin_shutdown();
            db.join().expect("join scheduler");
            let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");
            let app = router(svc.clone(), 1_000_000);

            let (status, bytes) = post_indexes(app.clone(), "Person", "name").await;
            assert_eq!(status, StatusCode::ACCEPTED);
            let (create_job, _, _, state) = decode_ddl(&bytes);
            assert_eq!(state, WireIndexJobState::Building);

            // DROP on a Building generation synchronously cancels the create job in the same commit.
            let (drop_status, _drop_bytes) = delete_indexes(app.clone(), "Person", "name").await;
            assert_eq!(drop_status, StatusCode::ACCEPTED);

            let (get_status, get_bytes) = get_index_job(app.clone(), create_job).await;
            assert_eq!(get_status, StatusCode::OK);
            assert_eq!(
                decode_job(&get_bytes).state,
                WireIndexJobState::Cancelled,
                "DROP cancels the in-flight Building create job"
            );

            drop(svc);
        }

        // ---- Failed: an unencodable indexed value fails the backfill ----
        {
            let path = tmp_path("ddl-jobs-failed");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed_unencodable(&db);
            let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");
            let app = router(svc.clone(), 1_000_000);

            let (status, bytes) = post_indexes(app.clone(), "Person", "name").await;
            assert_eq!(status, StatusCode::ACCEPTED);
            let (job_id, _, _, _) = decode_ddl(&bytes);
            let failed = poll_job_until(&app, &db, job_id, WireIndexJobState::Failed).await;
            assert!(
                failed.error.is_some(),
                "a failed job carries an error message"
            );

            drop(svc);
        }

        // ---- Edge cases: unknown id -> 404, malformed id -> 400, duplicate create, absent drop ----
        {
            let path = tmp_path("ddl-jobs-edges");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed(&db);
            let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");
            let app = router(svc.clone(), 1_000_000);

            // Unknown id -> 404 IndexJobNotFound.
            let (status, bytes) = get_index_job(app.clone(), 4242).await;
            assert_eq!(status, StatusCode::NOT_FOUND);
            assert_eq!(decode_error(&bytes).code, WireErrorCode::IndexJobNotFound);

            // Malformed id -> 400 InvalidArgument.
            let (status, bytes) = get_index_job_raw(app.clone(), "not-a-number").await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(decode_error(&bytes).code, WireErrorCode::InvalidArgument);

            // Duplicate create -> IndexAlreadyExists (409).
            let (status, _) = post_indexes(app.clone(), "Person", "name").await;
            assert_eq!(status, StatusCode::ACCEPTED);
            let (dup_status, dup_bytes) = post_indexes(app.clone(), "Person", "name").await;
            assert_eq!(dup_status, StatusCode::CONFLICT);
            assert_eq!(
                decode_error(&dup_bytes).code,
                WireErrorCode::IndexAlreadyExists
            );

            // Absent drop -> IndexNotFound (404).
            let (miss_status, miss_bytes) =
                delete_indexes(app.clone(), "Person", "nonexistent").await;
            assert_eq!(miss_status, StatusCode::NOT_FOUND);
            assert_eq!(decode_error(&miss_bytes).code, WireErrorCode::IndexNotFound);

            drop(svc);
        }
    }

    /// Map a durable `JobKind`/`JobStatus` to its expected wire spelling (test-local mirror, so the DTO
    /// correspondence assertions below prove full field agreement with the durable record).
    fn expect_wire_kind(kind: grax_storage::JobKind) -> WireJobKind {
        match kind {
            grax_storage::JobKind::Create => WireJobKind::Create,
            grax_storage::JobKind::Drop => WireJobKind::Drop,
        }
    }
    fn expect_wire_state(status: grax_storage::JobStatus) -> WireIndexJobState {
        match status {
            grax_storage::JobStatus::Building => WireIndexJobState::Building,
            grax_storage::JobStatus::Online => WireIndexJobState::Online,
            grax_storage::JobStatus::Failed => WireIndexJobState::Failed,
            grax_storage::JobStatus::Cancelled => WireIndexJobState::Cancelled,
            grax_storage::JobStatus::Dropping => WireIndexJobState::Dropping,
            grax_storage::JobStatus::Removed => WireIndexJobState::Removed,
        }
    }

    /// Assert EVERY `WireIndexJob` field corresponds to its durable `JobRecord` (A2/A10).
    fn assert_wire_matches_record(
        wire: &WireIndexJob,
        job_id: u32,
        record: &grax_storage::JobRecord,
        label: &str,
        property: &str,
    ) {
        assert_eq!(wire.job_id, job_id, "job_id");
        assert_eq!(wire.index_id, record.index_id.get(), "index_id");
        assert_eq!(wire.generation, record.generation.get(), "generation");
        assert_eq!(wire.kind, expect_wire_kind(record.kind), "kind");
        assert_eq!(wire.state, expect_wire_state(record.status), "state");
        assert_eq!(wire.label, label, "label");
        assert_eq!(wire.property, property, "property");
        assert_eq!(wire.error, record.error, "error");
        assert_eq!(
            wire.progress,
            record.progress.map(|p| p.to_string()),
            "progress (lossless decimal)"
        );
    }

    /// `http_index_wrapper_equals_query_ddl` (A2, A5): for a WELL-FORMED identifier the wrapper's durable
    /// `(job_id, JobRecord)` is IDENTICAL to `/query CREATE INDEX`'s, compared directly via storage, pinned
    /// to the same `Online` state, both before AND after a clean restart; the `WireIndexJob` DTOs
    /// correspond to those records; and the duplicate-create / missing-drop error codes match. Only the
    /// success status differs (202 vs 200).
    #[tokio::test]
    async fn http_index_wrapper_equals_query_ddl() {
        // Two equivalent, identically-seeded fresh databases.
        let path_wrap = tmp_path("equiv-wrapper");
        let _g_wrap = TempPath(path_wrap.clone());
        let path_query = tmp_path("equiv-query");
        let _g_query = TempPath(path_query.clone());

        let equivalence = {
            let db_wrap = TemporaryDatabase::create(&path_wrap, |path| Database::create(path))
                .expect("create wrapper db");
            seed(&db_wrap);
            let svc_wrap = ExecutionService::start(db_wrap.clone(), ServerConfig::default())
                .expect("start wrap");
            let app_wrap = router(svc_wrap.clone(), 1_000_000);

            let db_query = TemporaryDatabase::create(&path_query, |path| Database::create(path))
                .expect("create query db");
            seed(&db_query);
            let svc_query = ExecutionService::start(db_query.clone(), ServerConfig::default())
                .expect("start query");
            let app_query = router(svc_query.clone(), 1_000_000);

            // Wrapper: POST /indexes -> 202, capturing the COMPLETE Ddl tuple.
            let (wrap_status, wrap_bytes) = post_indexes(app_wrap.clone(), "Person", "name").await;
            assert_eq!(
                wrap_status,
                StatusCode::ACCEPTED,
                "the wrapper success status is 202"
            );
            let wrap_ddl = decode_ddl(&wrap_bytes);
            let wrap_job_id = wrap_ddl.0;

            // /query: CREATE INDEX -> 200, capturing the COMPLETE Ddl tuple.
            let query_req = wire_request(
                "CREATE INDEX ON :Person(name)",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            );
            let (query_status, query_bytes) = post_query(app_query.clone(), &query_req).await;
            assert_eq!(
                query_status,
                StatusCode::OK,
                "the /query success status is 200"
            );
            let query_ddl = decode_ddl(&query_bytes);
            let query_job_id = query_ddl.0;

            // The COMPLETE CREATE Ddl tuples (job_id, index_id, generation, state) are IDENTICAL — the
            // only difference between the two paths is the HTTP status (202 vs 200), asserted above.
            assert_eq!(
                wrap_ddl, query_ddl,
                "the wrapper and /query CREATE Ddl bodies are identical field-for-field"
            );

            // Drive both to Online, then read the durable records + confirm the DTOs correspond fully.
            let wrap_wire =
                poll_job_until(&app_wrap, &db_wrap, wrap_job_id, WireIndexJobState::Online).await;
            let query_wire = poll_job_until(
                &app_query,
                &db_query,
                query_job_id,
                WireIndexJobState::Online,
            )
            .await;

            let wrap_record = db_wrap
                .storage()
                .snapshot_read()
                .unwrap()
                .index_job(wrap_job_id)
                .unwrap()
                .expect("durable wrapper job");
            let query_record = db_query
                .storage()
                .snapshot_read()
                .unwrap()
                .index_job(query_job_id)
                .unwrap()
                .expect("durable query job");

            // EVERY `WireIndexJob` field corresponds to its durable record, on both paths.
            assert_wire_matches_record(&wrap_wire, wrap_job_id, &wrap_record, "Person", "name");
            assert_wire_matches_record(&query_wire, query_job_id, &query_record, "Person", "name");

            // Duplicate-create / missing-drop error-code parity (well-formed inputs).
            let (_, dup_wrap) = post_indexes(app_wrap.clone(), "Person", "name").await;
            let dup_query_req = wire_request(
                "CREATE INDEX ON :Person(name)",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            );
            let (_, dup_query) = post_query(app_query.clone(), &dup_query_req).await;
            assert_eq!(
                decode_error(&dup_wrap).code,
                decode_terminal_error_code(&dup_query),
                "duplicate-create error codes match"
            );
            assert_eq!(
                decode_error(&dup_wrap).code,
                WireErrorCode::IndexAlreadyExists
            );

            let (_, miss_wrap) = delete_indexes(app_wrap.clone(), "Person", "absent").await;
            let miss_query_req = wire_request(
                "DROP INDEX ON :Person(absent)",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            );
            let (_, miss_query) = post_query(app_query.clone(), &miss_query_req).await;
            assert_eq!(
                decode_error(&miss_wrap).code,
                decode_terminal_error_code(&miss_query),
                "missing-drop error codes match"
            );
            assert_eq!(decode_error(&miss_wrap).code, WireErrorCode::IndexNotFound);

            // The durable CREATE records agree field-for-field BEFORE restart.
            assert_eq!(
            wrap_record, query_record,
            "the wrapper and /query durable CREATE JobRecords are identical (well-formed input)"
        );

            // DROP equivalence: the wrapper's DELETE and /query DROP INDEX register identical cleanup
            // jobs, pinned to the same terminal `Removed` state (drop-to-Removed, per A2).
            let (wrap_drop_status, wrap_drop_bytes) =
                delete_indexes(app_wrap.clone(), "Person", "name").await;
            assert_eq!(
                wrap_drop_status,
                StatusCode::ACCEPTED,
                "the wrapper DROP is 202"
            );
            let wrap_drop_ddl = decode_ddl(&wrap_drop_bytes);
            let wrap_drop_job = wrap_drop_ddl.0;

            let query_drop_req = wire_request(
                "DROP INDEX ON :Person(name)",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            );
            let (query_drop_status, query_drop_bytes) =
                post_query(app_query.clone(), &query_drop_req).await;
            assert_eq!(query_drop_status, StatusCode::OK, "the /query DROP is 200");
            let query_drop_ddl = decode_ddl(&query_drop_bytes);
            let query_drop_job = query_drop_ddl.0;

            // The COMPLETE DROP Ddl tuples are IDENTICAL (only the HTTP status differs, 202 vs 200).
            assert_eq!(
                wrap_drop_ddl, query_drop_ddl,
                "the wrapper and /query DROP Ddl bodies are identical field-for-field"
            );

            let wrap_drop_wire = poll_job_until(
                &app_wrap,
                &db_wrap,
                wrap_drop_job,
                WireIndexJobState::Removed,
            )
            .await;
            let query_drop_wire = poll_job_until(
                &app_query,
                &db_query,
                query_drop_job,
                WireIndexJobState::Removed,
            )
            .await;

            let wrap_drop_record = db_wrap
                .storage()
                .snapshot_read()
                .unwrap()
                .index_job(wrap_drop_job)
                .unwrap()
                .expect("durable wrapper cleanup job");
            let query_drop_record = db_query
                .storage()
                .snapshot_read()
                .unwrap()
                .index_job(query_drop_job)
                .unwrap()
                .expect("durable query cleanup job");
            // Full DTO correspondence for the cleanup jobs, then full durable-record equality.
            assert_wire_matches_record(
                &wrap_drop_wire,
                wrap_drop_job,
                &wrap_drop_record,
                "Person",
                "name",
            );
            assert_wire_matches_record(
                &query_drop_wire,
                query_drop_job,
                &query_drop_record,
                "Person",
                "name",
            );
            assert_eq!(
            wrap_drop_record, query_drop_record,
            "the wrapper and /query durable DROP (cleanup) JobRecords are identical, pinned to Removed"
        );

            // Drop the routers + services + facade clones so the databases fully close before reopen.
            drop(app_wrap);
            drop(app_query);
            drop(svc_wrap);
            drop(svc_query);
            drop(db_wrap);
            drop(db_query);

            (
                wrap_job_id,
                query_job_id,
                wrap_record,
                query_record,
                wrap_drop_job,
                query_drop_job,
                wrap_drop_record,
                query_drop_record,
            )
        };
        let (
            wrap_job_id,
            query_job_id,
            wrap_record,
            query_record,
            wrap_drop_job,
            query_drop_job,
            wrap_drop_record,
            query_drop_record,
        ) = equivalence;

        // After a clean restart: the durable records are unchanged AND still identical.
        let db_wrap = TemporaryDatabase::create(&path_wrap, |path| Database::open(path))
            .expect("reopen wrapper db");
        let db_query = TemporaryDatabase::create(&path_query, |path| Database::open(path))
            .expect("reopen query db");
        let wrap_after = db_wrap
            .storage()
            .snapshot_read()
            .unwrap()
            .index_job(wrap_job_id)
            .unwrap()
            .expect("durable wrapper job after restart");
        let query_after = db_query
            .storage()
            .snapshot_read()
            .unwrap()
            .index_job(query_job_id)
            .unwrap()
            .expect("durable query job after restart");
        assert_eq!(
            wrap_after, wrap_record,
            "the wrapper record is unchanged across restart"
        );
        assert_eq!(
            query_after, query_record,
            "the /query record is unchanged across restart"
        );
        assert_eq!(
            wrap_after, query_after,
            "the wrapper and /query records remain identical after restart"
        );

        // The durable DROP (cleanup) records are likewise unchanged AND still identical after restart.
        let wrap_drop_after = db_wrap
            .storage()
            .snapshot_read()
            .unwrap()
            .index_job(wrap_drop_job)
            .unwrap()
            .expect("durable wrapper cleanup job after restart");
        let query_drop_after = db_query
            .storage()
            .snapshot_read()
            .unwrap()
            .index_job(query_drop_job)
            .unwrap()
            .expect("durable query cleanup job after restart");
        assert_eq!(
            wrap_drop_after, wrap_drop_record,
            "the wrapper cleanup record is unchanged across restart"
        );
        assert_eq!(
            query_drop_after, query_drop_record,
            "the /query cleanup record is unchanged across restart"
        );
        assert_eq!(
            wrap_drop_after, query_drop_after,
            "the wrapper and /query cleanup records remain identical after restart"
        );
        drop(db_wrap);
        drop(db_query);
    }

    /// `http_index_wrapper_commit_truthful_at_min_floor` (A1, A8).
    ///
    /// *Round-3 review consequence:* `MIN_RESPONSE_BYTES` was raised (Stage S3a, sub-slice S3a-a,
    /// Story 6a) to cover the LARGEST valid `Committed` envelope — one with populated control
    /// metadata — which now comfortably exceeds this admin wrapper's unpopulated, small-job-id `Ddl`
    /// detail (140 bytes vs. the 192-byte floor). At `max_response_bytes ==
    /// MIN_RESPONSE_BYTES`, THIS specific detail therefore now fits and encodes normally (`202`,
    /// never the `200`/`Committed` fallback this test originally exercised) — a genuine, disclosed
    /// consequence of the floor's own growth, not a defect: the Committed-fallback MECHANISM itself
    /// remains proven by the sibling floor tests using genuinely unboundable content
    /// (`http_committed_write_outcome_never_reports_client_error_after_durable_commit`,
    /// `plan_encode_failure_is_lane_aware_and_commit_truthful`). Admin wrappers do not accept query
    /// handles, and requested-deadline activation remains S3a-c scope. This test's remaining,
    /// still-valid value: durability (asserted via `db.storage()` directly, never via a capped GET)
    /// holds even at the smallest legally-constructible cap, regardless of which response shape the
    /// client happens to receive.
    #[tokio::test]
    async fn http_index_wrapper_commit_truthful_at_min_floor() {
        let path = tmp_path("commit-truthful-floor");
        let _g = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        // Stop the scheduler so the create stays Building deterministically (the DELETE then cancels it).
        db.begin_shutdown();
        db.join().expect("join scheduler");
        let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");
        let app = router(svc.clone(), MIN_RESPONSE_BYTES);

        // POST: this un-populated, small-job-id Ddl detail now fits within MIN_RESPONSE_BYTES -> 202.
        let (status, bytes) = post_indexes(app.clone(), "Person", "name").await;
        assert_eq!(
            status,
            StatusCode::ACCEPTED,
            "the un-populated Ddl detail fits at the floor and encodes normally"
        );
        assert!(
            matches!(decode_response(&bytes).body, WireResponseBody::Ddl { .. }),
            "the body is the normal detailed Ddl acknowledgement, not the Committed fallback"
        );

        // Durability at the deterministic fresh-DB id (the first CREATE is job id 0): it durably committed.
        let create_record = db
            .storage()
            .snapshot_read()
            .unwrap()
            .index_job(0)
            .unwrap()
            .expect("the first CREATE is durably job id 0");
        assert_eq!(create_record.kind, grax_storage::JobKind::Create);
        assert_eq!(create_record.status, grax_storage::JobStatus::Building);

        // DELETE: also fits and encodes normally; the cleanup job (id 1) durably committed, the
        // create job cancelled.
        let (drop_status, drop_bytes) = delete_indexes(app.clone(), "Person", "name").await;
        assert_eq!(drop_status, StatusCode::ACCEPTED);
        assert!(matches!(
            decode_response(&drop_bytes).body,
            WireResponseBody::Ddl { .. }
        ));
        let view = db.storage().snapshot_read().unwrap();
        assert_eq!(
            view.index_job(0).unwrap().unwrap().status,
            grax_storage::JobStatus::Cancelled,
            "the DROP durably cancelled the create job"
        );
        assert_eq!(
            view.index_job(1).unwrap().unwrap().kind,
            grax_storage::JobKind::Drop,
            "the DROP durably registered a cleanup job (id 1)"
        );
        drop(view);

        drop(svc);
    }

    /// `http_admin_failure_matrix` (A8): oversized body -> 413, malformed JSON -> 400, unsupported
    /// version -> 400 UnsupportedVersion, snapshot exhaustion on GET -> Busy/429 — each followed by a
    /// successful request (service survival).
    #[tokio::test]
    async fn http_admin_failure_matrix() {
        // Cases sharing one default service (each survival op uses a distinct property name).
        {
            let path = tmp_path("admin-matrix-default");
            let _g = TempPath(path.clone());
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            seed(&db);
            let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");
            let app = router(svc.clone(), 1_000_000);

            // 413: a whole-request body over the 4 MiB default cap (collection wins before decode).
            let oversized = format!(
                r#"{{"label":"Person","property":"{}","format_version":{}}}"#,
                "x".repeat(4 * 1024 * 1024 + 16),
                WIRE_VERSION.0
            );
            let (status, body) = indexes_request(app.clone(), "POST", oversized).await;
            assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
            assert_eq!(decode_error(&body).code, WireErrorCode::RequestTooLarge);
            // Survival.
            let (s, _) = post_indexes(app.clone(), "Person", "survive_413").await;
            assert_eq!(s, StatusCode::ACCEPTED);

            // 400: malformed JSON.
            let (status, body) =
                indexes_request(app.clone(), "POST", "{ not json".to_owned()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            let _ = decode_error(&body);
            let (s, _) = post_indexes(app.clone(), "Person", "survive_400").await;
            assert_eq!(s, StatusCode::ACCEPTED);

            // 400 UnsupportedVersion: a valid shape with another version.
            for version in [WireVersion::CURRENT.0 - 1, WireVersion::CURRENT.0 + 1] {
                let bad_version = format!(
                    r#"{{"label":"Person","property":"vprop","format_version":{}}}"#,
                    version
                );
                let (status, body) = indexes_request(app.clone(), "POST", bad_version).await;
                assert_eq!(status, StatusCode::BAD_REQUEST);
                assert_eq!(decode_error(&body).code, WireErrorCode::UnsupportedVersion);
            }
            let (s, _) = post_indexes(app.clone(), "Person", "survive_version").await;
            assert_eq!(s, StatusCode::ACCEPTED);

            drop(svc);
        }

        // Snapshot-exhaustion on GET -> Busy/429, on a service capped at one open read snapshot.
        {
            let path = tmp_path("admin-matrix-busy");
            let _g = TempPath(path.clone());
            let db = TemporaryDatabase::create(&path, |path| {
                Database::create_with_limits(
                    path,
                    WriteLimits {
                        max_open_read_txns: 1,
                        ..WriteLimits::default()
                    },
                )
            })
            .expect("create db");
            seed(&db);
            // A create so the GET target exists (the first CREATE is durably id 0); stop the scheduler so
            // it stays Building.
            db.begin_shutdown();
            db.join().expect("join scheduler");
            let config = ServerConfig {
                max_read_concurrency: 1,
                ..ServerConfig::default()
            };
            let svc = ExecutionService::start(db.clone(), config).expect("start");
            let app = router(svc.clone(), 1_000_000);
            let (status, _) = post_indexes(app.clone(), "Person", "name").await;
            assert_eq!(status, StatusCode::ACCEPTED);

            // Occupy the single read-snapshot slot; the admin GET's counted snapshot open is refused Busy.
            // (The first CREATE is durably job id 0.)
            let held = db.begin_read().expect("hold the only read snapshot");
            let (busy_status, busy_body) = get_index_job(app.clone(), 0).await;
            assert_eq!(
                busy_status,
                StatusCode::TOO_MANY_REQUESTS,
                "snapshot exhaustion -> 429"
            );
            assert_eq!(decode_error(&busy_body).code, WireErrorCode::Busy);

            // Release the slot and re-GET: the service survives and serves the durable job.
            drop(held);
            let (ok_status, ok_body) = get_index_job(app.clone(), 0).await;
            assert_eq!(
                ok_status,
                StatusCode::OK,
                "the service survives snapshot exhaustion"
            );
            assert_eq!(decode_job(&ok_body).job_id, 0);

            drop(svc);
        }
    }

    /// `http_admin_correlation` (A7): each new route (and `/health`) generates one `request_id`, returns
    /// it as `x-request-id`, and emits EXACTLY ONE `grax_server::access` event on both Ok and Err, with
    /// NO statement/params.
    #[tokio::test]
    async fn http_admin_correlation() {
        // Long enough that a single-label/single-property `/schema` enumeration response still
        // exceeds `MIN_RESPONSE_BYTES`. The floor reserves room for the largest valid `Committed`
        // metadata envelope, including S3a-c's future effective deadline, so a short identifier's
        // minimal schema response could otherwise fit instead of overflowing.
        const LABEL: &str = "CorrPersonMarker181ExtraPaddingToStayAboveTheResponseFloorForThisOverflowAssertionAndThenSomeMoreCharactersForAComfortableSafetyMargin";
        const PROP: &str = "corr_prop";

        support::install_capture();

        let path = tmp_path("admin-correlation");
        let _g = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        db.begin_shutdown();
        db.join().expect("join scheduler");
        let svc = ExecutionService::start(db.clone(), ServerConfig::default()).expect("start");
        let app = router(svc.clone(), 1_000_000);
        // A floor-cap router over the SAME service, used to FORCE a `ResponseBufferOverflow` error on the
        // read-only enumeration GETs (which take no request that could otherwise be made invalid).
        let app_tiny = router(svc.clone(), MIN_RESPONSE_BYTES);

        // Helper: send a request, return (status, x-request-id).
        async fn send_capture(
            app: axum::Router,
            method: &str,
            uri: &str,
            body: Body,
        ) -> (StatusCode, String) {
            let request = HttpRequest::builder()
                .header("host", "localhost")
                .method(method)
                .uri(uri)
                .header(header::CONTENT_TYPE, "application/json")
                .body(body)
                .expect("build request");
            let response = app.oneshot(request).await.expect("router responds");
            let status = response.status();
            let rid = response
                .headers()
                .get("x-request-id")
                .expect("every admin/health response carries x-request-id")
                .to_str()
                .expect("x-request-id is ASCII")
                .to_owned();
            (status, rid)
        }

        // Assert exactly one access event with `rid`, at `op`, carrying the expected status + code and NO
        // statement/param data. `want_code` is `None` for a success, `Some(name)` for a failure code.
        fn assert_one_access(
            rid: &str,
            op: &str,
            want_status: StatusCode,
            want_code: Option<&str>,
        ) {
            let events = support::snapshot();
            let matching: Vec<_> = events
                .iter()
                .filter(|e| {
                    e.target == support::TARGET_ACCESS && e.field("request_id") == Some(rid)
                })
                .collect();
            assert_eq!(
                matching.len(),
                1,
                "exactly one access event per request (op {op}, request_id {rid})"
            );
            let event = matching[0];
            assert_eq!(event.field("op"), Some(op), "op/path on the access event");
            // The status is recorded as the numeric HTTP status.
            assert_eq!(
                event.field("status"),
                Some(want_status.as_u16().to_string().as_str()),
                "status on the access event (op {op})"
            );
            // The failure `code` (an `Option<ErrorCode>` recorded via Debug): `None` on success, else the
            // code name appears in the `Some(..)` rendering.
            let code = event
                .field("code")
                .expect("the access event records a code field");
            match want_code {
                None => assert_eq!(code, "None", "a success has no error code (op {op})"),
                Some(name) => assert!(
                    code.contains(name),
                    "the failure code {name} appears on the access event (op {op}); got {code:?}"
                ),
            }
            // No statement text / params (ADR-038): neither the unique label marker nor the synthesized
            // DDL keywords ever appear on any field.
            support::assert_no_sentinel(&event.fields, LABEL);
            support::assert_no_sentinel(&event.fields, "CREATE INDEX");
            support::assert_no_sentinel(&event.fields, "DROP INDEX");
        }

        // POST /indexes (Ok) — a 202.
        let body = ddl_request_body(LABEL, PROP);
        let (status, rid) = send_capture(app.clone(), "POST", "/indexes", Body::from(body)).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_one_access(&rid, "POST /indexes", StatusCode::ACCEPTED, None);

        // POST /indexes (Err) — an invalid identifier is a 400; the access line still fires exactly once.
        let bad_body = ddl_request_body("Not An Ident", PROP);
        let (status, rid) =
            send_capture(app.clone(), "POST", "/indexes", Body::from(bad_body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_one_access(
            &rid,
            "POST /indexes",
            StatusCode::BAD_REQUEST,
            Some("InvalidArgument"),
        );

        // GET /indexes (Ok) — the index created above is present, so this lists it (200).
        let (status, rid) = send_capture(app.clone(), "GET", "/indexes", Body::empty()).await;
        assert_eq!(status, StatusCode::OK);
        assert_one_access(&rid, "GET /indexes", StatusCode::OK, None);

        // GET /indexes (Err) — a floor-cap router forces a ResponseBufferOverflow (500); one access event.
        let (status, rid) = send_capture(app_tiny.clone(), "GET", "/indexes", Body::empty()).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_one_access(
            &rid,
            "GET /indexes",
            StatusCode::INTERNAL_SERVER_ERROR,
            Some("ResponseBufferOverflow"),
        );

        // GET /schema (Ok) — 200.
        let (status, rid) = send_capture(app.clone(), "GET", "/schema", Body::empty()).await;
        assert_eq!(status, StatusCode::OK);
        assert_one_access(&rid, "GET /schema", StatusCode::OK, None);

        // GET /schema (Err) — a floor-cap router forces a ResponseBufferOverflow (500); one access event.
        let (status, rid) = send_capture(app_tiny.clone(), "GET", "/schema", Body::empty()).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_one_access(
            &rid,
            "GET /schema",
            StatusCode::INTERNAL_SERVER_ERROR,
            Some("ResponseBufferOverflow"),
        );

        // GET /index-jobs/{id} (Ok) — the create job is id 0 on this fresh db (nothing dropped yet).
        let (status, rid) = send_capture(app.clone(), "GET", "/index-jobs/0", Body::empty()).await;
        assert_eq!(status, StatusCode::OK);
        assert_one_access(&rid, "GET /index-jobs/{id}", StatusCode::OK, None);

        // GET /index-jobs/{id} (Err) — a malformed id still emits one access event.
        let (status, rid) = send_capture(
            app.clone(),
            "GET",
            "/index-jobs/not-a-number",
            Body::empty(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_one_access(
            &rid,
            "GET /index-jobs/{id}",
            StatusCode::BAD_REQUEST,
            Some("InvalidArgument"),
        );

        // DELETE /indexes (Ok) — a 202 dropping job (runs after the GET /indexes legs, which needed the
        // index present).
        let body = ddl_request_body(LABEL, PROP);
        let (status, rid) = send_capture(app.clone(), "DELETE", "/indexes", Body::from(body)).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_one_access(&rid, "DELETE /indexes", StatusCode::ACCEPTED, None);

        // DELETE /indexes (Err) — dropping an absent index is a 404; the access line still fires once.
        let miss_body = ddl_request_body(LABEL, "no_such_property");
        let (status, rid) =
            send_capture(app.clone(), "DELETE", "/indexes", Body::from(miss_body)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_one_access(
            &rid,
            "DELETE /indexes",
            StatusCode::NOT_FOUND,
            Some("IndexNotFound"),
        );

        // GET /health — the correlation retrofit.
        let (status, rid) = send_capture(app.clone(), "GET", "/health", Body::empty()).await;
        assert_eq!(status, StatusCode::OK);
        assert_one_access(&rid, "GET /health", StatusCode::OK, None);

        drop(svc);
    }

    /// `http_schema_indexes_and_job_status` (A4, A6, A3-reuse): the read-only enumeration endpoints,
    /// their ascending ordering + membership, and their persistence across a clean restart, plus a
    /// dropped index absent from `GET /indexes` while its terminal job persists via `GET /index-jobs`.
    #[tokio::test]
    async fn http_schema_indexes_and_job_status() {
        let path = tmp_path("schema-indexes-jobs");
        let _guard = TempPath(path.clone());

        // Capture the FULL pre-restart /schema, /indexes, and one job's status for exact post-restart
        // equality comparison.
        let (schema_before, list_before, job_before, person_name_job) = {
            let db =
                TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
            // A rich schema with TWO labels and TWO props so ordering is non-trivial:
            //   labels Person(0), Company(1); props name(0), age(1); reltype KNOWS(0).
            {
                let w = db.storage().begin_write().unwrap();
                let person = w.intern_label("Person").unwrap();
                let _company = w.intern_label("Company").unwrap();
                let name = w.intern_propkey("name").unwrap();
                let _age = w.intern_propkey("age").unwrap();
                let _knows = w.intern_reltype("KNOWS").unwrap();
                let mut m = PropMap::new();
                m.insert(name, Value::Str("Ada".to_owned()));
                w.create_node(vec![person], m).unwrap();
                w.commit().unwrap();
            }
            let svc = ExecutionService::start(db.clone(), ServerConfig::default())
                .expect("start service");
            let app = router(svc.clone(), 1_000_000);

            // Create THREE indexes with NON-diagonal (label, prop) pairs, in REVERSE of ascending order.
            // Ascending (label_id, prop_id): (Person,name)=(0,0), (Person,age)=(0,1), (Company,name)=(1,0).
            // A property-first sort would instead order (Company,name)=(1,0) before (Person,age)=(0,1).
            let mut person_name_job = 0u32;
            for (label, prop) in [("Company", "name"), ("Person", "age"), ("Person", "name")] {
                let (s, b) = post_indexes(app.clone(), label, prop).await;
                assert_eq!(s, StatusCode::ACCEPTED, "POST /indexes {label}({prop})");
                let (jid, ..) = decode_ddl(&b);
                poll_job_until(&app, &db, jid, WireIndexJobState::Online).await;
                if (label, prop) == ("Person", "name") {
                    person_name_job = jid;
                }
            }

            // GET /schema == exactly the interned names in ascending dictionary-id order.
            let (schema_status, schema_bytes) = get_admin(app.clone(), "/schema").await;
            assert_eq!(schema_status, StatusCode::OK);
            let schema = decode_schema(&schema_bytes);
            assert_eq!(
                schema.labels,
                vec!["Person", "Company"],
                "labels ascending id order"
            );
            assert_eq!(schema.relationship_types, vec!["KNOWS"]);
            assert_eq!(
                schema.property_keys,
                vec!["name", "age"],
                "props ascending id order"
            );

            // GET /indexes == the three descriptors in ascending (label_id, prop_id) order (this differs
            // from both insertion order AND a property-first sort).
            let (idx_status, idx_bytes) = get_admin(app.clone(), "/indexes").await;
            assert_eq!(idx_status, StatusCode::OK);
            let list = decode_list(&idx_bytes);
            let ordered: Vec<(&str, &str)> = list
                .indexes
                .iter()
                .map(|d| (d.label.as_str(), d.property.as_str()))
                .collect();
            assert_eq!(
                ordered,
                vec![("Person", "name"), ("Person", "age"), ("Company", "name")],
                "GET /indexes ascending (label_id, prop_id) order"
            );
            assert!(list
                .indexes
                .iter()
                .all(|d| d.state == WireIndexState::Online));

            // GET /index-jobs/{id} returns the create job; capture its full status.
            let (job_status, job_bytes) = get_index_job(app.clone(), person_name_job).await;
            assert_eq!(job_status, StatusCode::OK);
            let job = decode_job(&job_bytes);
            assert_eq!(job.state, WireIndexJobState::Online);

            // Correct teardown order: router + every clone/request handle FIRST, then svc, then db.
            drop(app);
            drop(svc);
            drop(db);

            (schema, list, job, person_name_job)
        };

        // Restart: reopen and rebuild the service; the FULL enumeration + job status persist IDENTICALLY.
        let db = TemporaryDatabase::create(&path, |path| Database::open(path)).expect("reopen db");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("restart service");
        let app = router(svc.clone(), 1_000_000);

        let (_, schema_bytes) = get_admin(app.clone(), "/schema").await;
        assert_eq!(
            decode_schema(&schema_bytes),
            schema_before,
            "the full /schema response is value-identical across restart"
        );

        let (_, idx_bytes) = get_admin(app.clone(), "/indexes").await;
        assert_eq!(
            decode_list(&idx_bytes),
            list_before,
            "the full ordered /indexes response is identical across restart"
        );

        let (_, job_bytes) = get_index_job(app.clone(), person_name_job).await;
        let job_after = decode_job(&job_bytes);
        assert_eq!(
            job_after, job_before,
            "the full job status (incl. state) is identical across restart"
        );
        assert_eq!(
            job_after.state,
            WireIndexJobState::Online,
            "the restarted job's state is asserted explicitly"
        );

        // A dropped index is ABSENT from GET /indexes while its terminal job persists via GET /index-jobs.
        let (drop_status, drop_bytes) = delete_indexes(app.clone(), "Company", "name").await;
        assert_eq!(drop_status, StatusCode::ACCEPTED);
        let (drop_job, ..) = decode_ddl(&drop_bytes);
        poll_job_until(&app, &db, drop_job, WireIndexJobState::Removed).await;

        // GET /indexes now lists only the two Person indexes (the dropped Company(name) is gone), still
        // in ascending order.
        let (_, idx_bytes) = get_admin(app.clone(), "/indexes").await;
        let list = decode_list(&idx_bytes);
        let ordered: Vec<(&str, &str)> = list
            .indexes
            .iter()
            .map(|d| (d.label.as_str(), d.property.as_str()))
            .collect();
        assert_eq!(
            ordered,
            vec![("Person", "name"), ("Person", "age")],
            "the dropped index is absent; the rest stay in ascending order"
        );

        // The dropped index's terminal cleanup job still shows via GET /index-jobs.
        let (drop_job_status, drop_job_bytes) = get_index_job(app.clone(), drop_job).await;
        assert_eq!(drop_job_status, StatusCode::OK);
        let dropped = decode_job(&drop_job_bytes);
        assert_eq!(dropped.kind, WireJobKind::Drop);
        assert_eq!(
            dropped.state,
            WireIndexJobState::Removed,
            "the terminal drop job persists in GET /index-jobs"
        );

        drop(svc);
    }

    #[tokio::test]
    async fn lifecycle_shutdown_states_and_join_order() {
        let path = tmp_path("lifecycle-shutdown-s4d");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");

        // Retain these in-process handles so later lifecycle checkpoints observe the same service.
        let app = router(svc.clone(), 1_000_000);
        let grpc_adapter = GrpcAdapter::new(svc.clone(), GrpcConfig::default());

        assert_health_state(
            &svc,
            &app,
            &grpc_adapter,
            ServiceState::Running,
            WireServiceState::Running,
            proto::ServiceState::Running,
        )
        .await;

        // Retain the handle (do not drain/drop it) while admission is still open: its live Reader
        // registration blocks D7 slot 6 (DrainReaders), keeping native state at Draining until it is
        // explicitly released below.
        let held_read = svc
            .execute_read("RETURN 1 AS n".into(), HashMap::new())
            .await
            .expect("read starts");

        // Several concurrent public callers race over the same service, released together from one
        // launch barrier, to prove the public facade shares one single-flight coordinator run.
        const SHUTDOWN_CALLER_COUNT: usize = 3;
        let launch = Arc::new(tokio::sync::Barrier::new(SHUTDOWN_CALLER_COUNT + 1));
        let mut shutdown_tasks = Vec::with_capacity(SHUTDOWN_CALLER_COUNT);
        for _ in 0..SHUTDOWN_CALLER_COUNT {
            let svc = svc.clone();
            let launch = Arc::clone(&launch);
            shutdown_tasks.push(tokio::spawn(async move {
                launch.wait().await;
                grax_server::shutdown(svc).await
            }));
        }
        launch.wait().await;

        poll_service_state_until(&svc, ServiceState::Draining).await;
        assert_health_state(
            &svc,
            &app,
            &grpc_adapter,
            ServiceState::Draining,
            WireServiceState::Draining,
            proto::ServiceState::Draining,
        )
        .await;

        // A valid read attempted during the held Draining window is rejected at the lifecycle admission
        // boundary, with no change to the public resource envelope. 22a-s23: probe only the two
        // MemoryOwners a read could actually touch (Query, OutputChannel), not the whole-service
        // `reserved_bytes()` total — the three concurrent shutdown callers launched above race this
        // check with the D7 ladder's own `StopScheduler` slot, which releases the scheduler's fixed
        // JobStaging budget independently of any read; reaching `Draining` above does not imply that
        // later slot has already run.
        let resources_before = (
            svc.governor().in_use_by(MemoryOwner::Query),
            svc.governor().in_use_by(MemoryOwner::OutputChannel),
            svc.read_queue_depth(),
            svc.active_reads(),
            svc.active_writes(),
        );
        let err = svc
            .execute_read("RETURN 1 AS n".into(), HashMap::new())
            .await
            .err()
            .expect("Draining service rejects a valid read");
        assert!(
            matches!(err, ServerReadError::AdmissionClosed),
            "expected AdmissionClosed, got {err:?}"
        );
        let resources_after = (
            svc.governor().in_use_by(MemoryOwner::Query),
            svc.governor().in_use_by(MemoryOwner::OutputChannel),
            svc.read_queue_depth(),
            svc.active_reads(),
            svc.active_writes(),
        );
        assert_eq!(
            resources_after, resources_before,
            "a lifecycle-rejected read must not change public resource probes"
        );

        // Release the Reader owner before joining shutdown -- joining first would deadlock, since slot 6
        // waits for this registration to drain.
        drop(held_read);

        let mut reports = Vec::with_capacity(SHUTDOWN_CALLER_COUNT);
        for (i, task) in shutdown_tasks.into_iter().enumerate() {
            let report: ShutdownReport = task
                .await
                .unwrap_or_else(|e| panic!("shutdown caller {i} task joins: {e}"))
                .unwrap_or_else(|e| panic!("shutdown caller {i} blocking task joins: {e}"));
            reports.push(report);
        }
        assert_eq!(reports.len(), SHUTDOWN_CALLER_COUNT);
        let report = reports[0].clone();
        for (i, other) in reports.iter().enumerate().skip(1) {
            assert_eq!(
                *other, report,
                "shutdown caller {i}'s report must equal caller 0's report"
            );
        }
        assert_eq!(report.status(), ShutdownStatus::Stopped);
        assert_eq!(
            report.failed_step(),
            None,
            "a clean shutdown report must not attribute a failed step"
        );
        let expected = [
            ShutdownStep::StopListeners,
            ShutdownStep::CloseAdmission,
            ShutdownStep::CancelWork,
            ShutdownStep::FinishCommits,
            ShutdownStep::StopScheduler,
            ShutdownStep::DrainReaders,
            ShutdownStep::JoinWriter,
            ShutdownStep::JoinLog,
            ShutdownStep::ReleaseBackend,
        ];
        assert_eq!(
            report.barrier_steps(),
            expected.as_slice(),
            "the public shutdown report must expose the exact D7 barrier order"
        );

        // A separate, independently scoped fixture: real HTTP and gRPC listeners started through the
        // public serve_http/serve_grpc entry points must join cleanly after public shutdown. This tail
        // fails closed on a denied bind like every other row.
        {
            let listener_path = tmp_path("lifecycle-shutdown-real-listeners");
            let _listener_guard = TempPath(listener_path.clone());
            let listener_db =
                TemporaryDatabase::create(&listener_path, |path| Database::create(path))
                    .expect("create db");
            let listener_svc =
                ExecutionService::start(listener_db.clone(), ServerConfig::default())
                    .expect("start service");
            let listener_app = router(listener_svc.clone(), 1_000_000);
            let listener_grpc_adapter =
                GrpcAdapter::new(listener_svc.clone(), GrpcConfig::default());

            let http_addr = probe_loopback_addr_required(
                "lifecycle_shutdown_states_and_join_order (real-listener tail, HTTP probe)",
            );
            let grpc_addr = probe_distinct_loopback_addr_required(
                "lifecycle_shutdown_states_and_join_order (real-listener tail, gRPC probe)",
                http_addr,
            );

            let http_cfg = HttpConfig {
                bind_addr: http_addr,
                ..HttpConfig::default()
            };
            let grpc_cfg = GrpcConfig {
                bind_addr: grpc_addr,
                ..GrpcConfig::default()
            };

            let http_svc = listener_svc.clone();
            let http_task = tokio::spawn(async move { serve_http(http_svc, http_cfg).await });
            let grpc_svc = listener_svc.clone();
            let grpc_task = tokio::spawn(async move { serve_grpc(grpc_svc, grpc_cfg).await });

            // Real HTTP readiness: a completed GET /health proves serve_http bound, subscribed to
            // StopListeners, and accepted a connection.
            let status_line = http_get_status_line_retrying(http_addr, "/health").await;
            assert!(
                status_line.contains("200"),
                "serve_http must serve a real GET /health before shutdown, got {status_line:?}"
            );

            // Real gRPC readiness: a raw HTTP/2 connection preface + empty SETTINGS frame, answered by
            // the server's own mandatory first SETTINGS frame, proves serve_grpc's accept loop ran.
            let frame_header = grpc_http2_settings_frame_header_retrying(grpc_addr).await;
            assert_eq!(
                frame_header[3], 0x4,
                "serve_grpc must answer the HTTP/2 handshake with a SETTINGS frame before shutdown"
            );

            let _listener_report: ShutdownReport = grax_server::shutdown(listener_svc.clone())
                .await
                .expect("blocking task joins");

            let http_result = http_task.await;
            let grpc_result = grpc_task.await;
            assert!(
            matches!(http_result, Ok(Ok(()))),
            "the HTTP listener task must join cleanly after public shutdown, got {http_result:?}"
        );
            assert!(
            matches!(grpc_result, Ok(Ok(()))),
            "the gRPC listener task must join cleanly after public shutdown, got {grpc_result:?}"
        );

            assert_health_state(
                &listener_svc,
                &listener_app,
                &listener_grpc_adapter,
                ServiceState::Stopped,
                WireServiceState::Stopped,
                proto::ServiceState::Stopped,
            )
            .await;
        }

        // A third, separately scoped fixture: a real gRPC listener's stop receiver is genuinely
        // dropped (tonic keeps its graceful-shutdown signal inline, unlike axum, which detaches it onto
        // a separate task), so the production
        // StopListeners action observes zero live receivers and the public shutdown report is Failed.
        {
            let failed_path = tmp_path("lifecycle-shutdown-listener-stop-failure");
            let _failed_guard = TempPath(failed_path.clone());
            let failed_db = TemporaryDatabase::create(&failed_path, |path| Database::create(path))
                .expect("create db");
            let failed_svc = ExecutionService::start(failed_db.clone(), ServerConfig::default())
                .expect("start service");
            // Retain in-process adapters from Running so terminal health stays observable after
            // listener admission closes.
            let failed_app = router(failed_svc.clone(), 1_000_000);
            let failed_grpc_adapter = GrpcAdapter::new(failed_svc.clone(), GrpcConfig::default());

            let failed_grpc_addr = probe_loopback_addr_required(
                "lifecycle_shutdown_states_and_join_order (listener-stop-failure tail, gRPC probe)",
            );
            let failed_grpc_cfg = GrpcConfig {
                bind_addr: failed_grpc_addr,
                ..GrpcConfig::default()
            };

            let failed_grpc_svc = failed_svc.clone();
            let failed_grpc_task =
                tokio::spawn(async move { serve_grpc(failed_grpc_svc, failed_grpc_cfg).await });

            // Real gRPC readiness: proves serve_grpc bound, subscribed to StopListeners, and entered
            // tonic's accept loop with its inline signal future pinned, before the task is aborted.
            let failed_frame_header =
                grpc_http2_settings_frame_header_retrying(failed_grpc_addr).await;
            assert_eq!(
                failed_frame_header[3], 0x4,
                "serve_grpc must answer the HTTP/2 handshake with a SETTINGS frame before abort"
            );

            // Abort and await the caller-owned task so tonic's serve_internal (and its pinned, inline
            // ListenerStopReceiver) is genuinely dropped -- not merely requested to stop -- before
            // shutdown runs.
            failed_grpc_task.abort();
            let _ = failed_grpc_task.await;

            let failed_report: ShutdownReport = grax_server::shutdown(failed_svc.clone())
                .await
                .expect("blocking task joins");
            assert_eq!(
                failed_report.status(),
                ShutdownStatus::Failed,
                "a vanished gRPC stop receiver must produce a terminal Failed report"
            );
            assert_eq!(
                failed_report.failed_step(),
                Some(ShutdownStep::StopListeners),
                "the first failure must be attributed to D7 StopListeners"
            );

            let second_failed_report: ShutdownReport = grax_server::shutdown(failed_svc.clone())
                .await
                .expect("blocking task joins");
            assert_eq!(
                second_failed_report, failed_report,
                "repeated public shutdown must return the identical terminal Failed report"
            );

            assert_health_state(
                &failed_svc,
                &failed_app,
                &failed_grpc_adapter,
                ServiceState::Failed,
                WireServiceState::Failed,
                proto::ServiceState::Failed,
            )
            .await;
        }
    }

    // ---- 20.3-S8.2: maintenance quiescence proof -----------------------------------------------

    /// The acquired-segment half: `ExecutionService::shutdown()` slot-5 (`StopScheduler`)
    /// runs `begin_shutdown()`+`join()` while a scheduler segment is currently acquired (holding the
    /// write gate, actively running). That segment commits exactly once (segment gate proves it is
    /// in flight), no continuation starts, and the shutdown report shows `Stopped` with
    /// `StopScheduler` completed.
    ///
    /// Uses the segment gate to hold segment #1 in flight while service shutdown is initiated.
    /// `maintenance_resume_server` (existing) proves the complementary reopen/resume half of A8.
    #[tokio::test]
    async fn shutdown_during_acquired_maintenance_segment_finishes_it_and_starts_no_next() {
        let path = tmp_path("s8-quiescence");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed_aged(&db, 600);
        let (person, age) = intern_person_age(&db);

        // Arm the segment gate: segment #1 will block mid-execution until released.
        db.storage().arm_segment_gate_for_test();
        let base_maint = db.write_gate_turns().maintenance;
        let base_segments = db.scheduler_segments_started();

        // Register the index build — wakes the scheduler, which acquires the write gate and blocks
        // inside segment #1 at the armed gate.
        db.create_index(person, age).expect("register build");

        // Wait until segment #1 is definitively in flight (blocked at the gate).
        assert!(
            wait_until(|| db.storage().segment_gate_arrivals_for_test() >= 1),
            "segment #1 must arrive at the gate"
        );

        // Start the service while segment #1 is in flight.
        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("service starts");

        // Initiate service shutdown on an OS thread with its own tokio runtime. The OS thread runs
        // the full D7 independently; slot-5 calls begin_shutdown() (ShutdownRequested) then blocks
        // in join() waiting for segment #1 to finish.
        let svc_for_thread = svc.clone();
        let shutdown_thread = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(grax_server::shutdown(svc_for_thread))
                .expect("shutdown report")
        });

        // Yield to the tokio reactor until begin_shutdown() has fired on the OS thread —
        // scheduler transitions to ShutdownRequested — before releasing the gate.
        // This proves shutdown was waiting for segment #1 to finish.
        loop {
            match db.scheduler_state() {
                grax::SchedulerState::ShutdownRequested | grax::SchedulerState::Stopped => break,
                _ => tokio::task::yield_now().await,
            }
        }

        // Release the segment gate: segment #1's commit proceeds and finishes.
        db.storage().release_segment_gate_for_test();

        let report = shutdown_thread
            .join()
            .expect("shutdown thread must not panic");

        assert_eq!(report.status(), ShutdownStatus::Stopped);
        assert!(
            report
                .barrier_steps()
                .contains(&ShutdownStep::StopScheduler),
            "StopScheduler barrier present"
        );
        // Exactly segment #1 committed; begin_shutdown() prevented any continuation.
        assert_eq!(
            db.write_gate_turns().maintenance,
            base_maint + 1,
            "only segment #1 committed; scheduler stopped after that"
        );
        // Precise "no subsequent segment starts" oracle (A8): `segments_started` advances at the top of
        // every segment attempt, BEFORE gate acquisition -- strictly stronger than the gate-turn count
        // above, which would not catch a second segment that started and was cancelled before committing.
        assert_eq!(
            db.scheduler_segments_started(),
            base_segments + 1,
            "no subsequent segment attempt started after shutdown was requested"
        );
        assert_eq!(db.scheduler_state(), grax::SchedulerState::Stopped);
    }

    // ---- 20.3-C3+C4: the exact commit test lives in `crates/grax-server/src/phase5_gate.rs` as
    // `shutdown_finishes_inflight_commit_but_cancels_precommit_work` (lib test, run with `--lib`). It
    // requires the crate-private `FaultPlan`-gated backend/`WriterHook` hooks to hold a write past
    // the storage commit point, which are inaccessible from this external integration-test crate; a
    // pure-public-API precommit-only variant cannot exercise both halves of the exact required proof
    // shape (one write before, one write after the commit point) in a single test. See that test's doc
    // comment for the full mechanism.

    // ---- 20.3-X11: cross-surface full-stack proof --------------------------------------------------

    /// Embedded, HTTP, and gRPC decode to the same logical outcomes/values/plans and
    /// independently expected error codes while sharing pointer-identical service/governor/backend.
    #[tokio::test]
    async fn cross_surface_embedded_http_grpc_full_stack() {
        use grax_wire::proto;

        let path = tmp_path("x11-full-stack");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);
        let baseline = db.storage().node_count().unwrap();

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        // Build active HTTP adapter; verify pointer identity; get the router from it.
        let http_adapter = HttpAdapter::new(svc.clone(), 1_000_000, 4 * 1024 * 1024);
        assert!(
            Arc::ptr_eq(&svc, http_adapter.execution_service()),
            "HTTP adapter pointer-identical service"
        );
        assert!(
            http_adapter
                .execution_service()
                .governor()
                .is_same(db.governor()),
            "HTTP governor pointer-identical"
        );
        let app = http_adapter.into_router();
        // Build active gRPC adapter; verify pointer identity.
        let grpc = grax_server::GrpcAdapter::new(svc.clone(), grax_server::GrpcConfig::default());
        assert!(
            Arc::ptr_eq(&svc, grpc.execution_service()),
            "gRPC adapter pointer-identical service"
        );
        assert!(
            grpc.execution_service().governor().is_same(db.governor()),
            "gRPC governor pointer-identical"
        );

        // Pointer identity alone does not prove one *budget*: hold a real reservation taken through
        // the embedded handle and require the server surface to account for it.
        const X11_HELD: usize = 64 * 1024;
        let budget_baseline = svc.reserved_bytes();
        let x11_held = db
            .governor()
            .try_reserve(MemoryOwner::Logging, X11_HELD)
            .expect("reserve on the shared governor");
        assert_eq!(
            svc.reserved_bytes(),
            budget_baseline + X11_HELD,
            "embedded-side reservation is visible on the server's shared budget"
        );
        drop(x11_held);
        assert_eq!(
            svc.reserved_bytes(),
            budget_baseline,
            "shared budget returns to baseline when the reservation drops"
        );

        // ---- B: Read parity — same columns, rows, and logical values across all 3 surfaces --
        // Covers a string scalar, a second (int) scalar, a recursive list value (`labels(n)`), and an
        // entity value (`n`) — decoded and compared across embedded, HTTP, and gRPC.

        let read_stmt = "MATCH (n:Person) RETURN n.name, n.age, labels(n), n ORDER BY n.name";

        // Embedded (raw Database facade)
        let embedded = db
            .session()
            .run(read_stmt, HashMap::new())
            .expect("embedded read");
        let embedded_names: Vec<String> = embedded
            .rows
            .iter()
            .map(|row| match &row[0] {
                grax::ResultCell::Value(grax_core::Value::Str(s)) => s.clone(),
                other => panic!("embedded: expected Str cell, got {other:?}"),
            })
            .collect();
        let embedded_ages: Vec<i64> = embedded
            .rows
            .iter()
            .map(|row| match &row[1] {
                grax::ResultCell::Value(grax_core::Value::Int(a)) => *a,
                other => panic!("embedded: expected Int cell, got {other:?}"),
            })
            .collect();
        let embedded_labels: Vec<Vec<String>> = embedded
            .rows
            .iter()
            .map(|row| match &row[2] {
                grax::ResultCell::Value(grax_core::Value::List(items)) => items
                    .iter()
                    .map(|v| match v {
                        grax_core::Value::Str(s) => s.clone(),
                        other => panic!("embedded: expected Str in labels(n) list, got {other:?}"),
                    })
                    .collect(),
                other => panic!("embedded: expected List cell for labels(n), got {other:?}"),
            })
            .collect();
        let embedded_node_ids: Vec<(DatabaseId, NodeId)> = embedded
            .rows
            .iter()
            .map(|row| match &row[3] {
                grax::ResultCell::Node(snap) => (snap.db, snap.id),
                other => panic!("embedded: expected Node cell, got {other:?}"),
            })
            .collect();

        // HTTP
        let http_req = wire_request(read_stmt, BTreeMap::new(), WireExecutionMode::Auto);
        let (http_status, http_bytes) = post_query(app.clone(), &http_req).await;
        assert_eq!(http_status, StatusCode::OK, "HTTP read 200");
        let (http_cols, http_rows) = match &decode_response(&http_bytes).body {
            grax_wire::WireResponseBody::Rows { columns, rows, .. } => {
                (columns.clone(), rows.clone())
            }
            other => panic!("HTTP read: expected Rows, got {other:?}"),
        };
        let http_names: Vec<String> = http_rows
            .iter()
            .map(|r| match &r[0] {
                grax_wire::WireCell::Str(s) => s.clone(),
                other => panic!("HTTP: expected Str cell, got {other:?}"),
            })
            .collect();
        let http_ages: Vec<i64> = http_rows
            .iter()
            .map(|r| match &r[1] {
                grax_wire::WireCell::Int(a) => *a,
                other => panic!("HTTP: expected Int cell, got {other:?}"),
            })
            .collect();
        let http_labels: Vec<Vec<String>> = http_rows
            .iter()
            .map(|r| match &r[2] {
                grax_wire::WireCell::List(items) => items
                    .iter()
                    .map(|c| match c {
                        grax_wire::WireCell::Str(s) => s.clone(),
                        other => panic!("HTTP: expected Str in labels(n) list, got {other:?}"),
                    })
                    .collect(),
                other => panic!("HTTP: expected List cell for labels(n), got {other:?}"),
            })
            .collect();
        let http_nodes: Vec<grax_wire::WireNode> = http_rows
            .iter()
            .map(|r| match &r[3] {
                grax_wire::WireCell::Node(n) => n.clone(),
                other => panic!("HTTP: expected Node cell, got {other:?}"),
            })
            .collect();

        // gRPC
        let grpc_req = grpc_run_request(read_stmt, proto::ExecutionMode::Auto);
        let grpc_out = support::grpc::call_message(grpc.clone(), "Run", &grpc_req).await;
        assert_eq!(
            grpc_out.status,
            tonic::Code::Ok,
            "gRPC read OK: {:?}",
            grpc_out.grpc_message
        );
        let (grpc_table, _) = grpc_run_table(&grpc_out);
        let grpc_names: Vec<String> = grpc_table
            .rows
            .iter()
            .map(|r| match &r[0] {
                grax_wire::WireCell::Str(s) => s.clone(),
                other => panic!("gRPC: expected Str cell, got {other:?}"),
            })
            .collect();
        let grpc_ages: Vec<i64> = grpc_table
            .rows
            .iter()
            .map(|r| match &r[1] {
                grax_wire::WireCell::Int(a) => *a,
                other => panic!("gRPC: expected Int cell, got {other:?}"),
            })
            .collect();
        let grpc_labels: Vec<Vec<String>> = grpc_table
            .rows
            .iter()
            .map(|r| match &r[2] {
                grax_wire::WireCell::List(items) => items
                    .iter()
                    .map(|c| match c {
                        grax_wire::WireCell::Str(s) => s.clone(),
                        other => panic!("gRPC: expected Str in labels(n) list, got {other:?}"),
                    })
                    .collect(),
                other => panic!("gRPC: expected List cell for labels(n), got {other:?}"),
            })
            .collect();
        let grpc_nodes: Vec<grax_wire::WireNode> = grpc_table
            .rows
            .iter()
            .map(|r| match &r[3] {
                grax_wire::WireCell::Node(n) => n.clone(),
                other => panic!("gRPC: expected Node cell, got {other:?}"),
            })
            .collect();

        // Parity checks
        assert_eq!(embedded.columns, http_cols, "embedded/HTTP columns");
        assert_eq!(
            embedded.columns, grpc_table.columns,
            "embedded/gRPC columns"
        );
        assert_eq!(embedded_names, http_names, "embedded/HTTP name values");
        assert_eq!(embedded_names, grpc_names, "embedded/gRPC name values");
        assert_eq!(embedded_names.len(), 3, "3 Person nodes");

        // Second scalar type (Int).
        assert_eq!(embedded_ages, http_ages, "embedded/HTTP age values");
        assert_eq!(embedded_ages, grpc_ages, "embedded/gRPC age values");
        assert_eq!(
            embedded_ages,
            vec![36, 41, 45],
            "ages match seeded values, ordered by name (Ada, Alan, Grace)"
        );

        // Recursive value (List<Str> from `labels(n)`).
        assert_eq!(
            embedded_labels, http_labels,
            "embedded/HTTP labels(n) values"
        );
        assert_eq!(
            embedded_labels, grpc_labels,
            "embedded/gRPC labels(n) values"
        );
        for labels in &embedded_labels {
            assert_eq!(labels, &["Person".to_owned()], "each node carries Person");
        }

        // Entity value (`n`): identity (db + id) parity across all three surfaces, plus full structural
        // (labels + properties) equality between the two wire surfaces.
        let http_node_ids: Vec<(DatabaseId, NodeId)> =
            http_nodes.iter().map(|n| (n.db, n.id)).collect();
        let grpc_node_ids: Vec<(DatabaseId, NodeId)> =
            grpc_nodes.iter().map(|n| (n.db, n.id)).collect();
        assert_eq!(
            embedded_node_ids, http_node_ids,
            "embedded/HTTP entity identity (db + id)"
        );
        assert_eq!(
            embedded_node_ids, grpc_node_ids,
            "embedded/gRPC entity identity (db + id)"
        );
        assert_eq!(
            http_nodes, grpc_nodes,
            "HTTP/gRPC entity structure (labels + properties) parity"
        );
        for node in &http_nodes {
            assert_eq!(node.labels, vec!["Person".to_owned()]);
            assert!(node.props.contains_key("name"), "node props include name");
            assert!(node.props.contains_key("age"), "node props include age");
        }

        // Embedded entity CONTENT parity: independently resolve each embedded node's raw label/propkey
        // ids to names via the public `grax_storage::Catalog` API (NOT the server's `convert_value`
        // wire-conversion function), so a conversion bug shared by both wire surfaces cannot also
        // corrupt this "expected" side.
        let catalog = db.storage().catalog().expect("open catalog");
        for (row, wire_node) in embedded.rows.iter().zip(http_nodes.iter()) {
            let snap = match &row[3] {
                grax::ResultCell::Node(snap) => snap,
                other => panic!("embedded: expected Node cell, got {other:?}"),
            };
            let mut resolved_labels: Vec<String> = snap
                .labels
                .iter()
                .map(|id| {
                    catalog
                        .label_name(*id)
                        .expect("label lookup")
                        .expect("label exists")
                })
                .collect();
            resolved_labels.sort();
            assert_eq!(
                resolved_labels,
                vec!["Person".to_owned()],
                "embedded node label independently resolves to Person"
            );
            assert_eq!(
                wire_node.labels, resolved_labels,
                "embedded/HTTP node labels (independently resolved)"
            );

            let mut resolved_props: BTreeMap<String, grax_core::Value> = BTreeMap::new();
            for (prop_id, value) in &snap.props {
                let name = catalog
                    .propkey_name(*prop_id)
                    .expect("propkey lookup")
                    .expect("propkey exists");
                resolved_props.insert(name, value.clone());
            }
            // Independently convert each resolved value to its `WireCell` equivalent by hand (not via
            // the server's `convert_value`), then compare the FULL map -- catches a shared wire-encoding
            // defect that corrupts, drops, or adds a spurious property while HTTP and gRPC still agree
            // with each other.
            let mut resolved_wire_props: BTreeMap<String, grax_wire::WireCell> = BTreeMap::new();
            for (name, value) in &resolved_props {
                let cell = match value {
                    grax_core::Value::Str(s) => grax_wire::WireCell::Str(s.clone()),
                    grax_core::Value::Int(i) => grax_wire::WireCell::Int(*i),
                    other => {
                        panic!("embedded: unexpected property value type for `{name}`: {other:?}")
                    }
                };
                resolved_wire_props.insert(name.clone(), cell);
            }
            assert_eq!(
            wire_node.props, resolved_wire_props,
            "embedded/HTTP node properties (independently resolved, full map -- no missing/extra/corrupted property)"
        );
        }
        drop(catalog); // release the read snapshot before further writes/reopen below

        // ---- C: EXPLAIN and PROFILE parity — same normalized plan documents ----------------

        let explain_stmt = "EXPLAIN MATCH (n:Person) RETURN n.name";
        let (_, http_explain_bytes) = post_query(
            app.clone(),
            &wire_request(explain_stmt, BTreeMap::new(), WireExecutionMode::Auto),
        )
        .await;
        let mut http_explain = http_plan(&http_explain_bytes);
        normalize_plan_timing(&mut http_explain);

        let grpc_explain_out = support::grpc::call_message(
            grpc.clone(),
            "Run",
            &grpc_run_request(explain_stmt, proto::ExecutionMode::Auto),
        )
        .await;
        assert_eq!(grpc_explain_out.status, tonic::Code::Ok, "gRPC EXPLAIN OK");
        let mut grpc_explain = grpc_run_plan(&grpc_explain_out);
        normalize_plan_timing(&mut grpc_explain);

        assert_eq!(
            http_explain, grpc_explain,
            "HTTP/gRPC EXPLAIN plans equal (normalized)"
        );
        assert!(!http_explain.segments.is_empty(), "EXPLAIN plan non-empty");

        let profile_stmt = "PROFILE MATCH (n:Person) RETURN n.name";
        let (_, http_profile_bytes) = post_query(
            app.clone(),
            &wire_request(profile_stmt, BTreeMap::new(), WireExecutionMode::Auto),
        )
        .await;
        let mut http_profile = http_plan(&http_profile_bytes);
        normalize_plan_timing(&mut http_profile);

        let grpc_profile_out = support::grpc::call_message(
            grpc.clone(),
            "Run",
            &grpc_run_request(profile_stmt, proto::ExecutionMode::Auto),
        )
        .await;
        assert_eq!(grpc_profile_out.status, tonic::Code::Ok, "gRPC PROFILE OK");
        let mut grpc_profile = grpc_run_plan(&grpc_profile_out);
        normalize_plan_timing(&mut grpc_profile);

        assert_eq!(
            http_profile, grpc_profile,
            "HTTP/gRPC PROFILE plans equal (normalized)"
        );
        // Verify the plans are genuinely profiled (have profile data, not just equal EXPLAIN docs).
        assert!(
            http_profile.segments.iter().all(wire_plan_tree_is_profiled),
            "HTTP PROFILE segments must all have profile data"
        );
        assert!(
            grpc_profile.segments.iter().all(wire_plan_tree_is_profiled),
            "gRPC PROFILE segments must all have profile data"
        );

        // ---- D: DDL parity — all three surfaces return Ddl outcomes ---------------------

        // Embedded DDL (raw Database facade — CREATE INDEX via dedicated API)
        let (label_id, prop_id) = intern_person_age(&db); // reuse existing helper
        let embedded_ddl_job = db
            .create_index(label_id, prop_id)
            .expect("embedded DDL: create index job");
        // The job was registered — verify the scheduler is still Running (not stopped mid-test).
        assert_eq!(
            db.scheduler_state(),
            grax::SchedulerState::Running,
            "scheduler Running after embedded DDL registration"
        );
        let _ = embedded_ddl_job; // job exists; scheduler will process it after shutdown

        // HTTP DDL
        let (http_ddl_status, http_ddl_bytes) = post_query(
            app.clone(),
            &wire_request(
                "CREATE INDEX ON :X11HTTPDL(prop)",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            ),
        )
        .await;
        assert_eq!(http_ddl_status, StatusCode::OK, "HTTP DDL 200");
        assert!(
            matches!(
                decode_response(&http_ddl_bytes).body,
                grax_wire::WireResponseBody::Ddl { .. }
            ),
            "HTTP DDL Ddl body"
        );

        // gRPC DDL
        let grpc_ddl_out = support::grpc::call_message(
            grpc.clone(),
            "Run",
            &grpc_run_request(
                "CREATE INDEX ON :X11GRPCDL(prop)",
                proto::ExecutionMode::Auto,
            ),
        )
        .await;
        assert_eq!(
            grpc_ddl_out.status,
            tonic::Code::Ok,
            "gRPC DDL OK: {:?}",
            grpc_ddl_out.grpc_message
        );
        let _ = grpc_run_ddl(&grpc_ddl_out); // panics if not DdlResult

        // ---- E: Write parity — all three surfaces produce Write outcomes ---------------

        // Embedded write (raw Database facade auto-commit)
        let embedded_write = db
            .session()
            .run("CREATE (:X11Embedded {src: 'embedded'})", HashMap::new())
            .expect("embedded write succeeds");
        assert_eq!(
            embedded_write.columns.len(),
            0,
            "embedded write returns empty result"
        );

        // HTTP write
        let (http_write_status, http_write_bytes) = post_query(
            app.clone(),
            &wire_request(
                "CREATE (:X11HTTP {src: 'http'})",
                BTreeMap::new(),
                WireExecutionMode::Auto,
            ),
        )
        .await;
        assert_eq!(http_write_status, StatusCode::OK, "HTTP write 200");
        assert!(
            matches!(
                decode_response(&http_write_bytes).body,
                grax_wire::WireResponseBody::Write { .. }
            ),
            "HTTP Write body"
        );

        // gRPC write — decode and verify WriteResult body
        let grpc_write_out = support::grpc::call_message(
            grpc.clone(),
            "Run",
            &grpc_run_request(
                "CREATE (:X11GRPC {src: 'grpc'})",
                proto::ExecutionMode::Auto,
            ),
        )
        .await;
        assert_eq!(
            grpc_write_out.status,
            tonic::Code::Ok,
            "gRPC write OK: {:?}",
            grpc_write_out.grpc_message
        );
        let grpc_write_batches = grpc_write_out.decode_all::<proto::RowBatch>();
        assert!(
            grpc_write_batches
                .iter()
                .any(|b| matches!(b.body, Some(proto::row_batch::Body::WriteResult(_)))),
            "gRPC write must include WriteResult batch"
        );

        // ---- F: Error-code parity — same invalid syntax -----------------------------------

        let bad_stmt = "NOT VALID SYNTAX !!!";
        let (http_err_status, http_err_bytes) = post_query(
            app.clone(),
            &wire_request(bad_stmt, BTreeMap::new(), WireExecutionMode::Auto),
        )
        .await;
        assert_ne!(http_err_status, StatusCode::OK, "bad syntax: not 200");
        assert_eq!(
            decode_error(&http_err_bytes).code,
            grax_wire::WireErrorCode::SyntaxError,
            "HTTP syntax error"
        );

        let grpc_err_out = support::grpc::call_message(
            grpc.clone(),
            "Run",
            &grpc_run_request(bad_stmt, proto::ExecutionMode::Auto),
        )
        .await;
        assert_eq!(
            grpc_err_out.status,
            tonic::Code::InvalidArgument,
            "gRPC syntax → InvalidArgument"
        );
        // Decode gRPC ErrorDetail and verify the exact wire error code matches HTTP.
        let grpc_err_detail_bytes = grpc_err_out
            .details
            .as_ref()
            .expect("gRPC error response must carry ErrorDetail bytes");
        let grpc_err_detail =
            <proto::ErrorDetail as prost::Message>::decode(grpc_err_detail_bytes.clone())
                .expect("decode ErrorDetail");
        let grpc_wire_code = proto::proto_error_code_to_wire(
            proto::ErrorCode::try_from(grpc_err_detail.code).expect("known error code"),
        )
        .expect("lossless code");
        assert_eq!(
            grpc_wire_code,
            grax_wire::WireErrorCode::SyntaxError,
            "gRPC/HTTP wire error code parity"
        );

        // ---- G: Health — Running across all three surfaces --------------------------------

        assert_health_state(
            &svc,
            &app,
            &grpc,
            ServiceState::Running,
            WireServiceState::Running,
            proto::ServiceState::Running,
        )
        .await;

        // ---- H: Shutdown — nine-slot D7 barrier order, Stopped on all surfaces ----------

        let report = grax_server::shutdown(svc.clone())
            .await
            .expect("shutdown report");
        assert_eq!(report.status(), ShutdownStatus::Stopped, "shutdown Stopped");
        assert_eq!(report.failed_step(), None, "no failed shutdown step");
        assert_eq!(
            report.barrier_steps(),
            [
                ShutdownStep::StopListeners,
                ShutdownStep::CloseAdmission,
                ShutdownStep::CancelWork,
                ShutdownStep::FinishCommits,
                ShutdownStep::StopScheduler,
                ShutdownStep::DrainReaders,
                ShutdownStep::JoinWriter,
                ShutdownStep::JoinLog,
                ShutdownStep::ReleaseBackend
            ]
            .as_slice(),
            "nine-slot D7 barrier order"
        );
        assert_health_state(
            &svc,
            &app,
            &grpc,
            ServiceState::Stopped,
            WireServiceState::Stopped,
            proto::ServiceState::Stopped,
        )
        .await;

        // Health reporting `Stopped` is a claim; admission closure is the behavioural proof.
        let post_shutdown_read = svc
            .execute_read(
                "MATCH (p:Person) RETURN p.name AS name".into(),
                HashMap::new(),
            )
            .await;
        assert!(
            matches!(post_shutdown_read, Err(ServerReadError::AdmissionClosed)),
            "post-shutdown read must be rejected by closed admission"
        );

        // ---- I: Reopen — each committed write individually present ----------------------

        drop(svc);
        drop(db);

        let db2 = TemporaryDatabase::create(&path, |path| Database::open(path)).expect("reopen");
        assert_eq!(
            db2.storage().node_count().unwrap(),
            baseline + 3,
            "3 writes durable"
        );
        for label in ["X11Embedded", "X11HTTP", "X11GRPC"] {
            let stmt = format!("MATCH (n:{label}) RETURN n");
            let r = db2
                .session()
                .run(&stmt, HashMap::new())
                .expect("reopen read");
            assert_eq!(r.rows.len(), 1, "{label} present after reopen");
        }
    }

    // ---- 22b: the live cross-surface singleton topology witness -----------------------------------

    /// Phase 5 Slice 22b: with embedded, HTTP, and gRPC surfaces REALLY, SIMULTANEOUSLY live (two
    /// independently spawned `serve_http`/`serve_grpc` listener tasks, probed live over real sockets —
    /// not sequential reconstruction, which could hide duplicate ownership), proves the single
    /// service/writer/scheduler/governor topology `ExecutionService::start` guarantees: one active
    /// service, the same service `Arc` at both transports, one transport writer lane sharing the
    /// database's one `WriteGate` with embedded and scheduler writes, one facade-owned scheduler, one
    /// database-owned governor by pointer identity, and a typed `AlreadyServing` rejection of a second
    /// start while still live. `cross_surface_embedded_http_grpc_full_stack` (in-process adapters only)
    /// and `embedded_server_and_scheduler_share_one_write_gate` (no live transports) each cover part of
    /// this; neither is a substitute for this simultaneous, real-listener witness.
    #[tokio::test]
    async fn one_service_writer_scheduler_and_governor_across_live_surfaces() {
        use grax_wire::proto;

        let path = tmp_path("22b-live-singleton");
        let _guard = TempPath(path.clone());
        let db =
            TemporaryDatabase::create(&path, |path| Database::create(path)).expect("create db");
        seed(&db);

        let svc =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        assert!(db.is_serving(), "the claim is held once the service starts");

        // ---- Real, simultaneously live HTTP + gRPC listeners (not in-process adapters) --------------
        let http_addr = probe_loopback_addr_required(
            "one_service_writer_scheduler_and_governor_across_live_surfaces (HTTP probe)",
        );
        let grpc_addr = probe_distinct_loopback_addr_required(
            "one_service_writer_scheduler_and_governor_across_live_surfaces (gRPC probe)",
            http_addr,
        );
        let http_cfg = HttpConfig {
            bind_addr: http_addr,
            ..HttpConfig::default()
        };
        let grpc_cfg = GrpcConfig {
            bind_addr: grpc_addr,
            ..GrpcConfig::default()
        };
        let http_svc = svc.clone();
        let http_task = tokio::spawn(async move { serve_http(http_svc, http_cfg).await });
        let grpc_svc = svc.clone();
        let grpc_task = tokio::spawn(async move { serve_grpc(grpc_svc, grpc_cfg).await });

        // Prove REAL simultaneous liveness FIRST, before any write: both listeners answer a real-socket
        // probe while neither has been torn down.
        let status_line = http_get_status_line_retrying(http_addr, "/health").await;
        assert!(
            status_line.contains("200"),
            "serve_http must serve a real GET /health while gRPC is also live, got {status_line:?}"
        );
        let frame_header = grpc_http2_settings_frame_header_retrying(grpc_addr).await;
        assert_eq!(
            frame_header[3], 0x4,
            "serve_grpc must answer the HTTP/2 handshake while HTTP is also live"
        );

        // ---- Identity proofs: one service, one governor, one scheduler ------------------------------
        let http_adapter = HttpAdapter::new(svc.clone(), 1_000_000, 4 * 1024 * 1024);
        let grpc_adapter = grax_server::GrpcAdapter::new(svc.clone(), GrpcConfig::default());
        assert!(
            Arc::ptr_eq(&svc, http_adapter.execution_service()),
            "the HTTP adapter over the SAME live-listener service is pointer-identical"
        );
        assert!(
            Arc::ptr_eq(&svc, grpc_adapter.execution_service()),
            "the gRPC adapter over the SAME live-listener service is pointer-identical"
        );
        assert!(
            svc.governor().is_same(db.governor()),
            "the service shares the database's one governor"
        );
        assert!(
            http_adapter
                .execution_service()
                .governor()
                .is_same(db.governor()),
            "the HTTP surface shares the same one governor"
        );
        assert!(
            grpc_adapter
                .execution_service()
                .governor()
                .is_same(db.governor()),
            "the gRPC surface shares the same one governor"
        );
        let scheduler_id = svc.scheduler_id();
        assert_ne!(
            scheduler_id, 0,
            "the facade-owned scheduler has a real, non-degenerate identity"
        );

        let budget_baseline = svc.reserved_bytes();

        // ---- WriteGate identity across EVERY surface (embedded, HTTP, gRPC, scheduler maintenance) --
        let before = db.write_gate_turns();
        {
            let mut w = db.begin_write().expect("embedded write txn");
            w.run("CREATE (:X22bEmbedded)", HashMap::new())
                .expect("embedded CREATE runs");
            w.commit().expect("embedded commit");
        }
        assert_eq!(
            db.write_gate_turns().foreground,
            before.foreground + 1,
            "an embedded write is exactly one Foreground grant on the one gate"
        );

        let before = db.write_gate_turns();
        let http_write_req = wire_request(
            "CREATE (:X22bHttp)",
            BTreeMap::new(),
            WireExecutionMode::Auto,
        );
        let (http_status, http_response) =
            http_post_query_retrying(http_addr, &http_write_req).await;
        assert!(
            http_status.contains("200"),
            "the real-socket HTTP write must succeed while gRPC is also live, got {http_status:?}"
        );
        match http_response.body {
            WireResponseBody::Write { stats, .. } => {
                assert_eq!(
                    stats.rows_returned, 1,
                    "the HTTP write commits exactly one row"
                )
            }
            other => panic!("expected a Write body from the HTTP transport, got {other:?}"),
        }
        assert_eq!(
            db.write_gate_turns().foreground,
            before.foreground + 1,
            "a real-socket HTTP transport write is exactly one Foreground grant on the one gate"
        );

        let before = db.write_gate_turns();
        let grpc_write_req = grpc_run_request("CREATE (:X22bGrpc)", proto::ExecutionMode::Auto);
        let grpc_out =
            support::grpc::call_message(grpc_adapter.clone(), "Run", &grpc_write_req).await;
        assert_eq!(
            grpc_out.status,
            tonic::Code::Ok,
            "the gRPC write over the live-listener's own service must succeed: {:?}",
            grpc_out.grpc_message
        );
        assert_eq!(
            db.write_gate_turns().foreground,
            before.foreground + 1,
            "a gRPC transport write (over the same service the live listener holds) is exactly one \
             Foreground grant on the one gate"
        );

        let pre_ddl = db.write_gate_turns();
        let ddl = svc
            .execute_query(
                QueryMode::Auto,
                "CREATE INDEX ON :X22bEmbedded(name)".into(),
                HashMap::new(),
                None,
                &mut None,
            )
            .await
            .expect("CREATE INDEX registers");
        match ddl {
            QueryOutcome::Write(StatementOutcome::Ddl { state, .. }) => assert_eq!(
                state,
                grax_core::IndexJobState::Building,
                "CREATE INDEX registers a Building job"
            ),
            QueryOutcome::Write(other) => panic!("expected a Ddl outcome, got {other:?}"),
            QueryOutcome::Read(_) => panic!("CREATE INDEX must not route to the read path"),
        }
        assert_eq!(
            db.write_gate_turns().foreground,
            pre_ddl.foreground + 1,
            "the DDL registration is exactly one Foreground grant on the one gate"
        );
        let ddl_wake = db.post_commit_wake_count();
        db.wake();
        assert!(
            wait_until(|| db.write_gate_turns().maintenance > pre_ddl.maintenance),
            "the scheduler's maintenance segments acquire the SAME one gate while both transports \
             remain live"
        );
        // The scheduler stages a batch of due jobs and a segment's node ids while it works, so the
        // budget is read only once a complete scan begun after the DDL's wake found nothing left.
        assert!(
            wait_until(|| db.scheduler_completed_post_commit_wake() >= ddl_wake),
            "the scheduler completes a scan that begins after the DDL's wake"
        );

        let t = db.write_gate_turns();
        assert!(
            t.foreground > 0 && t.maintenance > 0,
            "both foreground (embedded/HTTP/gRPC/DDL) and maintenance grants flow through the one \
             gate: {t:?}"
        );
        assert_eq!(
            t.total,
            t.foreground + t.maintenance,
            "total equals foreground + maintenance: a single self-consistent gate counter"
        );

        // The scheduler's identity never shifted under load from any surface.
        assert_eq!(
            svc.scheduler_id(),
            scheduler_id,
            "the one facade-owned scheduler's identity is stable across every surface's writes"
        );

        // Every reservation from the write/DDL sequence above has released.
        assert_eq!(
            svc.reserved_bytes(),
            budget_baseline,
            "the shared budget returns to baseline once the write/DDL sequence completes"
        );

        // ---- AlreadyServing: a second start is rejected while BOTH transports remain live -----------
        let second = ExecutionService::start(db.clone(), ServerConfig::default());
        assert!(
            second.is_err(),
            "the single serving claim is held while both transports are live"
        );
        assert_eq!(
            second.err().map(|e| e.code()),
            Some(ErrorCode::AlreadyServing),
            "a second start while live must be the typed AlreadyServing rejection, never duplicate \
             ownership"
        );

        // ---- Clean shutdown/join: both real listeners stop, the claim releases, a fresh start works --
        let _report: ShutdownReport = grax_server::shutdown(svc.clone())
            .await
            .expect("blocking shutdown task joins");
        let http_result = http_task.await;
        let grpc_result = grpc_task.await;
        assert!(
            matches!(http_result, Ok(Ok(()))),
            "the HTTP listener task must join cleanly after shutdown, got {http_result:?}"
        );
        assert!(
            matches!(grpc_result, Ok(Ok(()))),
            "the gRPC listener task must join cleanly after shutdown, got {grpc_result:?}"
        );
        assert!(
            !db.is_serving(),
            "the claim must release once both listener tasks and the service are gone"
        );
        // 22b: `shutdown()` runs the full D7 ladder, including StopScheduler, which permanently stops
        // THIS handle's scheduler (`Error::SchedulerStopped`'s own documented contract) -- unlike
        // 22a-s22's partial task-abort teardown, which never fully stops the scheduler. A fresh
        // `Database::open` handle (not a clone of the stopped one) is required to serve again; this
        // proves the claim/writer/scheduler shares genuinely released, not that the SAME handle can be
        // reused (a stricter, documented, unrelated restriction). Every remaining storage handle/clone
        // must drop first: while `db`/`svc`/both adapters still hold live storage clones, Grax's
        // process-local path registry (`grax-storage/src/lock.rs`) rejects the reopen with a typed
        // `DatabaseBusy` before the backend is touched at all. The engine's own lock on the store would
        // refuse the second open too, but the registry answers first, so it is never reached here.
        drop(http_adapter);
        drop(grpc_adapter);
        drop(svc);
        drop(db);
        let reopened = TemporaryDatabase::create(&path, |path| Database::open(path))
            .expect("reopen for the post-shutdown restart proof");
        let fresh = ExecutionService::start(reopened.clone(), ServerConfig::default())
            .expect("a fresh handle starts once every share of the prior claim is gone");
        drop(fresh);
    }

    #[tokio::test]
    async fn phase6b_slice4c_http_grpc_plans_failures_and_health_share_the_matrix() {
        use prost::Message as _;

        fn unwind_args(plan: &WirePlanDocument) -> Vec<WirePlanArg> {
            fn find(nodes: &[WirePlanNode]) -> Option<&WirePlanNode> {
                nodes.iter().find_map(|node| {
                    (node.name == "ApplyUnwind")
                        .then_some(node)
                        .or_else(|| find(&node.children))
                })
            }
            find(&plan.segments)
                .expect("ApplyUnwind plan node")
                .args
                .clone()
        }

        let path = tmp_path("p6b-s4c-transport-parity");
        let _guard = TempPath(path.clone());
        let db = TemporaryDatabase::create(&path, |path| Database::create(path))
            .expect("create database");
        seed(&db);
        let service =
            ExecutionService::start(db.clone(), ServerConfig::default()).expect("start service");
        let http = HttpAdapter::new(service.clone(), 1_000_000, 4 * 1024 * 1024).into_router();
        let grpc = GrpcAdapter::new(service.clone(), GrpcConfig::default());

        let wire_value = WireCell::List(vec![WireCell::Str("private_value".to_owned())]);
        let http_request = |statement: &str| {
            wire_request(
                statement,
                BTreeMap::from([("private_rows".to_owned(), wire_value.clone())]),
                WireExecutionMode::Auto,
            )
        };
        let grpc_request = |statement: &str| proto::RunRequest {
            format_version: WIRE_VERSION.0,
            statement: statement.to_owned(),
            parameters: vec![proto::Parameter {
                name: "private_rows".to_owned(),
                value: Some(proto::wire_cell_to_value(&wire_value)),
            }],
            mode: proto::ExecutionMode::Auto as i32,
            query_handle: next_proto_query_handle(),
            ..Default::default()
        };

        let successful_body = "MATCH (a:Person) WITH a UNWIND $private_rows AS item CREATE (x:Ghost {ok: item})-[:KNOWS]->(y:Ghost {also_ok: item})";
        let statements = [
            format!("EXPLAIN {successful_body}"),
            format!("PROFILE {successful_body}"),
        ];
        let mut observed_args = Vec::new();
        for statement in &statements {
            let (status, bytes) = post_query(http.clone(), &http_request(statement)).await;
            assert_eq!(status, StatusCode::OK);
            let mut http_plan = http_plan(&bytes);
            normalize_plan_timing(&mut http_plan);

            let grpc_out =
                support::grpc::call_message(grpc.clone(), "Run", &grpc_request(statement)).await;
            let mut grpc_plan = grpc_run_plan(&grpc_out);
            normalize_plan_timing(&mut grpc_plan);
            let http_args = unwind_args(&http_plan);
            let grpc_args = unwind_args(&grpc_plan);
            assert_eq!(http_args, grpc_args, "HTTP/gRPC unwind annotations");

            let rendered = format!("{http_plan:?}");
            assert!(rendered.contains("ApplyUnwind"));
            assert!(!rendered.contains("private_rows"));
            assert!(!rendered.contains("private_value"));
            observed_args.push(http_args);
        }

        let failing = "PROFILE MATCH (a:Person) WITH a UNWIND $private_rows AS item CREATE (x:Ghost {ok: item})-[:KNOWS]->(y:Ghost {bad: a})";
        let (http_status, http_bytes) = post_query(http.clone(), &http_request(failing)).await;
        assert_ne!(http_status, StatusCode::OK);
        let http_error = decode_error(&http_bytes);
        assert_eq!(http_error.code, WireErrorCode::TypeError);
        let mut http_partial = http_error
            .partial_plan
            .expect("HTTP failure retains partial PROFILE");
        normalize_plan_timing(&mut http_partial);
        assert!(!format!("{http_partial:?}").contains("private_value"));
        observed_args.push(unwind_args(&http_partial));

        let grpc_out =
            support::grpc::call_message(grpc.clone(), "Run", &grpc_request(failing)).await;
        assert_ne!(grpc_out.status, tonic::Code::Ok);
        let detail = proto::ErrorDetail::decode(
            grpc_out
                .details
                .expect("gRPC failure carries structured details"),
        )
        .expect("decode ErrorDetail");
        let mut grpc_partial = proto::plan_document_to_wire(
            detail
                .partial_plan
                .as_ref()
                .expect("gRPC failure retains partial PROFILE"),
        )
        .expect("decode partial plan");
        normalize_plan_timing(&mut grpc_partial);
        let rendered = format!("{grpc_partial:?}");
        assert!(rendered.contains("ApplyUnwind"));
        assert!(!rendered.contains("private_rows"));
        assert!(!rendered.contains("private_value"));
        observed_args.push(unwind_args(&grpc_partial));
        assert!(
            observed_args.windows(2).all(|pair| pair[0] == pair[1]),
            "EXPLAIN, completed PROFILE, and partial PROFILE must retain identical ordered unwind args"
        );
        assert_eq!(
            observed_args[0]
                .iter()
                .map(|arg| arg.name.as_str())
                .collect::<Vec<_>>(),
            [
                "slot",
                "source_shape",
                "capability_refs",
                "max_rows",
                "max_unwind_list_len",
                "byte_policy_ref",
                "work_policy_ref",
            ]
        );

        let (health_status, health_bytes) = get_health(http).await;
        assert_eq!(health_status, StatusCode::OK);
        let http_health: WireHealthResponse =
            from_json(std::str::from_utf8(&health_bytes).expect("health UTF-8"))
                .expect("decode HTTP health");
        let grpc_health_out = support::grpc::call_message(
            grpc,
            "Health",
            &proto::AdminRequest {
                format_version: WIRE_VERSION.0,
            },
        )
        .await;
        let grpc_health =
            proto::proto_health_to_wire(&grpc_health_out.decode_one::<proto::HealthResponse>())
                .expect("decode gRPC health");
        assert_eq!(http_health.capabilities, expected_live_capabilities());
        assert_eq!(grpc_health.capabilities, http_health.capabilities);

        let matrix = grax_query::production_capability_matrix().expect("valid query matrix");
        for matrix_entry in matrix.entries() {
            let advertised = http_health
                .capabilities
                .entries()
                .iter()
                .find(|entry| entry.id.as_str() == matrix_entry.id().as_str())
                .expect("query-owned matrix row is advertised");
            assert_eq!(
                advertised.metadata.reserved(),
                matrix_entry.metadata().entries()
            );
            assert_eq!(
                advertised
                    .metadata
                    .reserved()
                    .get("status")
                    .map(String::as_str),
                Some("supported"),
                "status comes from the query-owned matrix row"
            );
        }
        let matrix_entry_with = |key: &str| {
            matrix
                .entries()
                .iter()
                .find(|entry| entry.metadata().entries().contains_key(key))
                .expect("matrix role")
        };
        let subset = matrix_entry_with("source_shapes").id().as_str();
        let limits = matrix_entry_with("max_rows");
        let plan_shape = matrix_entry_with("operator").id().as_str();
        let expected_refs = format!("{subset},{},{plan_shape}", limits.id().as_str());
        assert_eq!(
            observed_args[0]
                .iter()
                .map(|arg| (arg.name.as_str(), arg.value.as_str()))
                .collect::<Vec<_>>(),
            [
                ("slot", "Slot(1)"),
                ("source_shape", "parameter"),
                ("capability_refs", expected_refs.as_str()),
                (
                    "max_rows",
                    limits
                        .metadata()
                        .entries()
                        .get("max_rows")
                        .map(String::as_str)
                        .expect("matrix row bound"),
                ),
                (
                    "max_unwind_list_len",
                    limits
                        .metadata()
                        .entries()
                        .get("max_unwind_list_len")
                        .map(String::as_str)
                        .expect("matrix list bound"),
                ),
                ("byte_policy_ref", limits.id().as_str()),
                ("work_policy_ref", limits.id().as_str()),
            ]
        );
        let advertised_ids = http_health
            .capabilities
            .entries()
            .iter()
            .map(|entry| entry.id.as_str())
            .collect::<BTreeSet<_>>();
        for arg in &observed_args[0] {
            if arg.name == "capability_refs" {
                for id in arg.value.split(',') {
                    assert!(
                        advertised_ids.contains(id),
                        "unresolved plan reference {id}"
                    );
                }
            } else if matches!(arg.name.as_str(), "byte_policy_ref" | "work_policy_ref") {
                assert!(
                    advertised_ids.contains(arg.value.as_str()),
                    "unresolved policy reference {}",
                    arg.value
                );
            }
        }

        grax_server::shutdown(service)
            .await
            .expect("shutdown service");
    }
}
