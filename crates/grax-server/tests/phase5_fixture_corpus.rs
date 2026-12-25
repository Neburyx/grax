mod support;

mod phase5_fixture_corpus {
    //! Stage S3a, sub-slice S3a-g, Story 7 — representative real HTTP/gRPC fixture consumption
    //! `[proof-only]`.
    //!
    //! Drives a real, live `ExecutionService` over a fresh temp database through the real HTTP
    //! `router` and gRPC `GrpcAdapter` (no `#[cfg(test)]` library hook anywhere in this file — an
    //! external integration test cannot see them), decodes real outputs through `grax-wire`'s own
    //! canonical wire consumers, and compares them logically with matching checked-in fixture cases.
    //! This supports the wire-fixture goal but does not co-own it:
    //! that goal is solely and completely proved by the independent golden harness
    //! (`crates/grax-wire/tests/phase5_wire_fixtures.rs`).
    //!
    //! This file deliberately does NOT attempt live
    //! (administrative termination and a genuine in-flight cancel race): those are already
    //! exhaustively proved by the checked-in corpus, the golden harness, and `grax-server`'s own
    //! existing internal `#[cfg(test)]`-hook-driven unit suite. Two things ARE driven live here: an
    //! over-ceiling requested deadline is clamped to the server's own limit, and an oversized later
    //! row (one that exceeds the per-batch byte cap after earlier rows already flowed) causes a
    //! mid-stream transport failure that stays distinguishable from a clean end of stream.

    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};

    use axum::body::to_bytes;
    use axum::http::{header, Request as HttpRequest, StatusCode};
    use prost::Message as _;
    use tower::ServiceExt as _;

    use grax::Database;
    use grax_core::{PropMap, Value};
    use grax_server::{router, ExecutionService, GrpcAdapter, GrpcConfig, ServerConfig};
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_wire::{
        consume_json_failure, consume_json_ndjson_read, consume_proto_failure, consume_proto_run,
        decode_error_response, decode_health_response, decode_response,
        fixtures::{all_cases, FixtureCase},
        from_json, proto, to_json, ConsumerOutcome, ReadOutcome, WireExecutionMode,
        WireFramingPreference, WireNdjsonRecord, WireQueryHandle, WireRequest,
        WireRequestedDeadline, WireResponseBody, WireVersion, WIRE_VERSION,
    };

    use super::support::grpc::{call, call_message, frame};

    struct TemporaryService(Option<OwnedTemporaryDatabase<std::sync::Arc<ExecutionService>>>);

    impl std::ops::Deref for TemporaryService {
        type Target = std::sync::Arc<ExecutionService>;

        fn deref(&self) -> &Self::Target {
            self.0.as_ref().unwrap().handle()
        }
    }

    impl Drop for TemporaryService {
        fn drop(&mut self) {
            let Some(owned) = self.0.take() else {
                return;
            };
            // A detached blocking read producer may still hold the database for a moment after the
            // response has been consumed; retry the checked close while it reports busy.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let busy = |error: &grax_storage::StorageError| {
                matches!(error, grax_storage::StorageError::DatabaseBusy { .. })
            };
            let mut result = match owned.close() {
                Ok(_) => Ok(()),
                Err(error) => {
                    let retry = busy(error.source());
                    Err((error.to_string(), retry.then(|| error.into_authority())))
                }
            };
            while let Err((_, Some(authority))) = &result {
                if std::time::Instant::now() >= deadline {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
                result = match authority.checked_cleanup() {
                    Ok(()) => Ok(()),
                    Err(error) if busy(&error) => Err((error.to_string(), Some(authority.clone()))),
                    Err(error) => Err((error.to_string(), None)),
                };
            }
            let result = result.map_err(|(text, _)| text);
            if !std::thread::panicking() {
                result.expect(
                    "close temporary fixture service (a busy database is retried for 10 s)",
                );
            }
        }
    }

    /// Waits, with a bound, until no read producer holds an execution permit. A producer releases its
    /// database share just before its permit, so an abandoned read is finished with the database then.
    fn wait_for_reads_to_end(service: &ExecutionService) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while service.active_reads() != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the abandoned read ends its producer"
            );
            std::thread::yield_now();
        }
    }

    fn next_query_handle() -> WireQueryHandle {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let mut bytes = [0; 16];
        bytes[8..].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
        WireQueryHandle::from_bytes(bytes)
    }

    /// A fresh, empty, real `ExecutionService` over its own owned temporary database.
    fn fresh_service(tag: &str) -> TemporaryService {
        fresh_service_with_config(tag, ServerConfig::default(), |_| {})
    }

    /// Like [`fresh_service`], but with a caller-supplied `ServerConfig` and a seeding closure that
    /// runs against a `Database` handle BEFORE `ExecutionService::start` consumes it (the same
    /// low-level-storage-seeding convention `tests/phase5_gate.rs`'s own `seed_people` uses).
    fn fresh_service_with_config(
        tag: &str,
        config: ServerConfig,
        seed: impl FnOnce(&Database),
    ) -> TemporaryService {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("phase5-fixture-corpus-{tag}")).unwrap(),
        );
        let owned = OwnedTemporaryDatabase::create(&cleanup, |path| {
            let db = Database::create(path).expect("create a fresh temp database");
            seed(&db);
            Ok::<_, std::convert::Infallible>(
                ExecutionService::start(db, config).expect("start service"),
            )
        })
        .expect("construct temporary fixture service");
        TemporaryService(Some(owned))
    }

    /// The one checked-in fixture case with `id`, panicking with the available ids on a miss (a
    /// clear diagnostic beats a generic `None`).
    fn fixture_case(id: &str) -> FixtureCase {
        all_cases()
            .into_iter()
            .find(|c| c.id == id)
            .unwrap_or_else(|| panic!("expected a checked-in fixture case with id {id}"))
    }

    /// Seed nodes labeled `Seed` with a single `name` property each, in `names`' own order, via
    /// `grax-storage`'s own low-level write API (bypassing the query engine entirely) -- mirrors
    /// `tests/phase5_gate.rs`'s own `seed_people` convention.
    fn seed_names(db: &Database, names: &[&str]) {
        let w = db.storage().begin_write().expect("begin seed write");
        let label = w.intern_label("Seed").expect("intern label");
        let name = w.intern_propkey("name").expect("intern propkey");
        for value in names {
            let mut props = PropMap::new();
            props.insert(name, Value::Str((*value).to_string()));
            w.create_node(vec![label], props).expect("create node");
        }
        w.commit().expect("commit seed");
    }

    // ============================================================================================
    // HTTP
    // ============================================================================================

    fn http_request(
        statement: &str,
        mode: WireExecutionMode,
        framing: WireFramingPreference,
        format_version: WireVersion,
    ) -> WireRequest {
        WireRequest {
            query_handle: next_query_handle(),
            requested_deadline: None,
            statement: statement.to_owned(),
            params: BTreeMap::new(),
            mode,
            framing,
            format_version,
        }
    }

    async fn http_post_query(app: axum::Router, req: &WireRequest) -> (StatusCode, Vec<u8>) {
        let body = to_json(req).expect("encode request");
        let request = HttpRequest::builder()
            .header("host", "localhost")
            .method("POST")
            .uri("/query")
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(body))
            .expect("build request");
        let response = app.oneshot(request).await.expect("router responds");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect response body");
        (status, bytes.to_vec())
    }

    /// A real buffered `Rows` response is EXACTLY the same logical value fixture case `response.rows`
    /// decodes to, for a query deliberately chosen to reproduce it.
    #[tokio::test(flavor = "current_thread")]
    async fn http_buffered_rows_response_matches_the_canonical_fixture_body() {
        let service = fresh_service("http-rows");
        let app = router(service.clone(), 1_000_000);
        let req = http_request(
            "RETURN 1 AS n",
            WireExecutionMode::Read,
            WireFramingPreference::Json,
            WIRE_VERSION,
        );
        let (status, bytes) = http_post_query(app, &req).await;
        assert_eq!(status, StatusCode::OK);
        let decoded = decode_response(&bytes).expect("decode a real buffered response");

        let fixture = fixture_case("response.rows");
        let expected = decode_response(&fixture.bytes).expect("decode the checked-in fixture");
        assert_eq!(
            decoded.body, expected.body,
            "a real 'RETURN 1 AS n' response body must equal response.rows's own decoded body"
        );
    }

    /// A real NDJSON stream, folded through the SAME canonical consumer Story 5's golden harness and
    /// production clients use (`consume_json_ndjson_read`), produces EXACTLY the full logical `Rows`
    /// result that fixture cases `ndjson.header`/`ndjson.row`'s own decoded columns/values describe
    /// (one column, one `Int(1)` row) for `"RETURN 1 AS n"` -- not merely a header/first row
    /// spot-check that a trailing extra record could still pass, and not a hardcoded literal
    /// unconnected to the checked-in corpus. The terminal reason is checked structurally (clean), not
    /// literally against fixture `ndjson.terminal_clean`'s own unrelated `rows_returned: 3` value (a
    /// larger, unrelated synthetic response).
    #[tokio::test(flavor = "current_thread")]
    async fn http_ndjson_stream_matches_the_canonical_fixture_records() {
        let service = fresh_service("http-ndjson");
        let app = router(service.clone(), 1_000_000);
        let req = http_request(
            "RETURN 1 AS n",
            WireExecutionMode::Read,
            WireFramingPreference::Ndjson,
            WIRE_VERSION,
        );
        let (status, bytes) = http_post_query(app, &req).await;
        assert_eq!(status, StatusCode::OK);
        let text = std::str::from_utf8(&bytes).expect("NDJSON body is UTF-8");
        let records: Vec<WireNdjsonRecord> = text
            .lines()
            .map(|line| from_json(line).expect("decode a real NDJSON record"))
            .collect();

        let header_fixture = fixture_case("ndjson.header");
        let expected_columns = match from_json::<WireNdjsonRecord>(
            std::str::from_utf8(&header_fixture.bytes).expect("fixture bytes are UTF-8"),
        )
        .expect("decode the checked-in header fixture")
        {
            WireNdjsonRecord::Header(header) => header.columns,
            other => panic!("ndjson.header must itself decode to a Header record: {other:?}"),
        };
        let row_fixture = fixture_case("ndjson.row");
        let expected_row = match from_json::<WireNdjsonRecord>(
            std::str::from_utf8(&row_fixture.bytes).expect("fixture bytes are UTF-8"),
        )
        .expect("decode the checked-in row fixture")
        {
            WireNdjsonRecord::Row(row) => row.values,
            other => panic!("ndjson.row must itself decode to a Row record: {other:?}"),
        };

        match consume_json_ndjson_read(records).expect("fold a real clean NDJSON stream") {
            ReadOutcome::Outcome {
                outcome: ConsumerOutcome::Rows { columns, rows, .. },
                reason: None,
                ..
            } => {
                assert_eq!(columns, expected_columns);
                assert_eq!(rows, vec![expected_row]);
            }
            other => panic!("expected a clean Rows outcome, got {other:?}"),
        }
    }

    /// A real sanitized syntax-error response, folded through the SAME canonical consumer
    /// (`consume_json_failure`), yields a COMPLETE `ConsumerFailure` (code, message, partial_plan)
    /// EXACTLY equal to fixture case `error.syntax_error`'s own folded value.
    #[tokio::test(flavor = "current_thread")]
    async fn http_sanitized_error_matches_the_canonical_fixture_message() {
        let service = fresh_service("http-error");
        let app = router(service.clone(), 1_000_000);
        let req = http_request(
            "THIS IS NOT A VALID STATEMENT !!!",
            WireExecutionMode::Auto,
            WireFramingPreference::Json,
            WIRE_VERSION,
        );
        let (status, bytes) = http_post_query(app, &req).await;
        assert_ne!(status, StatusCode::OK);
        let decoded = decode_error_response(&bytes).expect("decode a real sanitized error");
        let failure = consume_json_failure(decoded).expect("fold a real sanitized error");

        let fixture = fixture_case("error.syntax_error");
        let expected_response =
            decode_error_response(&fixture.bytes).expect("decode the checked-in fixture");
        let expected_failure =
            consume_json_failure(expected_response).expect("fold the checked-in fixture");
        assert_eq!(failure, expected_failure);
    }

    /// A real `/health` response decodes successfully, reports a valid live state, and carries a
    /// non-empty live capability snapshot -- NOT literal-compared against the corpus's own synthetic
    /// default/populated capability fixtures, which describe a hand-picked snapshot, not what a real
    /// running server actually publishes.
    #[tokio::test(flavor = "current_thread")]
    async fn http_health_response_reports_a_live_capability_snapshot() {
        let service = fresh_service("http-health");
        let app = router(service.clone(), 1_000_000);
        let request = HttpRequest::builder()
            .header("host", "localhost")
            .method("GET")
            .uri("/health")
            .body(axum::body::Body::empty())
            .expect("build request");
        let response = app.oneshot(request).await.expect("router responds");
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect response body");
        let decoded = decode_health_response(&bytes).expect("decode a real health response");
        assert!(
            !decoded.capabilities.entries().is_empty(),
            "a live server must publish at least one capability entry"
        );
    }

    /// A real request stamped with an unsupported wire format version is rejected with a COMPLETE
    /// `ConsumerFailure` EXACTLY equal to fixture case `error.unsupported_version`'s own folded value.
    #[tokio::test(flavor = "current_thread")]
    async fn http_unsupported_version_request_is_rejected_like_the_canonical_fixture() {
        let service = fresh_service("http-version");
        let app = router(service.clone(), 1_000_000);
        let req = http_request(
            "RETURN 1 AS n",
            WireExecutionMode::Read,
            WireFramingPreference::Json,
            WireVersion(1),
        );
        let (status, bytes) = http_post_query(app, &req).await;
        assert_ne!(status, StatusCode::OK);
        let decoded = decode_error_response(&bytes).expect("decode a real version-rejection error");
        let failure = consume_json_failure(decoded).expect("fold a real version-rejection error");

        let fixture = fixture_case("error.unsupported_version");
        let expected_response =
            decode_error_response(&fixture.bytes).expect("decode the checked-in fixture");
        let expected_failure =
            consume_json_failure(expected_response).expect("fold the checked-in fixture");
        assert_eq!(failure, expected_failure);
    }

    /// A real write whose detailed response would exceed a tiny `max_response_bytes` floor falls back
    /// to the minimal `Committed` acknowledgement -- matching fixture `response.committed`'s own
    /// variant (handle/effective_deadline are per-call values, not corpus constants, so they are not
    /// literal-compared).
    #[tokio::test(flavor = "current_thread")]
    async fn http_committed_acknowledgement_fires_when_the_detailed_write_response_overflows() {
        let service = fresh_service("http-committed");
        let app = router(service.clone(), grax_wire::MIN_RESPONSE_BYTES);
        let req = http_request(
            &format!(
                "CREATE (n) RETURN 1 AS {}",
                "x".repeat(grax_wire::MIN_RESPONSE_BYTES)
            ),
            WireExecutionMode::Write,
            WireFramingPreference::Json,
            WIRE_VERSION,
        );
        let (status, bytes) = http_post_query(app, &req).await;
        assert_eq!(status, StatusCode::OK);
        let decoded = decode_response(&bytes).expect("decode a real Committed acknowledgement");
        assert_eq!(decoded.body, WireResponseBody::Committed);

        let fixture = fixture_case("response.committed");
        let expected = decode_response(&fixture.bytes).expect("decode the checked-in fixture");
        assert_eq!(
            std::mem::discriminant(&decoded.body),
            std::mem::discriminant(&expected.body),
            "a real overflowing write must fall back to the same Committed variant the fixture uses"
        );
    }

    /// A real Cancel request for a handle that was never dispatched deterministically returns a
    /// COMPLETE `ConsumerFailure` EXACTLY equal to fixture case `error.invalid_argument`'s own folded
    /// value -- proving the live Cancel wire round trip (encode, real transport, decode, canonical
    /// fold) without a timing-sensitive race against a genuinely in-flight read (that race is
    /// deliberately not attempted here).
    #[tokio::test(flavor = "current_thread")]
    async fn http_cancel_request_round_trips_through_the_real_wire_path() {
        let service = fresh_service("http-cancel");
        let app = router(service.clone(), 1_000_000);
        let cancel_request = grax_wire::WireCancelRequest {
            format_version: WIRE_VERSION,
            handle: next_query_handle(),
            control: grax_wire::WireControlMetadata::default(),
        };
        let request = HttpRequest::builder()
            .header("host", "localhost")
            .method("POST")
            .uri("/query/cancel")
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(
                to_json(&cancel_request).expect("encode cancel request"),
            ))
            .expect("build request");
        let response = app.oneshot(request).await.expect("router responds");
        assert_ne!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect response body");
        let decoded = decode_error_response(&bytes).expect("decode a real cancel-rejection error");
        let failure = consume_json_failure(decoded).expect("fold a real cancel-rejection error");

        let fixture = fixture_case("error.invalid_argument");
        let expected_response =
            decode_error_response(&fixture.bytes).expect("decode the checked-in fixture");
        let expected_failure =
            consume_json_failure(expected_response).expect("fold the checked-in fixture");
        assert_eq!(failure, expected_failure);
    }

    /// A real request with an over-ceiling `requested_deadline` is clamped to the server's own real
    /// ceiling (`ServerConfig::default().max_query_deadline`, 300,000 ms) -- NOT literal-compared
    /// against the fixture corpus's own arbitrary `control.deadline_clamped` example (30,000 ms),
    /// which describes a different, synthetic ceiling; Story 5 already proves the wire-level
    /// `WireEffectiveDeadline` round trip exactly, so this test proves only that the LIVE clamp
    /// arithmetic actually applies over the real transport.
    #[tokio::test(flavor = "current_thread")]
    async fn http_clamped_deadline_is_applied_to_a_real_response() {
        let service = fresh_service("http-deadline-clamped");
        let app = router(service.clone(), 1_000_000);
        let mut req = http_request(
            "RETURN 1 AS n",
            WireExecutionMode::Read,
            WireFramingPreference::Json,
            WIRE_VERSION,
        );
        req.requested_deadline = Some(WireRequestedDeadline {
            timeout_ms: 300_001,
        });
        let (status, bytes) = http_post_query(app, &req).await;
        assert_eq!(status, StatusCode::OK);
        let decoded = decode_response(&bytes).expect("decode a real clamped-deadline response");
        assert_eq!(
            decoded.effective_deadline,
            Some(grax_wire::WireEffectiveDeadline {
                timeout_ms: 300_000,
                clamped: true,
            }),
            "a real over-ceiling request must be clamped to the server's own real ceiling"
        );
    }

    /// A real NDJSON stream that fails PARTWAY through -- after its header and one row already
    /// flowed, a later row's cell exceeds a tiny `max_batch_bytes` cap -- ends the HTTP body with a
    /// transport-level failure (per `src/http.rs`'s own `NdjsonBody::fail` path: an encode-time
    /// failure severs the body rather than appending an in-band `Terminal{body: Error}` record).
    /// Folding the truncated stream through the canonical `consume_json_ndjson_read` reports it as a
    /// malformed, missing-terminal read -- proving the LIVE mid-stream failure path is genuinely
    /// distinguishable from a clean completion end-to-end, over the real transport. (The corpus's own
    /// `control.stream_mid_stream_error` fixture instead represents an in-band `Terminal{body: Error}`
    /// record; no live, hookless HTTP/gRPC trigger for that exact in-band shape exists in production
    /// today -- every genuine query-admission-time cap this codebase exposes publicly rejects BEFORE
    /// any row streams, and every genuine per-row encode failure severs the transport instead, per
    /// direct inspection of `src/http.rs`'s `NdjsonBody` state machine. Story 5's golden harness
    /// already independently proves that in-band shape decodes correctly from the checked-in bytes.)
    #[tokio::test(flavor = "current_thread")]
    async fn http_ndjson_stream_reports_a_definitive_mid_stream_failure_when_a_row_exceeds_the_batch_cap(
    ) {
        let service = fresh_service_with_config(
            "http-ndjson-mid-stream-failure",
            ServerConfig {
                max_batch_bytes: 100,
                ..ServerConfig::default()
            },
            |db| seed_names(db, &["a", &"b".repeat(1_000)]),
        );
        let app = router(service.clone(), 1_000_000);
        let req = http_request(
            "MATCH (n:Seed) RETURN n.name AS name",
            WireExecutionMode::Read,
            WireFramingPreference::Ndjson,
            WIRE_VERSION,
        );
        let body = to_json(&req).expect("encode request");
        let request = HttpRequest::builder()
            .header("host", "localhost")
            .method("POST")
            .uri("/query")
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(body))
            .expect("build request");
        let response = app.oneshot(request).await.expect("router responds");
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "the status was already committed when the header/first row primed successfully"
        );

        // The body genuinely ends with a transport-level error frame (the encode failure), so it
        // cannot be collected via `to_bytes` (which would panic on the first error frame) -- poll it
        // manually, keeping every successfully-primed data frame and stopping at the first error.
        use http_body_util::BodyExt as _;
        let mut body = response.into_body();
        let mut collected = Vec::new();
        let mut saw_transport_failure = false;
        loop {
            match body.frame().await {
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        collected.extend_from_slice(&data);
                    }
                }
                Some(Err(_)) => {
                    saw_transport_failure = true;
                    break;
                }
                None => break,
            }
        }
        assert!(
            saw_transport_failure,
            "an over-cap row must sever the body with a transport-level failure, not a clean EOF"
        );
        assert!(
            body.frame().await.is_none(),
            "no further frame may follow the transport-level failure -- the body must end there"
        );

        let text = std::str::from_utf8(&collected).expect("the primed prefix is UTF-8");
        let records: Vec<WireNdjsonRecord> = text
            .lines()
            .map(|line| from_json(line).expect("decode a real primed NDJSON record"))
            .collect();
        assert_eq!(
            records.len(),
            2,
            "exactly the header and the short first row must have primed before the failure -- \
             the oversized second row must never appear"
        );
        assert!(
            matches!(
                &records[0],
                WireNdjsonRecord::Header(header) if header.columns == vec!["name".to_string()]
            ),
            "the first primed record must be the real header, got {:?}",
            records[0]
        );
        assert_eq!(
            records[1],
            WireNdjsonRecord::Row(grax_wire::WireNdjsonRow {
                values: vec![grax_wire::WireCell::Str("a".to_string())],
            }),
            "the second primed record must be the short row that fit under the cap"
        );
        match consume_json_ndjson_read(records) {
            Err(grax_wire::ConsumerError::MalformedReadStream {
                reason: grax_wire::ReadStreamViolation::MissingTerminal,
            }) => {}
            other => panic!("expected a malformed, missing-terminal read, got {other:?}"),
        }
        wait_for_reads_to_end(&service);
    }

    // ============================================================================================
    // gRPC
    // ============================================================================================

    fn grpc_run_request(statement: &str, format_version: u32) -> proto::RunRequest {
        proto::RunRequest {
            format_version,
            statement: statement.to_owned(),
            parameters: vec![],
            mode: proto::ExecutionMode::Read as i32,
            query_handle: Some(proto::wire_query_handle_to_proto(&next_query_handle())),
            requested_deadline: None,
        }
    }

    /// A real gRPC read, fully collected and folded through the SAME canonical consumer Story 5's
    /// golden harness uses (`consume_proto_run`), produces EXACTLY the full logical `Rows` result
    /// that fixture cases `ndjson.header.protobuf`/`ndjson.row.protobuf`'s own decoded/converted
    /// columns/values describe for `"RETURN 1 AS n"` -- not merely a first-row/header spot-check that
    /// a trailing extra row or an error terminal could still pass, and not a hardcoded literal
    /// unconnected to the checked-in corpus. The gRPC status is asserted `Ok` explicitly.
    #[tokio::test(flavor = "current_thread")]
    async fn grpc_buffered_read_matches_the_canonical_fixture_shape() {
        let service = fresh_service("grpc-rows");
        let adapter = GrpcAdapter::new(service.clone(), GrpcConfig::default());
        let run_request = grpc_run_request("RETURN 1 AS n", WIRE_VERSION.0);
        let outcome = call_message(adapter, "Run", &run_request).await;
        assert_eq!(outcome.status, tonic::Code::Ok);
        let batches = outcome.decode_all::<proto::RowBatch>();

        let header_fixture = fixture_case("ndjson.header.protobuf");
        let expected_columns = match proto::RowBatch::decode(header_fixture.bytes.as_slice())
            .expect("decode fixture")
            .body
        {
            Some(proto::row_batch::Body::Header(header)) => header.columns,
            other => panic!("ndjson.header.protobuf must itself carry a Header body: {other:?}"),
        };
        let row_fixture = fixture_case("ndjson.row.protobuf");
        let expected_rows = match proto::RowBatch::decode(row_fixture.bytes.as_slice())
            .expect("decode fixture")
            .body
        {
            Some(proto::row_batch::Body::Rows(rows)) => rows
                .rows
                .iter()
                .map(|row| proto::row_to_wire_cells(row).expect("must convert"))
                .collect::<Vec<_>>(),
            other => panic!("ndjson.row.protobuf must itself carry a Rows body: {other:?}"),
        };

        match consume_proto_run(&batches).expect("fold a real clean gRPC read") {
            ReadOutcome::Outcome {
                outcome: ConsumerOutcome::Rows { columns, rows, .. },
                reason: None,
                ..
            } => {
                assert_eq!(columns, expected_columns);
                assert_eq!(rows, expected_rows);
            }
            other => panic!("expected a clean Rows outcome, got {other:?}"),
        }
    }

    /// A real gRPC stream that fails PARTWAY through -- after its header and one row already flowed,
    /// a later row's cell exceeds a tiny `max_batch_bytes` cap -- ends the RPC with a definitive,
    /// non-`Ok` gRPC `Status` (per `build_bounded_rows`'s own overflow path in `grpc.rs`: a single row
    /// that cannot fit its own bounded message is a hard `ResponseBufferOverflow`, never a clean EOF
    /// or an in-band `Terminal{body: Error}` record) -- the gRPC counterpart of
    /// `http_ndjson_stream_reports_a_definitive_mid_stream_failure_when_a_row_exceeds_the_batch_cap`.
    /// `call_message`'s `finish()` collects every message emitted before the trailers-conveyed error
    /// arrives, so the already-primed Header/Rows messages are asserted directly (no manual frame
    /// polling is needed here, unlike the HTTP body, because tonic's own framing already separates
    /// data messages from the terminal status). Folding the primed prefix through the SAME canonical
    /// `consume_proto_run` Story 5's golden harness uses reports it as a malformed, missing-terminal
    /// read -- proving the LIVE mid-stream failure path is genuinely distinguishable from a clean
    /// completion end-to-end, over gRPC, mirroring the HTTP test's own proof for the same seeded rows.
    #[tokio::test(flavor = "current_thread")]
    async fn grpc_ndjson_stream_reports_a_definitive_mid_stream_failure_when_a_row_exceeds_the_batch_cap(
    ) {
        let service = fresh_service_with_config(
            "grpc-ndjson-mid-stream-failure",
            ServerConfig {
                max_batch_bytes: 100,
                ..ServerConfig::default()
            },
            |db| seed_names(db, &["a", &"b".repeat(1_000)]),
        );
        let adapter = GrpcAdapter::new(service.clone(), GrpcConfig::default());
        let run_request = grpc_run_request("MATCH (n:Seed) RETURN n.name AS name", WIRE_VERSION.0);
        let outcome = call_message(adapter, "Run", &run_request).await;
        assert_ne!(
            outcome.status,
            tonic::Code::Ok,
            "an over-cap row must sever the stream with a real gRPC error status, not a clean \
             completion"
        );
        let batches = outcome.decode_all::<proto::RowBatch>();
        assert_eq!(
            batches.len(),
            2,
            "exactly the header and the short first row must have primed before the failure -- \
             the oversized second row must never appear"
        );
        match &batches[0].body {
            Some(proto::row_batch::Body::Header(header)) => {
                assert_eq!(header.columns, vec!["name".to_string()])
            }
            other => panic!("the first primed message must be the real header, got {other:?}"),
        }
        match &batches[1].body {
            Some(proto::row_batch::Body::Rows(rows)) => {
                assert_eq!(rows.rows.len(), 1, "only the short row fit under the cap");
                let cells = proto::row_to_wire_cells(&rows.rows[0]).expect("must convert");
                assert_eq!(cells, vec![grax_wire::WireCell::Str("a".to_string())]);
            }
            other => panic!("the second primed message must be the short row, got {other:?}"),
        }
        let details = outcome
            .details
            .expect("a real mid-stream gRPC failure must carry status-details-bin");
        let detail = proto::ErrorDetail::decode(details).expect("decode a real ErrorDetail");
        assert_eq!(
            detail.code,
            i32::from(proto::wire_error_code_to_proto(
                grax_wire::WireErrorCode::ResponseBufferOverflow
            )),
            "an over-cap row must report ResponseBufferOverflow, got {detail:?}"
        );
        match consume_proto_run(&batches) {
            Err(grax_wire::ConsumerError::MalformedReadStream {
                reason: grax_wire::ReadStreamViolation::MissingTerminal,
            }) => {}
            other => panic!("expected a malformed, missing-terminal read, got {other:?}"),
        }
        wait_for_reads_to_end(&service);
    }

    /// A real gRPC syntax-error, folded through the SAME canonical consumer (`consume_proto_failure`),
    /// yields a COMPLETE `ConsumerFailure` EXACTLY equal to fixture case `error.syntax_error.protobuf`'s
    /// own folded value.
    #[tokio::test(flavor = "current_thread")]
    async fn grpc_sanitized_error_matches_the_canonical_fixture_message() {
        let service = fresh_service("grpc-error");
        let adapter = GrpcAdapter::new(service.clone(), GrpcConfig::default());
        let run_request = grpc_run_request("THIS IS NOT A VALID STATEMENT !!!", WIRE_VERSION.0);
        let outcome = call_message(adapter, "Run", &run_request).await;
        assert_ne!(outcome.status, tonic::Code::Ok);
        let details = outcome
            .details
            .expect("a sanitized gRPC error must carry status-details-bin");
        let detail = proto::ErrorDetail::decode(details).expect("decode a real ErrorDetail");
        let failure = consume_proto_failure(&detail).expect("fold a real ErrorDetail");

        let fixture = fixture_case("error.syntax_error.protobuf");
        let expected_detail =
            proto::ErrorDetail::decode(fixture.bytes.as_slice()).expect("decode fixture");
        let expected_failure =
            consume_proto_failure(&expected_detail).expect("fold the checked-in fixture");
        assert_eq!(failure, expected_failure);
    }

    /// A real gRPC request stamped with an unsupported wire format version is rejected with the same
    /// external status code the live HTTP/gRPC status mapping already assigns
    /// `WireErrorCode::UnsupportedVersion`, and its `ErrorDetail` folds through the SAME canonical
    /// consumer to a COMPLETE `ConsumerFailure` EXACTLY equal to fixture case
    /// `error.unsupported_version.protobuf`'s own folded value.
    #[tokio::test(flavor = "current_thread")]
    async fn grpc_unsupported_version_request_is_rejected() {
        let service = fresh_service("grpc-version");
        let adapter = GrpcAdapter::new(service.clone(), GrpcConfig::default());
        let run_request = grpc_run_request("RETURN 1 AS n", 1);
        let outcome = call_message(adapter, "Run", &run_request).await;
        assert_eq!(
            outcome.status,
            grax_server::grpc_code_for(grax_core::ErrorCode::UnsupportedVersion),
            "a live unsupported-version rejection must use the same status mapping every other \
             rejection uses"
        );
        let details = outcome
            .details
            .expect("an unsupported-version gRPC rejection must carry status-details-bin");
        let detail = proto::ErrorDetail::decode(details).expect("decode a real ErrorDetail");
        let failure = consume_proto_failure(&detail).expect("fold a real ErrorDetail");

        let fixture = fixture_case("error.unsupported_version.protobuf");
        let expected_detail =
            proto::ErrorDetail::decode(fixture.bytes.as_slice()).expect("decode fixture");
        let expected_failure =
            consume_proto_failure(&expected_detail).expect("fold the checked-in fixture");
        assert_eq!(failure, expected_failure);
    }

    /// A real gRPC `Health` call decodes successfully and reports a non-empty live capability
    /// snapshot -- same rationale as the HTTP health test above.
    #[tokio::test(flavor = "current_thread")]
    async fn grpc_health_reports_a_live_capability_snapshot() {
        let service = fresh_service("grpc-health");
        let adapter = GrpcAdapter::new(service.clone(), GrpcConfig::default());
        let admin_request = proto::AdminRequest {
            format_version: WIRE_VERSION.0,
        };
        let framed = frame(&admin_request.encode_to_vec());
        let call_result = call(adapter, "Health", framed).await.finish().await;
        assert_eq!(call_result.status, tonic::Code::Ok);
        let health = call_result.decode_one::<proto::HealthResponse>();
        let decoded = proto::proto_health_to_wire(&health).expect("must convert");
        assert!(
            !decoded.capabilities.entries().is_empty(),
            "a live server must publish at least one capability entry"
        );
    }

    /// A real gRPC Cancel request for a handle that was never dispatched deterministically returns a
    /// COMPLETE `ConsumerFailure` EXACTLY equal to fixture case `error.invalid_argument.protobuf`'s
    /// own folded value -- the gRPC counterpart of `http_cancel_request_round_trips_through_the_real_wire_path`,
    /// proving the live Cancel wire round trip over BOTH transports,
    /// not just one.
    #[tokio::test(flavor = "current_thread")]
    async fn grpc_cancel_request_round_trips_through_the_real_wire_path() {
        let service = fresh_service("grpc-cancel");
        let adapter = GrpcAdapter::new(service.clone(), GrpcConfig::default());
        let cancel_request = proto::CancelRequest {
            format_version: WIRE_VERSION.0,
            handle: Some(proto::wire_query_handle_to_proto(&next_query_handle())),
            control: None,
        };
        let outcome = call_message(adapter, "Cancel", &cancel_request).await;
        assert_ne!(outcome.status, tonic::Code::Ok);
        let details = outcome
            .details
            .expect("a real gRPC cancel-rejection must carry status-details-bin");
        let detail = proto::ErrorDetail::decode(details).expect("decode a real ErrorDetail");
        let failure = consume_proto_failure(&detail).expect("fold a real ErrorDetail");

        let fixture = fixture_case("error.invalid_argument.protobuf");
        let expected_detail =
            proto::ErrorDetail::decode(fixture.bytes.as_slice()).expect("decode fixture");
        let expected_failure =
            consume_proto_failure(&expected_detail).expect("fold the checked-in fixture");
        assert_eq!(failure, expected_failure);
    }

    /// A real gRPC request with an over-ceiling `requested_deadline` is clamped to the server's own
    /// real ceiling -- the gRPC counterpart of `http_clamped_deadline_is_applied_to_a_real_response`,
    /// proving the SAME live clamp arithmetic applies identically regardless of transport.
    #[tokio::test(flavor = "current_thread")]
    async fn grpc_clamped_deadline_is_applied_to_a_real_response() {
        let service = fresh_service("grpc-deadline-clamped");
        let adapter = GrpcAdapter::new(service.clone(), GrpcConfig::default());
        let mut run_request = grpc_run_request("RETURN 1 AS n", WIRE_VERSION.0);
        run_request.requested_deadline = Some(proto::RequestedDeadline {
            timeout_ms: 300_001,
        });
        let outcome = call_message(adapter, "Run", &run_request).await;
        assert_eq!(outcome.status, tonic::Code::Ok);
        let batches = outcome.decode_all::<proto::RowBatch>();
        let envelope = batches
            .iter()
            .find_map(|batch| match &batch.body {
                Some(proto::row_batch::Body::Terminal(envelope)) => Some(envelope),
                _ => None,
            })
            .expect("a real read terminates with a Terminal envelope");
        let effective = envelope
            .effective_deadline
            .clone()
            .expect("a clamped request must report its effective deadline");
        assert_eq!(
            proto::proto_effective_deadline_to_wire(&effective),
            grax_wire::WireEffectiveDeadline {
                timeout_ms: 300_000,
                clamped: true,
            },
            "a real over-ceiling gRPC request must be clamped to the server's own real ceiling"
        );
    }

    /// A real gRPC write whose detailed `WriteResult` would exceed the minimal `Committed` floor
    /// falls back to the terminal `Committed` acknowledgement -- the gRPC counterpart of
    /// `http_committed_acknowledgement_fires_when_the_detailed_write_response_overflows`, reusing the
    /// same deterministic trigger `grpc.rs`'s own internal `grpc_commit_truthfulness_committed_fallback`
    /// test establishes: a `max_response_message_bytes` cap pinned to exactly the minimal `Committed`
    /// `RowBatch`'s own encoded length, so any non-trivial detailed result overflows it. Only the
    /// `Committed` variant itself is compared against the checked-in `response.committed` fixture
    /// (handle/effective_deadline are per-call values, not corpus constants, so -- exactly like the
    /// HTTP test's own doc comment explains for its case -- they are deliberately not literal-compared).
    #[tokio::test(flavor = "current_thread")]
    async fn grpc_committed_acknowledgement_fires_when_the_detailed_write_response_overflows() {
        let service = fresh_service("grpc-committed");
        let adapter = GrpcAdapter::new(
            service.clone(),
            GrpcConfig {
                max_response_message_bytes: proto::committed_row_batch_encoded_len(),
                ..GrpcConfig::default()
            },
        );
        let mut run_request = grpc_run_request("CREATE (n) RETURN 1 AS n", WIRE_VERSION.0);
        run_request.mode = proto::ExecutionMode::Write as i32;
        let outcome = call_message(adapter, "Run", &run_request).await;
        assert_eq!(outcome.status, tonic::Code::Ok);
        let batches = outcome.decode_all::<proto::RowBatch>();
        assert_eq!(batches.len(), 1, "one terminal batch");
        assert!(
            batches[0].handle.is_some(),
            "a non-read terminal confirms its admitted query handle"
        );
        assert!(
            matches!(batches[0].body, Some(proto::row_batch::Body::Committed(_))),
            "a real overflowing write must fall back to Committed, got {:?}",
            batches[0].body
        );

        let fixture = fixture_case("response.committed");
        let expected = decode_response(&fixture.bytes).expect("decode the checked-in fixture");
        assert_eq!(
            expected.body,
            WireResponseBody::Committed,
            "the checked-in fixture itself must be the Committed variant"
        );
    }
}
