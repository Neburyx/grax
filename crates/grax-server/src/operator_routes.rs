//! The HTTP handlers of the operator's requests to compact the database and to back it up.
//!
//! An answer is sent when the run has ended, however long it takes. A caller that goes away does
//! not stop the run. There is no authentication, so only a listener that accepts loopback
//! connections alone answers.

use std::time::Instant;

use axum::body::Bytes;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::Response;
use grax_core::ErrorCode;
use grax_wire::{
    decode_backup_request, decode_compaction_request, to_json, WireError, WireOperationRefusal,
};

use crate::http::{
    collect_request_body, finalize_with_correlation, http_status_for, json_response, AppState,
    HttpAdapterError,
};
use crate::operator_wire::{backup_document, compaction_document};

/// `POST /admin/compaction`.
pub(crate) async fn handle_compaction(State(state): State<AppState>, request: Request) -> Response {
    let request_id = state.service().next_request_id();
    let start = Instant::now();
    let result = compaction(state, request).await;
    finalize_with_correlation(&request_id, "POST /admin/compaction", "none", start, result)
}

/// `POST /admin/backup`.
pub(crate) async fn handle_backup(State(state): State<AppState>, request: Request) -> Response {
    let request_id = state.service().next_request_id();
    let start = Instant::now();
    let result = backup(state, request).await;
    finalize_with_correlation(&request_id, "POST /admin/backup", "none", start, result)
}

/// The body of a request to a route that is open.
async fn body(state: &AppState, request: Request) -> Result<Bytes, HttpAdapterError> {
    if !state.operator_routes() {
        return Err(HttpAdapterError::Control(ErrorCode::NotPermitted));
    }
    collect_request_body(request.into_body(), state.max_request_bytes()).await
}

/// Nothing is started unless the whole request is accepted.
async fn compaction(state: AppState, request: Request) -> Result<Response, HttpAdapterError> {
    let bytes = body(&state, request).await?;
    decode_compaction_request(&bytes).map_err(HttpAdapterError::Decode)?;
    match state.service().compact().await {
        Ok(report) => answer(StatusCode::OK, to_json(&compaction_document(&report))),
        Err(error) => refused(WireOperationRefusal::from(&error)),
    }
}

/// The label alone is the caller's: where the backup goes, the service decides.
async fn backup(state: AppState, request: Request) -> Result<Response, HttpAdapterError> {
    let bytes = body(&state, request).await?;
    let asked = decode_backup_request(&bytes).map_err(HttpAdapterError::Decode)?;
    match state.service().backup(&asked.label).await {
        Ok(report) => answer(StatusCode::OK, to_json(&backup_document(&report))),
        Err(error) => refused(WireOperationRefusal::from(&error)),
    }
}

fn answer(
    status: StatusCode,
    document: Result<String, WireError>,
) -> Result<Response, HttpAdapterError> {
    let document = document.map_err(HttpAdapterError::Encode)?;
    Ok(json_response(status, document.into_bytes()))
}

fn refused(refusal: WireOperationRefusal) -> Result<Response, HttpAdapterError> {
    answer(refusal_status(&refusal), to_json(&refusal))
}

/// The status of an answer that carries `refusal`.
fn refusal_status(refusal: &WireOperationRefusal) -> StatusCode {
    use WireOperationRefusal as Refusal;
    match refusal {
        Refusal::InvalidLabel => StatusCode::BAD_REQUEST,
        Refusal::NotConfigured | Refusal::AlreadyRunning | Refusal::DestinationExists => {
            StatusCode::CONFLICT
        }
        Refusal::BusyScheduler(_)
        | Refusal::BusyWriter(_)
        | Refusal::BusyReads(_)
        | Refusal::WriteQueueFull(_) => StatusCode::TOO_MANY_REQUESTS,
        Refusal::LimitReached => StatusCode::GATEWAY_TIMEOUT,
        Refusal::Cancelled | Refusal::ShuttingDown => StatusCode::SERVICE_UNAVAILABLE,
        Refusal::Failed { code } => http_status_for((*code).into()),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use axum::body::{to_bytes, Body};
    use axum::http::Request as HttpRequest;
    use axum::Router;
    use grax::Database;
    use grax_storage::{FaultPlan, MaintenancePoint, MemoryConfig, WriteLimits};
    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};
    use grax_wire::{
        decode_compaction_report, decode_operation_refusal, WireBusyAges, WireCompactionEnd,
        WireObservedAge,
    };
    use tower::ServiceExt as _;

    use super::*;
    use crate::hosted::bounded;
    use crate::http::router_with_request_limit;
    use crate::lifecycle::{DurableOp, TestGate};
    use crate::{
        shutdown_hosted, ExecutionService, HostedOptions, HttpConfig, Listener, ReleaseStatus,
        ServerConfig,
    };

    const BOUND: Duration = Duration::from_secs(10);
    const REQUEST: &str = r#"{"format_version":3}"#;
    const REQUEST_LIMIT: usize = 64;

    /// Removes the database on drop, so it is declared before whatever still uses it.
    struct Scratch(TemporaryCleanupAuthority);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let removed = self.0.checked_cleanup();
            if !std::thread::panicking() {
                removed.expect("clean up temporary database");
            }
        }
    }

    fn hosted(tag: &str, plan: FaultPlan) -> (Scratch, Arc<ExecutionService>) {
        hosted_with(tag, plan, WriteLimits::default())
    }

    fn hosted_with(
        tag: &str,
        plan: FaultPlan,
        limits: WriteLimits,
    ) -> (Scratch, Arc<ExecutionService>) {
        let target = TemporaryDatabaseTarget::reserve(tag).expect("reserve");
        let cleanup = TemporaryCleanupAuthority::new(target);
        let path = cleanup.path().expect("reserved path");
        let memory = MemoryConfig::default();
        let storage = grax_storage::Database::create_with_fault_plan_and_config_for_test(
            &path, plan, limits, memory,
        )
        .expect("create gated storage");
        let scheduler = grax::SchedulerConfig::default();
        let db = Database::from_storage_with_scheduler_config_for_test(storage, scheduler)
            .expect("wrap gated database");
        let config = ServerConfig::default();
        let service = ExecutionService::start_hosted(db, config, HostedOptions::default())
            .expect("hosted start");
        (Scratch(cleanup), service)
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
    }

    /// The status and body `router` answers one request to compact with.
    async fn ask(
        router: &Router,
        method: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> (u16, String) {
        ask_at(router, "/admin/compaction", method, headers, body).await
    }

    async fn ask_at(
        router: &Router,
        path: &str,
        method: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> (u16, String) {
        let mut request = HttpRequest::builder().method(method).uri(path);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let request = request.body(Body::from(body.to_owned())).expect("request");
        let answer = router.clone().oneshot(request).await.expect("answer");
        let status = answer.status().as_u16();
        let body = to_bytes(answer.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, String::from_utf8(body.to_vec()).expect("text"))
    }

    const LOCAL: (&str, &str) = ("host", "localhost");
    const JSON: (&str, &str) = ("content-type", "application/json");

    /// The requests the metrics count, of every operation and outcome.
    fn counted(service: &ExecutionService) -> u64 {
        let mut text = String::new();
        service.operator().metrics.write(&mut text);
        text.lines()
            .filter(|line| line.starts_with("store_operator_requests_total{"))
            .map(|line| line.rsplit(' ').next().expect("a value"))
            .map(|value| value.parse::<u64>().expect("a count"))
            .sum()
    }

    #[test]
    fn a_refused_request_starts_nothing() {
        bounded(|| {
            let (_scratch, service) = hosted("route-refused", FaultPlan::new());
            let ran = Arc::new(AtomicBool::new(false));
            let seen = Arc::clone(&ran);
            *service.operator().before_run.lock().unwrap() =
                Some(Box::new(move || seen.store(true, Ordering::SeqCst)));
            let router =
                router_with_request_limit(Arc::clone(&service), 1 << 20, REQUEST_LIMIT, true);
            let long = format!("{REQUEST}{}", " ".repeat(REQUEST_LIMIT));
            let foreign = ("host", "evil.example");
            let origin = ("origin", "http://localhost");
            let text = ("content-type", "text/plain");
            let runtime = runtime();

            for (method, headers, body, status, code) in [
                ("POST", &[foreign, JSON][..], REQUEST, 403, "NOT_PERMITTED"),
                (
                    "POST",
                    &[LOCAL, origin, JSON][..],
                    REQUEST,
                    403,
                    "NOT_PERMITTED",
                ),
                ("POST", &[LOCAL, text][..], REQUEST, 415, "INVALID_ARGUMENT"),
                (
                    "POST",
                    &[LOCAL, JSON][..],
                    r#"{"format_version":2}"#,
                    400,
                    "UNSUPPORTED_VERSION",
                ),
                (
                    "POST",
                    &[LOCAL, JSON][..],
                    r#"{"format_version":3,"path":"x"}"#,
                    400,
                    "CODEC_ERROR",
                ),
                (
                    "POST",
                    &[LOCAL, JSON][..],
                    long.as_str(),
                    413,
                    "REQUEST_TOO_LARGE",
                ),
                ("GET", &[LOCAL][..], "", 405, ""),
            ] {
                let answer = runtime.block_on(ask(&router, method, headers, body));
                assert_eq!(answer.0, status, "{method} {headers:?} {body}");
                assert!(answer.1.contains(code), "{}", answer.1);
                // The probe runs on the operation's thread: one started here has run it now.
                service.operator().join();
                assert!(!ran.load(Ordering::SeqCst), "{method} {headers:?} {body}");
            }
            assert_eq!(
                counted(&service),
                0,
                "a request the route turns away is not counted"
            );

            let answer = runtime.block_on(ask(&router, "POST", &[LOCAL, JSON], REQUEST));
            assert_eq!(answer.0, 200, "{}", answer.1);
            assert!(ran.load(Ordering::SeqCst), "the probe works");
            service.operator().join();
            assert_eq!(counted(&service), 1);
            service.shutdown();
        });
    }

    #[test]
    fn a_request_during_a_run_is_told_one_is_running() {
        bounded(|| {
            let (_scratch, service) = hosted("route-second", FaultPlan::new());
            let held = TestGate::new();
            let gate = Arc::clone(&held);
            *service.operator().before_run.lock().unwrap() = Some(Box::new(move || gate.enter()));
            let router =
                router_with_request_limit(Arc::clone(&service), 1 << 20, REQUEST_LIMIT, true);
            runtime().block_on(async {
                let first = router.clone();
                let first =
                    tokio::spawn(async move { ask(&first, "POST", &[LOCAL, JSON], REQUEST).await });
                arrived(&held).await;

                let second = ask(&router, "POST", &[LOCAL, JSON], REQUEST).await;

                assert_eq!(second.0, 409, "{}", second.1);
                let refusal = decode_operation_refusal(second.1.as_bytes()).expect("a refusal");
                assert_eq!(refusal, WireOperationRefusal::AlreadyRunning);
                assert!(!first.is_finished(), "answered before the run ended");
                held.open();
                let first = first.await.expect("the first request");
                assert_eq!(first.0, 200, "{}", first.1);
                decode_compaction_report(first.1.as_bytes()).expect("a report");
            });
            service.shutdown();
        });
    }

    const BACKUP: &str = r#"{"format_version":3,"label":"nightly"}"#;

    /// A directory for backups, removed on drop.
    struct Root(PathBuf);

    impl Root {
        fn adopted(tag: &str, service: &ExecutionService) -> Root {
            let base = std::env::temp_dir().canonicalize().expect("temporary");
            let path = base.join(format!("grax-{tag}-{}", std::process::id()));
            std::fs::create_dir(&path).expect("create the root");
            service
                .adopt_backup_root(path.clone())
                .expect("adopt the root");
            Root(path)
        }
    }

    impl Drop for Root {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.0));
        }
    }

    /// A probe that notes that an operation ran.
    fn probed(service: &ExecutionService) -> Arc<AtomicBool> {
        let ran = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&ran);
        *service.operator().before_run.lock().unwrap() =
            Some(Box::new(move || seen.store(true, Ordering::SeqCst)));
        ran
    }

    #[test]
    fn a_refused_backup_request_starts_nothing() {
        bounded(|| {
            let (_scratch, service) = hosted("route-no-root", FaultPlan::new());
            let ran = probed(&service);
            let open = router_with_request_limit(Arc::clone(&service), 1 << 20, 64, true);
            let runtime = runtime();
            let refused = |status: u16, body: &str| {
                let answer =
                    runtime.block_on(ask_at(&open, "/admin/backup", "POST", &[LOCAL, JSON], body));
                assert_eq!(answer.0, status, "{body}: {}", answer.1);
                service.operator().join();
                assert!(!ran.load(Ordering::SeqCst), "{body}");
                answer.1
            };

            // No root is configured.
            let answer = refused(409, BACKUP);
            let refusal = decode_operation_refusal(answer.as_bytes()).expect("a refusal");
            assert_eq!(refusal, WireOperationRefusal::NotConfigured);

            let root = Root::adopted("route-refused-root", &service);
            refused(400, r#"{"format_version":3}"#);
            refused(400, r#"{"format_version":3,"label":"a","path":"/tmp"}"#);
            refused(400, r#"{"format_version":3,"label":".."}"#);
            assert_eq!(std::fs::read_dir(&root.0).expect("root").count(), 0);
            service.shutdown();
        });
    }

    #[test]
    fn a_backup_goes_on_when_its_caller_goes_away() {
        bounded(|| {
            let (_scratch, service) = hosted("route-gone", FaultPlan::new());
            let root = Root::adopted("route-gone-root", &service);
            let held = TestGate::new();
            let gate = Arc::clone(&held);
            *service.operator().before_run.lock().unwrap() = Some(Box::new(move || gate.enter()));
            let router = router_with_request_limit(Arc::clone(&service), 1 << 20, 64, true);
            runtime().block_on(async {
                let caller = tokio::spawn(async move {
                    ask_at(&router, "/admin/backup", "POST", &[LOCAL, JSON], BACKUP).await
                });
                arrived(&held).await;
                // The server drops the future of a request whose connection has closed.
                caller.abort();
                assert!(caller.await.expect_err("dropped").is_cancelled());
            });
            held.open();
            service.operator().join();

            drop(Database::open(root.0.join("nightly")).expect("the backup opens"));
            let router = router_with_request_limit(Arc::clone(&service), 1 << 20, 64, true);
            let next = runtime().block_on(ask(&router, "POST", &[LOCAL, JSON], REQUEST));
            assert_eq!(next.0, 200, "{}", next.1);
            service.shutdown();
        });
    }

    #[test]
    fn a_backup_and_a_compaction_refuse_each_other() {
        bounded(|| {
            let both = [("/admin/compaction", REQUEST), ("/admin/backup", BACKUP)];
            for (held_one, other) in [(both[0], both[1]), (both[1], both[0])] {
                let (_scratch, service) = hosted("route-both", FaultPlan::new());
                let _root = Root::adopted("route-both-root", &service);
                let held = TestGate::new();
                let gate = Arc::clone(&held);
                *service.operator().before_run.lock().unwrap() =
                    Some(Box::new(move || gate.enter()));
                let router = router_with_request_limit(Arc::clone(&service), 1 << 20, 64, true);
                runtime().block_on(async {
                    let first = router.clone();
                    let first = tokio::spawn(async move {
                        ask_at(&first, held_one.0, "POST", &[LOCAL, JSON], held_one.1).await
                    });
                    arrived(&held).await;

                    let second = ask_at(&router, other.0, "POST", &[LOCAL, JSON], other.1).await;

                    assert_eq!(second.0, 409, "{}", second.1);
                    let refusal = decode_operation_refusal(second.1.as_bytes()).expect("a refusal");
                    assert_eq!(refusal, WireOperationRefusal::AlreadyRunning);
                    held.open();
                    let first = first.await.expect("the first request");
                    assert_eq!(first.0, 200, "{}", first.1);
                });
                service.shutdown();
            }
        });
    }

    #[test]
    fn each_refusal_has_its_status() {
        use WireOperationRefusal as Refusal;
        let ages = WireBusyAges {
            writer_age: WireObservedAge::Absent,
            oldest_read_age: WireObservedAge::NotExamined,
        };
        let failed = |code: ErrorCode| Refusal::Failed { code: code.into() };
        for (refusal, status) in [
            (Refusal::InvalidLabel, 400),
            (Refusal::NotConfigured, 409),
            (Refusal::AlreadyRunning, 409),
            (Refusal::DestinationExists, 409),
            (Refusal::BusyScheduler(ages), 429),
            (Refusal::BusyWriter(ages), 429),
            (Refusal::BusyReads(ages), 429),
            (Refusal::WriteQueueFull(ages), 429),
            (Refusal::LimitReached, 504),
            (Refusal::Cancelled, 503),
            (Refusal::ShuttingDown, 503),
            (failed(ErrorCode::IoError), 500),
            (failed(ErrorCode::Busy), 429),
            (failed(ErrorCode::ResourceLimit), 503),
            (failed(ErrorCode::Corruption), 500),
            (failed(ErrorCode::InternalError), 500),
        ] {
            assert_eq!(refusal_status(&refusal).as_u16(), status, "{refusal:?}");
        }
    }

    /// Where a shutdown finds the compaction that a request is waiting for.
    #[derive(Clone, Copy, Debug)]
    enum Found {
        /// Waiting for a read that is open, so before its run.
        BehindARead,
        InItsRun,
    }

    #[test]
    fn a_shutdown_answers_the_request_of_a_running_compaction() {
        bounded(|| {
            shut_down_over(Found::BehindARead);
            shut_down_over(Found::InItsRun);
        });
    }

    fn shut_down_over(found: Found) {
        let plan = FaultPlan::new();
        let (_scratch, service) = hosted("route-shutdown", plan.clone());
        let db = service.db_cell().clone_db();
        let (read, point) = match found {
            Found::BehindARead => (
                Some(db.begin_read().expect("a read")),
                MaintenancePoint::ReadsClosed,
            ),
            Found::InItsRun => (None, MaintenancePoint::InRun),
        };
        drop(db);
        // Reached once the run has been cancelled.
        let commits = TestGate::new();
        service
            .shutdown_coordinator()
            .lifecycle()
            .arm_durable_fault(DurableOp::Commits, Some(Arc::clone(&commits)), false);
        let pause = plan.arm_maintenance_pause(point);
        runtime().block_on(async {
            let listener = Listener::bind_http(Arc::clone(&service), HttpConfig::default())
                .await
                .expect("HTTP binds");
            let address = listener.bound_addr();
            let answer = tokio::task::spawn_blocking(move || post(address));
            let pause = tokio::task::spawn_blocking(move || {
                assert!(pause.wait_until_paused(BOUND), "the run did not arrive");
                pause
            })
            .await
            .expect("the pause");
            // Behind a read the run is let go on, to wait for the read.
            let pause = matches!(found, Found::InItsRun).then_some(pause);
            let shutting = Arc::clone(&service);
            let shutdown =
                tokio::spawn(async move { shutdown_hosted(&shutting, Some(listener), None).await });
            arrived(&commits).await;
            commits.open();
            drop(pause);

            let (status, body) = answer.await.expect("an answer");

            match found {
                Found::BehindARead => {
                    assert_eq!(status, 503, "{body}");
                    let refusal = decode_operation_refusal(body.as_bytes()).expect("a refusal");
                    assert_eq!(refusal, WireOperationRefusal::Cancelled);
                }
                Found::InItsRun => {
                    assert_eq!(status, 200, "{body}");
                    let report = decode_compaction_report(body.as_bytes()).expect("a report");
                    assert!(matches!(report.run_end, WireCompactionEnd::Stopped { .. }));
                }
            }
            drop(read);
            shutdown.await.expect("joined").expect("shutdown runs");
        });
    }

    #[test]
    fn a_shutdown_answers_the_request_of_a_backup_waiting_to_write() {
        bounded(|| {
            let (_scratch, service) = hosted("route-backup-shutdown", FaultPlan::new());
            let root = Root::adopted("route-backup-shutdown-root", &service);
            let db = service.db_cell().clone_db();
            let storage = db.storage().clone();
            drop(db);
            let write = storage.begin_write().expect("a write");
            // Holds the shutdown, once it has cancelled, short of closing the database.
            let commits = TestGate::new();
            service
                .shutdown_coordinator()
                .lifecycle()
                .arm_durable_fault(DurableOp::Commits, Some(Arc::clone(&commits)), false);
            let runtime = runtime();
            let (shutdown,) = runtime.block_on(async {
                let listener = Listener::bind_http(Arc::clone(&service), HttpConfig::default())
                    .await
                    .expect("HTTP binds");
                let address = listener.bound_addr();
                let answer =
                    tokio::task::spawn_blocking(move || post_to(address, "/admin/backup", BACKUP));
                let waiting = storage.clone();
                tokio::task::spawn_blocking(move || {
                    let until = Instant::now() + BOUND;
                    while waiting.write_gate_waiters().foreground == 0 {
                        assert!(Instant::now() < until, "the backup did not queue");
                        std::thread::yield_now();
                    }
                })
                .await
                .expect("queued");
                let shutting = Arc::clone(&service);
                let shutdown =
                    tokio::spawn(
                        async move { shutdown_hosted(&shutting, Some(listener), None).await },
                    );

                // Answered while the write still has the lane.
                let (status, body) = answer.await.expect("an answer");

                assert_eq!(status, 503, "{body}");
                let refusal = decode_operation_refusal(body.as_bytes()).expect("a refusal");
                assert_eq!(refusal, WireOperationRefusal::Cancelled);
                (shutdown,)
            });
            write.rollback();
            drop(storage);
            commits.open();
            let ended = runtime.block_on(shutdown).expect("joined");
            let ended = ended.expect("shutdown runs");
            let released = ended.report.release_status();
            assert!(
                matches!(released, Some(ReleaseStatus::Released { .. })),
                "{released:?}"
            );
            assert_eq!(std::fs::read_dir(&root.0).expect("root").count(), 0);
        });
    }

    #[test]
    fn a_backup_past_its_time_limit_is_answered_limit_reached_and_leaves_nothing() {
        bounded(|| {
            let (_scratch, service) = hosted("route-backup-limit", FaultPlan::new());
            let root = Root::adopted("route-backup-limit-root", &service);
            *service.operator().backup_time_limit.lock().unwrap() = Some(Duration::ZERO);
            let router = router_with_request_limit(Arc::clone(&service), 1 << 20, 64, true);
            let runtime = runtime();

            let (status, body) = runtime.block_on(ask_at(
                &router,
                "/admin/backup",
                "POST",
                &[LOCAL, JSON],
                BACKUP,
            ));
            service.operator().join();

            assert_eq!(status, 504, "{body}");
            let refusal = decode_operation_refusal(body.as_bytes()).expect("a refusal");
            assert_eq!(refusal, WireOperationRefusal::LimitReached);
            assert_eq!(std::fs::read_dir(&root.0).expect("root").count(), 0);
            assert_eq!(
                runtime.block_on(requests_counted(&router)),
                [r#"store_operator_requests_total{operation="backup",outcome="failed"} 1"#]
            );
            service.shutdown();
        });
    }

    #[test]
    fn a_compaction_goes_on_once_its_client_has_closed_the_connection() {
        bounded(|| {
            use std::io::{Read, Write};

            let plan = FaultPlan::new();
            let (_scratch, service) = hosted("route-closed", plan.clone());
            let pause = plan.arm_maintenance_pause(MaintenancePoint::InRun);
            let router = router_with_request_limit(Arc::clone(&service), 1 << 20, 64, true);
            let runtime = runtime();
            let listener = runtime
                .block_on(Listener::bind_http(
                    Arc::clone(&service),
                    HttpConfig::default(),
                ))
                .expect("HTTP binds");
            let mut client = std::net::TcpStream::connect(listener.bound_addr()).expect("connect");
            client.set_read_timeout(Some(BOUND)).expect("timeout");
            write!(
                client,
                "POST /admin/compaction HTTP/1.1\r\nHost: localhost\r\n\
                 Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{REQUEST}",
                REQUEST.len()
            )
            .expect("send");
            // The listener is served by the runtime, which has to run for the request to arrive.
            let pause = runtime.block_on(async {
                tokio::task::spawn_blocking(move || {
                    assert!(pause.wait_until_paused(BOUND), "the run did not arrive");
                    pause
                })
                .await
                .expect("the pause")
            });

            client.shutdown(std::net::Shutdown::Write).expect("close");
            // The server lets the connection go, unanswered, while the run is still held.
            let answered = runtime.block_on(async {
                tokio::task::spawn_blocking(move || {
                    let mut answered = Vec::new();
                    client.read_to_end(&mut answered).map(|_| answered)
                })
                .await
                .expect("the client")
            });
            assert_eq!(answered.expect("closed"), b"");
            pause.release();
            service.operator().join();

            assert_eq!(
                runtime.block_on(requests_counted(&router)),
                [r#"store_operator_requests_total{operation="compaction",outcome="succeeded"} 1"#]
            );
            let (status, body) = runtime.block_on(ask(&router, "POST", &[LOCAL, JSON], REQUEST));
            assert_eq!(status, 200, "{body}");
            drop(listener);
            service.shutdown();
        });
    }

    /// Samples of the request counter as one scrape of `router` gives them.
    async fn requests_counted(router: &Router) -> Vec<String> {
        let (status, text) = ask_at(router, "/metrics", "GET", &[LOCAL], "").await;
        assert_eq!(status, 200, "{text}");
        let mut counted: Vec<String> = text
            .lines()
            .filter(|line| line.starts_with("store_operator_requests_total{"))
            .filter(|line| !line.ends_with(" 0"))
            .map(str::to_owned)
            .collect();
        counted.sort();
        counted
    }

    #[test]
    fn a_scrape_counts_what_the_routes_answered() {
        bounded(|| {
            // No writer may queue, so a backup that finds the lane taken is busy at once.
            let limits = WriteLimits {
                max_write_waiters: 0,
                ..WriteLimits::default()
            };
            let (_scratch, service) = hosted_with("route-scrape", FaultPlan::new(), limits);
            let _root = Root::adopted("route-scrape-root", &service);
            let db = service.db_cell().clone_db();
            let storage = db.storage().clone();
            drop(db);
            let router = router_with_request_limit(Arc::clone(&service), 1 << 20, 64, true);
            let runtime = runtime();
            let backup = |label: &str| {
                let body = format!(r#"{{"format_version":3,"label":"{label}"}}"#);
                let answer = runtime.block_on(ask_at(
                    &router,
                    "/admin/backup",
                    "POST",
                    &[LOCAL, JSON],
                    &body,
                ));
                // The answer comes before the operation has ended.
                service.operator().join();
                answer
            };

            let made = backup("first");
            assert_eq!(made.0, 200, "{}", made.1);
            let refused = backup("first");
            assert_eq!(refused.0, 409, "{}", refused.1);
            let write = storage.begin_write().expect("a write");
            let busy = backup("second");
            assert_eq!(busy.0, 429, "{}", busy.1);
            let refusal = decode_operation_refusal(busy.1.as_bytes()).expect("a refusal");
            let code = ErrorCode::Busy.into();
            assert_eq!(refusal, WireOperationRefusal::Failed { code });
            write.rollback();

            assert_eq!(
                runtime.block_on(requests_counted(&router)),
                [
                    r#"store_operator_requests_total{operation="backup",outcome="busy"} 1"#,
                    r#"store_operator_requests_total{operation="backup",outcome="refused"} 1"#,
                    r#"store_operator_requests_total{operation="backup",outcome="succeeded"} 1"#,
                ]
            );
            drop(storage);
            service.shutdown();
        });
    }

    /// Wait, off the runtime's thread, until something is held at `gate`.
    async fn arrived(gate: &Arc<TestGate>) {
        let gate = Arc::clone(gate);
        tokio::task::spawn_blocking(move || gate.wait_until_arrived())
            .await
            .expect("arrived");
    }

    /// One request over a socket: its status and body.
    fn post(address: std::net::SocketAddr) -> (u16, String) {
        post_to(address, "/admin/compaction", REQUEST)
    }

    fn post_to(address: std::net::SocketAddr, path: &str, body: &str) -> (u16, String) {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(address).expect("connect");
        let patient = Duration::from_secs(30);
        stream.set_read_timeout(Some(patient)).expect("timeout");
        let request = format!(
            "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).expect("write");
        let mut answer = String::new();
        stream.read_to_string(&mut answer).expect("read");
        let (head, body) = answer.split_once("\r\n\r\n").expect("a whole head");
        let status = head.split(' ').nth(1).expect("status");
        (status.parse().expect("status number"), body.to_owned())
    }
}
