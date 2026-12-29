//! The caller-runtime shutdown bridge: a listener-free public trigger plus the shutdown-and-
//! listener-join bridge (Phase 5 Slices 20.2-S3t, S4d).
//!
//! This is the first crate-level orchestration API that ties the service's synchronous D7 shutdown
//! coordinator ([`crate::service::ExecutionService::shutdown`]) to the separately owned, asynchronous
//! HTTP/gRPC listener serve tasks ([`crate::listener::HttpListenerJoin`] /
//! [`crate::grpc::GrpcListenerJoin`], from Slices 20.2-S3j/S3k). Design decision (the
//! caller-runtime bridge): `StopListeners` signals only; this module
//! awaits HTTP/gRPC listener joins asynchronously, OUTSIDE the coordinator's own call stack. No
//! coordinator action ever blocks the caller's current-thread runtime.
//!
//! Deliberately its own module rather than living on `ExecutionService`/in `service.rs` (which would
//! import HTTP/gRPC task/error types into the transport-neutral service module) or in `listener.rs`/
//! `grpc.rs` (which would make one transport module own the other's orchestration). Neither the service
//! nor either listener module depends back on this one — dependency direction stays one-way.
//!
//! Public here are the listener-free trigger [`shutdown`], and [`shutdown_hosted`] with its
//! [`HostedShutdown`] and [`HostedShutdownError`], for a host that serves through [`Listener`]. The
//! older bridge ([`shutdown_and_join`]), its outcome and error types and the raw join wrappers stay
//! `pub(crate)`.

use std::sync::Arc;
use std::time::Duration;

use crate::grpc::{GrpcListenerError, GrpcListenerJoin};
use crate::lifecycle::{ShutdownReport, ShutdownResult, ShutdownStatus};
use crate::listener::{HttpListenerJoin, Listener, ListenerError, ListenerOutcome};
use crate::service::ExecutionService;

/// The HTTP listener task's completion: the outer [`tokio::task::JoinError`] preserves Tokio
/// cancellation/panic information, the inner `Result` preserves the transport's own [`ListenerError`].
/// Named only for readability here — the shape is unchanged from [`HttpListenerJoin::join`].
pub(crate) type HttpListenerCompletion = Result<Result<(), ListenerError>, tokio::task::JoinError>;

/// The gRPC listener task's completion, mirroring [`HttpListenerCompletion`] exactly.
pub(crate) type GrpcListenerCompletion =
    Result<Result<(), GrpcListenerError>, tokio::task::JoinError>;

/// The bridge's successful outcome: the coordinator's real terminal result plus each provided
/// listener's real completion. `http`/`grpc` are `None` iff the caller passed `None` for that
/// transport — a pure-embedded/no-listener deployment is a valid shape, not an error. A
/// `ShutdownResult::Failed(..)` is still a completed coordinator result (the coordinator attempted all
/// nine D7 slots, including listener signaling), so it is carried here, never treated as a bridge error.
///
/// Every field here is read by this module's own test, but only through `shutdown_and_join` — itself
/// unreachable in the plain (non-test) library target until a future P6 host calls it.
pub(crate) struct ShutdownAndJoinOutcome {
    #[allow(dead_code)]
    // read only via the #[cfg(test)]-only bridge call site; a future P6 host reads it too
    pub(crate) shutdown: ShutdownResult,
    #[allow(dead_code)]
    // read only via the #[cfg(test)]-only bridge call site; a future P6 host reads it too
    pub(crate) http: Option<HttpListenerCompletion>,
    #[allow(dead_code)]
    // read only via the #[cfg(test)]-only bridge call site; a future P6 host reads it too
    pub(crate) grpc: Option<GrpcListenerCompletion>,
}

/// The bridge's only error case: the `spawn_blocking` task running the synchronous coordinator itself
/// failed to complete (cancelled or panicked) — categorically different from `ShutdownResult::Failed`,
/// since here the coordinator closure never returned a `ShutdownResult` at all. `http`/`grpc` retain
/// whichever joins the caller provided, still fully owned and unconsumed: this bridge never detaches a
/// caller's listener-completion ownership by dropping a live `JoinHandle`, independently signals
/// `StopListeners`, or guesses that D7 slot 1 ran. The caller decides what to do with the returned
/// joins (e.g. await them directly, knowing shutdown may not have been signaled).
///
/// This branch is deliberately never exercised, even by this module's own test (the success-path
/// test does not manufacture a `spawn_blocking` panic/cancellation merely to reach it — S3e/lifecycle
/// tests already own that panic/action-failure matrix). Its fields are therefore compiled and
/// structurally preserved but unread by anything in-crate; a future P6 host is this seam's real reader.
pub(crate) struct ShutdownTaskJoinError {
    #[allow(dead_code)]
    // unread anywhere in-crate by design (see the struct doc); a future P6 host reads it
    pub(crate) source: tokio::task::JoinError,
    #[allow(dead_code)]
    // unread anywhere in-crate by design (see the struct doc); a future P6 host reads it
    pub(crate) http: Option<HttpListenerJoin>,
    #[allow(dead_code)]
    // unread anywhere in-crate by design (see the struct doc); a future P6 host reads it
    pub(crate) grpc: Option<GrpcListenerJoin>,
}

/// The approved minimal public shutdown facade (Phase 5 Slice 20.2-S4d): run `service`'s complete
/// synchronous D7 shutdown coordinator on Tokio's blocking pool, then — only after that call returns
/// — project the coordinator's immutable terminal [`ShutdownReport`]. Takes no listener join, awaits
/// no listener task, and does not expose [`shutdown_and_join`]'s internal outcome/error types. A
/// caller that also owns real HTTP/gRPC listener tasks runs `serve_http`/`serve_grpc` on its own
/// `tokio::spawn` tasks and awaits them independently — this function's signature does not change to
/// accommodate that.
///
/// Mirrors [`shutdown_and_join`]'s exact `spawn_blocking` step: never call
/// [`ExecutionService::shutdown`] directly on the async task's own thread. A coordinator action
/// failure is still a successfully completed blocking task, so it surfaces as
/// `Ok(ShutdownReport { status: Failed, .. })`; only the blocking task itself failing to complete
/// (panicked/cancelled) is `Err(tokio::task::JoinError)`.
///
/// The coordinator needs a free thread of the blocking pool, which reads also use. No deadline,
/// that of the reader drain included, runs while it waits for one, so size the pool above
/// `max_read_concurrency`.
///
/// # Panics
///
/// Outside a Tokio runtime, or if the blocking pool has no thread and cannot start one.
pub async fn shutdown(
    service: Arc<ExecutionService>,
) -> Result<ShutdownReport, tokio::task::JoinError> {
    let report_service = Arc::clone(&service);
    tokio::task::spawn_blocking(move || service.shutdown()).await?;
    Ok(report_service
        .shutdown_coordinator()
        .project_shutdown_report())
}

/// What a hosted shutdown and its listeners came to.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct HostedShutdown {
    pub report: ShutdownReport,
    /// `None` if no HTTP listener was given.
    pub http: Option<ListenerOutcome>,
    /// `None` if no gRPC listener was given.
    pub grpc: Option<ListenerOutcome>,
}

impl HostedShutdown {
    /// Whether the shutdown did everything and every listener given to it stopped.
    pub fn clean(&self) -> bool {
        self.report.status() == ShutdownStatus::Stopped
            && [self.http, self.grpc]
                .into_iter()
                .flatten()
                .all(|outcome| outcome == ListenerOutcome::Stopped)
    }
}

/// The task running the shutdown did not finish, so there is no report. The listeners come back.
///
/// [`shutdown`] on the same service runs the shutdown if it never started; otherwise it returns its
/// report, in which steps may be [`NotRun`](crate::StepOutcome::NotRun).
///
/// `Debug` leaves out the task's failure. [`source`](std::error::Error::source) gives it, and it
/// can carry the text of a panic.
#[non_exhaustive]
pub struct HostedShutdownError {
    pub http: Option<Listener>,
    pub grpc: Option<Listener>,
    source: tokio::task::JoinError,
}

impl std::fmt::Debug for HostedShutdownError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HostedShutdownError")
            .field("http", &self.http)
            .field("grpc", &self.grpc)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Display for HostedShutdownError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the shutdown task did not finish")
    }
}

impl std::error::Error for HostedShutdownError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// Shut `service` down as [`shutdown`] does, then wait for its listeners to stop. Both get the
/// same deadline, [`ShutdownDeadlines::transport_join`](crate::ShutdownDeadlines) after the
/// shutdown returns; a service started with [`ExecutionService::start`] gets its default. The
/// connections of a listener still serving then are closed as they are, with what they are working
/// on unanswered; the listener is not waited for again.
///
/// The service is only borrowed: whatever it still holds, it holds when the report arrives.
/// The first poll only queues the shutdown on the blocking pool. From then on, dropping the call
/// does not stop it, as long as the runtime lives until a thread has taken it: a runtime shut down
/// before that cancels it, and [`shutdown`] must then be called again on another runtime. Dropping
/// the call also gives up the listeners passed to it: a second call returns the report but cannot
/// join them.
///
/// As [`shutdown`] does, this needs a free thread of the blocking pool, which reads also use. The
/// reader drain deadline has not started while it waits for one, so size the pool above
/// `max_read_concurrency`.
///
/// # Panics
///
/// - With a listener, on a runtime without its timer enabled. It panics before anything is shut
///   down.
/// - Outside a Tokio runtime, or if the blocking pool has no thread and cannot start one.
pub async fn shutdown_hosted(
    service: &Arc<ExecutionService>,
    http: Option<Listener>,
    grpc: Option<Listener>,
) -> Result<HostedShutdown, Box<HostedShutdownError>> {
    if http.is_some() || grpc.is_some() {
        // The joins need the timer, and making a sleep panics without one: find out now, not once
        // the database has closed. It is not awaited, so the first poll starts the shutdown.
        drop(tokio::time::sleep(Duration::ZERO));
    }
    let report = match shutdown(Arc::clone(service)).await {
        Ok(report) => report,
        Err(source) => return Err(Box::new(HostedShutdownError { http, grpc, source })),
    };
    let limit = service
        .hosted_options()
        .unwrap_or_default()
        .deadlines
        .transport_join;
    let deadline = (tokio::time::Instant::now() + limit).into_std();
    let http = match http {
        Some(listener) => Some(listener.join_until(deadline).await),
        None => None,
    };
    let grpc = match grpc {
        Some(listener) => Some(listener.join_until(deadline).await),
        None => None,
    };
    if [http, grpc].contains(&Some(ListenerOutcome::TimedOut)) {
        service.listener_control().cut();
    }
    Ok(HostedShutdown { report, http, grpc })
}

/// Run `service`'s complete synchronous D7 shutdown coordinator on Tokio's blocking pool, then —
/// only after that coordinator invocation returns a real [`ShutdownResult`] — asynchronously await
/// every listener join the caller already owns. Never stores `http`/`grpc` anywhere (not in
/// `ExecutionService`, `StopListeners`, the coordinator, an adapter, or router/service state): the
/// caller retains ownership and passes it in here.
///
/// The one required sequence (Phase 5 Slice 20.2-S3t):
///
/// 1. Offload [`ExecutionService::shutdown`] with [`tokio::task::spawn_blocking`] — never call it
///    directly on the async task's own thread, and never use `block_in_place` (invalid on the
///    current-thread runtime every test/host here uses; `spawn_blocking` needs only Tokio's `rt`
///    feature and works correctly on a current-thread runtime by spawning a dedicated blocking-pool
///    thread).
/// 2. Await that blocking handle FIRST. By the time it resolves, every D7 action has been attempted —
///    including slot 1's `signal_stop()` — so every listener's serve task has already been asked to
///    stop before its join is ever awaited here.
/// 3. Only then consume the provided listener joins, HTTP then gRPC. Sequential awaits do not serialize
///    listener execution (both tasks keep running independently regardless of await order) — they only
///    serialize this function's own OBSERVATION of two already-running tasks. Do not add `tokio::join!`
///    or any other concurrency purely for cosmetic reasons.
///
/// A listener's completion never mutates `ShutdownResult` or lifecycle state — coordinator terminal
/// truth and transport completion truth stay separate fields of the returned outcome. This function
/// creates no runtime, OS thread directly, channel, timeout, retry, or abort; it borrows the caller's
/// already-entered Tokio runtime and its existing blocking pool.
#[allow(dead_code)] // crate-level host seam; exercised end-to-end in S3t, external host deferred to P6
pub(crate) async fn shutdown_and_join(
    service: Arc<ExecutionService>,
    http: Option<HttpListenerJoin>,
    grpc: Option<GrpcListenerJoin>,
) -> Result<ShutdownAndJoinOutcome, ShutdownTaskJoinError> {
    let shutdown = match tokio::task::spawn_blocking(move || service.shutdown()).await {
        Ok(shutdown) => shutdown,
        Err(source) => return Err(ShutdownTaskJoinError { source, http, grpc }),
    };

    let http = match http {
        Some(join) => Some(join.join().await),
        None => None,
    };
    let grpc = match grpc {
        Some(join) => Some(join.join().await),
        None => None,
    };

    Ok(ShutdownAndJoinOutcome {
        shutdown,
        http,
        grpc,
    })
}

#[cfg(test)]
mod phase5_tests {
    use super::*;

    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpStream};
    use std::time::Duration;

    use crate::grpc::{spawn_grpc_listener, GrpcConfig};
    use crate::http::DEFAULT_MAX_REQUEST_BYTES;
    use crate::lifecycle::{
        Lifecycle, LifecycleState, ShutdownStep, ShutdownStepOutcome, TestEvent, WorkClass,
    };
    use crate::listener::{spawn_http_listener, HttpConfig};
    use crate::read_executor::{CapLatch, TestHook};
    use crate::writer::WriterHook;
    use crate::ServerConfig;
    use grax::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_wire::{to_json, WireExecutionMode, WireFramingPreference, WireRequest, WIRE_VERSION};

    const FAILSAFE: Duration = Duration::from_secs(10);

    struct TemporaryDatabase(Option<OwnedTemporaryDatabase<Database>>);

    impl TemporaryDatabase {
        fn create(tag: &str) -> Self {
            let cleanup = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("runtime-bridge-{tag}")).unwrap(),
            );
            Self(Some(
                OwnedTemporaryDatabase::create(&cleanup, |path| Database::create(path))
                    .expect("create db"),
            ))
        }
    }

    impl std::ops::Deref for TemporaryDatabase {
        type Target = Database;

        fn deref(&self) -> &Self::Target {
            self.0.as_ref().unwrap().handle()
        }
    }

    impl Drop for TemporaryDatabase {
        fn drop(&mut self) {
            let Some(owned) = self.0.take() else {
                return;
            };
            let result = owned.close();
            if !std::thread::panicking() {
                result.expect("close temporary database");
            }
        }
    }

    /// A minimal RAII guard that opens `hold` on drop (including on an unwinding panic), mirroring
    /// `listener::phase5_tests::OpenOnDrop`/`grpc::phase5_tests::OpenOnDrop` — a failed assertion between arming the
    /// held request and releasing it must never strand the blocking-pool client thread or either
    /// spawned listener task.
    struct OpenOnDrop<'a>(&'a CapLatch);
    impl Drop for OpenOnDrop<'_> {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    /// The raw HTTP/1.1 bytes for one `POST /query` executing a trivial literal read
    /// (`RETURN 1 AS n`, no data dependency), with a correct `Content-Length` and `Connection: close`
    /// so a blocking `read_to_end` client observes a clean EOF after exactly one response.
    fn post_query_request_bytes() -> Vec<u8> {
        let request = WireRequest {
            query_handle: grax_wire::WireQueryHandle::from_bytes([1; 16]),
            requested_deadline: None,
            statement: "RETURN 1 AS n".to_owned(),
            params: Default::default(),
            mode: WireExecutionMode::Read,
            framing: WireFramingPreference::Json,
            format_version: WIRE_VERSION,
        };
        let body = to_json(&request).expect("encode request");
        format!(
            "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
        .into_bytes()
    }

    /// Probe-bind a free loopback port for the named acceptance test. **Fails closed**: a denied or
    /// otherwise failed probe bind fails `test` and is never downgraded to a skip. `avoid_port`
    /// re-probes away from an already-claimed port so the two transports never collide on a
    /// just-released ephemeral port (mirrors `grpc::phase5_tests::probe_bind_required`).
    fn probe_bind_required(test: &str, label: &str, avoid_port: Option<u16>) -> SocketAddr {
        loop {
            let addr =
                require_probe_bind(std::net::TcpListener::bind(("127.0.0.1", 0)), test, label);
            if Some(addr.port()) != avoid_port {
                return addr;
            }
        }
    }

    /// The decision point for [`probe_bind_required`], separate so a synthetic error can drive it. Every
    /// `Err` panics with the fatal marker and the test's own name; there is no branch that yields a skip.
    fn require_probe_bind(
        result: std::io::Result<std::net::TcpListener>,
        test: &str,
        label: &str,
    ) -> SocketAddr {
        match result {
            Ok(listener) => listener.local_addr().expect("probe local_addr"),
            Err(e) => panic!(
                "{test}: HARD ACCEPTANCE FAILURE -- the {label} probe bind failed ({e}); a denied bind \
                 fails the row and is never a skip"
            ),
        }
    }

    /// The shutdown-bridge row fails closed: a denied or failed probe bind, driven through the real decision helper with
    /// the row's own name, fails the row with the fatal marker and its name; and the row's own body still
    /// probes through [`probe_bind_required`] under that name with no skip pattern.
    #[test]
    fn probe_bind_denial_fails_the_row_through_the_real_decision_helper() {
        let test = "shutdown_bridge_runs_coordinator_then_joins_both_listeners";
        for kind in [
            std::io::ErrorKind::PermissionDenied,
            std::io::ErrorKind::AddrInUse,
        ] {
            let payload = std::panic::catch_unwind(|| {
                let _ = require_probe_bind(Err(std::io::Error::from(kind)), test, "HTTP");
            })
            .expect_err("a failed probe bind must fail the row, not skip");
            let text = payload
                .downcast_ref::<String>()
                .cloned()
                .unwrap_or_else(|| "<non-string panic payload>".to_owned());
            assert!(
                text.contains("HARD ACCEPTANCE FAILURE") && text.contains(test),
                "{kind:?} must fail with the marker and the row's name, got: {text}"
            );
        }
        let source = include_str!("runtime_bridge.rs");
        let header = format!("async fn {test}() {{\n");
        let start = source.find(&header).expect("the acceptance test exists") + header.len();
        let body = &source[start..];
        let end = body.find("\n    }\n").expect("the test body ends");
        let code: String = body[..end]
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        let compact: String = code.split_whitespace().collect();
        for label in ["HTTP", "gRPC"] {
            assert!(
                compact.contains(&format!("probe_bind_required(\"{test}\",\"{label}\",")),
                "the {label} probe no longer goes through probe_bind_required"
            );
        }
        for banned in [
            "SKIP",
            "PermissionDenied",
            "TcpListener::bind",
            "/*",
            "return;",
            "None => return",
            "Err(_) => return",
            "Err(e) => return",
        ] {
            assert!(
                !code.contains(banned),
                "{test} must not contain `{banned}`: a skip branch, an early exit or a raw probe"
            );
        }
    }

    /// The outcome of one post-join closure-probe attempt: never treat a timeout as
    /// evidence either way.
    enum ProbeAttempt {
        /// A definitive signal that acceptance is closed: a connect-time refusal/reset/abort/broken
        /// pipe.
        Refused,
        /// A fresh TCP connection still succeeded. Because both listener tasks have already joined by
        /// the time this probe runs, this is never closure evidence — retry within the bounded cap.
        /// A successful TCP connection calls for another attempt; it does not establish closure.
        /// Only a refusal is evidence of closure.
        ValidResponse,
        /// Neither of the above: a connect timeout/`WouldBlock` or any other unclassified error. This
        /// is silence, not evidence, and must never stand in for a refusal.
        Inconclusive(String),
    }

    fn is_definitive_refusal(kind: std::io::ErrorKind) -> bool {
        matches!(
            kind,
            std::io::ErrorKind::ConnectionRefused
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::BrokenPipe
        )
    }

    fn classify_connect_probe(addr: SocketAddr) -> ProbeAttempt {
        match TcpStream::connect(addr) {
            Ok(_) => ProbeAttempt::ValidResponse,
            Err(e) if is_definitive_refusal(e.kind()) => ProbeAttempt::Refused,
            Err(e) => ProbeAttempt::Inconclusive(format!("connect: {e}")),
        }
    }

    /// A bounded retry-until-refused loop: stops at the first definitive refusal, panics
    /// immediately on any `Inconclusive` result (never folds a timeout into a refusal), and panics if
    /// the fixed attempt cap is exhausted without ever observing a definitive refusal.
    fn probe_until_refused(label: &str, addr: SocketAddr) {
        const MAX_ATTEMPTS: usize = 500;
        for attempt in 0..MAX_ATTEMPTS {
            match classify_connect_probe(addr) {
                ProbeAttempt::Refused => return,
                ProbeAttempt::ValidResponse => {}
                ProbeAttempt::Inconclusive(reason) => panic!(
                    "{label} post-join probe attempt {attempt} produced no definitive evidence of \
                     refusal (a timeout or unclassified error is not evidence that acceptance \
                     closed): {reason}"
                ),
            }
        }
        panic!(
            "{label}: the bounded post-join retry-until-refused probe exhausted {MAX_ATTEMPTS} \
             attempts without observing a definitive refusal"
        );
    }

    /// The first caller-facing proof
    /// that composes S3e's coordinator single flight (A5), S3s's real nine-action D7 trace (A6), and
    /// S3j/S3k's separately owned HTTP/gRPC listener joins (A8) through this module's own bridge —
    /// never `ExecutionService::shutdown()` called directly, and never a synthetic/injected action
    /// table.
    #[tokio::test(flavor = "current_thread")]
    async fn shutdown_bridge_runs_coordinator_then_joins_both_listeners() {
        let db = TemporaryDatabase::create("bridge-reader-drain");

        // The held request parks BEFORE columns are published over HTTP (mirrors
        // `listener::phase5_tests::http_listener_graceful_stop_drains_then_joins`), so its registration is
        // live for the entire hold. Left CLOSED and released via a panic-safe RAII guard constructed
        // before any fallible step.
        let (pre_columns_tx, pre_columns_rx) = std::sync::mpsc::channel::<()>();
        let pre_columns_hold = Arc::new(CapLatch::new(pre_columns_tx));
        let _release_guard = OpenOnDrop(&pre_columns_hold);

        let mut read_hook = TestHook::default();
        read_hook.pre_columns_hold = Some(Arc::clone(&pre_columns_hold));

        // The hook-wired lifecycle observes the REAL default coordinator's own events (mirrors S3s):
        // `start_with_test_hooks_and_lifecycle` still selects `default_shutdown_coordinator`, never a
        // substitute table.
        let (lifecycle_events_tx, lifecycle_events_rx) = std::sync::mpsc::channel::<TestEvent>();
        let lifecycle = Lifecycle::new_with_test_event_sender(lifecycle_events_tx);

        let service = ExecutionService::start_with_test_hooks_and_lifecycle(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
            lifecycle,
        )
        .expect("service starts");

        let http_addr = probe_bind_required(
            "shutdown_bridge_runs_coordinator_then_joins_both_listeners",
            "HTTP",
            None,
        );
        let grpc_addr = probe_bind_required(
            "shutdown_bridge_runs_coordinator_then_joins_both_listeners",
            "gRPC",
            Some(http_addr.port()),
        );

        let http_cfg = HttpConfig {
            bind_addr: http_addr,
            allow_insecure_remote: false,
            max_response_bytes: 1_000_000,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
        };
        let grpc_cfg = GrpcConfig {
            bind_addr: grpc_addr,
            ..GrpcConfig::default()
        };

        // Eager startup (S3j/S3k): each bind completes and each non-async builder subscribes before
        // spawning, so a successful return proves two ready sockets without a readiness sleep/retry.
        let http_join = spawn_http_listener(Arc::clone(&service), http_cfg)
            .await
            .expect("the HTTP listener binds and starts");
        let grpc_join = spawn_grpc_listener(Arc::clone(&service), grpc_cfg)
            .await
            .expect("the gRPC listener binds and starts");

        // --- Admit and hold one real HTTP request. ---
        let request_bytes = post_query_request_bytes();
        let client = tokio::task::spawn_blocking(move || {
            let mut stream =
                TcpStream::connect(http_addr).expect("connect to the spawned listener");
            stream
                .set_read_timeout(Some(Duration::from_secs(30)))
                .expect("set read timeout");
            stream.write_all(&request_bytes).expect("write the request");
            stream.flush().expect("flush the request");
            let mut buf = Vec::new();
            // `Connection: close` makes hyper close the socket after the full response, so
            // `read_to_end` returns cleanly at EOF once (and only once) the held drive is released.
            stream.read_to_end(&mut buf).expect("read the response");
            buf
        });

        // The arrival — not elapsed time — proves the request is admitted, registered, and parked.
        tokio::task::spawn_blocking(move || {
            pre_columns_rx
                .recv()
                .expect("the held request arrives at the pre-columns latch")
        })
        .await
        .expect("the blocking-pool arrival wait joins");

        assert_eq!(
            service
                .shutdown_coordinator()
                .lifecycle()
                .registered_work_count(WorkClass::Reader),
            1,
            "the held HTTP read is the sole live Reader registration"
        );

        // --- Drive the real bridge: one call owns both listener joins, a concurrent
        // second call owns neither, proving the pure-embedded/no-listener shape is valid. Do not
        // assume which becomes coordinator leader. ---
        let join_owning_bridge = tokio::spawn(shutdown_and_join(
            Arc::clone(&service),
            Some(http_join),
            Some(grpc_join),
        ));
        let no_join_bridge = tokio::spawn(shutdown_and_join(Arc::clone(&service), None, None));

        // Consume lifecycle events until the production wait genuinely parks at the Reader drain —
        // `ClassWaitParked(Reader)` fires only from inside the real predicate loop, under the state
        // lock, immediately before `Condvar::wait` (never merely because slot 6 was entered).
        let lifecycle_events_rx = tokio::task::spawn_blocking(move || loop {
            match lifecycle_events_rx.recv_timeout(FAILSAFE) {
                Ok(TestEvent::ClassWaitParked(WorkClass::Reader)) => return lifecycle_events_rx,
                Ok(_other) => continue,
                Err(_) => panic!(
                    "timed out waiting for TestEvent::ClassWaitParked(Reader): the production \
                         wait_for_class_drained call must genuinely park"
                ),
            }
        })
        .await
        .expect("the blocking-pool event wait joins");
        drop(lifecycle_events_rx);

        // At this checkpoint: the service is Draining, the barrier trace is exactly the completed
        // prefix through slot 5 (no slot-6 barrier yet), and the held request remains registered —
        // proof the real synchronous coordinator is genuinely blocked while this current-thread
        // runtime remains free to run the test and both listener tasks.
        {
            let coordinator_lifecycle = service.shutdown_coordinator().lifecycle();
            assert_eq!(coordinator_lifecycle.state(), LifecycleState::Draining);
            assert_eq!(
                coordinator_lifecycle.registered_work_count(WorkClass::Reader),
                1
            );
            let barriers = service.shutdown_coordinator().barriers();
            let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
            assert_eq!(
                steps,
                ShutdownStep::ALL[..5].to_vec(),
                "only slots 1-5 may be recorded while DrainReaders is still blocked"
            );
            assert!(barriers
                .iter()
                .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));
        }

        // --- Release and require the held request to reach a definitive terminal, then await both
        // bridge tasks. ---
        //
        // `run_shutdown` fires every registered work item's `CancellationToken` (`cancel_registered_work`)
        // near slot 3, strictly before `ClassWaitParked(Reader)` can fire from slot 6's wait — already
        // observed above — so by the time this latch opens, the held read's cancellation is already
        // pending. The parked drive cannot observe it until unblocked; opening the latch is exactly that
        // unblock, so the deterministic outcome is a `Cancelled` terminal (`ErrorCode::Cancelled` → HTTP
        // 503), not a normal `200` completion. This still proves the drain: the connection reaches a
        // real, complete terminal response rather than hanging.
        pre_columns_hold.open();

        let response = client.await.expect("the blocking client task joins");
        let status_line = String::from_utf8_lossy(&response)
            .lines()
            .next()
            .unwrap_or_default()
            .to_owned();
        assert!(
            status_line.contains("503"),
            "the pre-signal admitted request must reach the deterministic post-cancellation terminal \
             after release, got {status_line:?}"
        );

        let join_owning_outcome = match join_owning_bridge
            .await
            .expect("the join-owning bridge task itself joins")
        {
            Ok(outcome) => outcome,
            Err(_) => panic!(
                "the join-owning bridge must complete via the normal coordinator-completed path, \
                 never the spawn_blocking JoinError path"
            ),
        };
        let no_join_outcome = match no_join_bridge
            .await
            .expect("the no-join bridge task itself joins")
        {
            Ok(outcome) => outcome,
            Err(_) => panic!(
                "the no-join bridge must complete via the normal coordinator-completed path, never \
                 the spawn_blocking JoinError path"
            ),
        };

        // --- Assert every result layer and the exact trace. ---
        assert_eq!(join_owning_outcome.shutdown, ShutdownResult::Stopped);
        match join_owning_outcome.http {
            Some(Ok(Ok(()))) => {}
            other => panic!(
                "expected the HTTP listener's outer Tokio join and inner transport result to both \
                 succeed, got {other:?}"
            ),
        }
        match join_owning_outcome.grpc {
            Some(Ok(Ok(()))) => {}
            other => panic!(
                "expected the gRPC listener's outer Tokio join and inner transport result to both \
                 succeed, got {other:?}"
            ),
        }

        assert_eq!(no_join_outcome.shutdown, ShutdownResult::Stopped);
        assert!(
            no_join_outcome.http.is_none(),
            "the no-join bridge call must report None for the HTTP slot"
        );
        assert!(
            no_join_outcome.grpc.is_none(),
            "the no-join bridge call must report None for the gRPC slot"
        );

        assert_eq!(
            join_owning_outcome.shutdown, no_join_outcome.shutdown,
            "both bridge calls must observe the identical single-flight coordinator result"
        );

        let coordinator_lifecycle = service.shutdown_coordinator().lifecycle();
        assert_eq!(coordinator_lifecycle.state(), LifecycleState::Stopped);
        let barriers = service.shutdown_coordinator().barriers();
        let steps: Vec<_> = barriers.iter().map(|barrier| barrier.step).collect();
        assert_eq!(steps, ShutdownStep::ALL.to_vec());
        assert!(barriers
            .iter()
            .all(|barrier| barrier.outcome == ShutdownStepOutcome::Completed));

        // --- Definitive post-join closure probes: only now, after both joins have
        // actually resolved, is a fresh connection attempt deterministically refused. ---
        tokio::task::spawn_blocking(move || probe_until_refused("HTTP", http_addr))
            .await
            .expect("the bounded HTTP post-join refusal probe joins");
        tokio::task::spawn_blocking(move || probe_until_refused("gRPC", grpc_addr))
            .await
            .expect("the bounded gRPC post-join refusal probe joins");

        drop(service);
    }
}

#[cfg(test)]
mod hosted_tests {
    use super::*;

    use std::future::Future as _;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    use grax::Database;
    use grax_storage::path_is_claimed_for_test;
    use grax_testkit::{TemporaryCleanupAuthority, TemporaryDatabaseTarget};

    use crate::hosted::bounded;
    use crate::lifecycle::{DurableOp, FaultPoint, ShutdownStep, TestGate};
    use crate::{HostedOptions, ReleaseStatus, ServerConfig};

    const LIMIT: Duration = Duration::from_secs(30);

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

    struct OpenGate(Arc<TestGate>);

    impl Drop for OpenGate {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    fn hosted(tag: &str, options: HostedOptions) -> (Scratch, Arc<ExecutionService>) {
        let cleanup = TemporaryCleanupAuthority::new(
            TemporaryDatabaseTarget::reserve(&format!("bridge-{tag}")).expect("reserve"),
        );
        let db = Database::create(cleanup.path().expect("reserved path")).expect("create");
        let service = ExecutionService::start_hosted(db, ServerConfig::default(), options)
            .expect("hosted start");
        (Scratch(cleanup), service)
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
    }

    fn ended() -> Listener {
        Listener::of_task(async { Ok(()) })
    }

    fn serving_forever() -> Listener {
        Listener::of_task(std::future::pending())
    }

    /// Hold the coordinator while the clock is moved on by two limits, run `during`, then let it
    /// finish. Returns the outcome and how long the whole call took on that clock.
    async fn with_the_coordinator_held(
        service: &Arc<ExecutionService>,
        http: Listener,
        grpc: Listener,
        during: impl FnOnce(),
    ) -> (HostedShutdown, Duration) {
        let gate = TestGate::new();
        let _open = OpenGate(Arc::clone(&gate));
        service
            .shutdown_coordinator()
            .lifecycle()
            .arm_durable_fault(DurableOp::Writer, Some(Arc::clone(&gate)), false);
        tokio::time::pause();
        let started = tokio::time::Instant::now();
        let shutting = {
            let service = Arc::clone(service);
            tokio::spawn(async move { shutdown_hosted(&service, Some(http), Some(grpc)).await })
        };
        // A thread of its own: the clock holds still while the blocking pool has work, and only
        // the coordinator should be what holds it.
        let arrived = Arc::clone(&gate);
        let (arrival, coordinator_arrived) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            arrived.wait_until_arrived();
            let _ = arrival.send(());
        });
        coordinator_arrived.await.expect("the coordinator arrives");
        tokio::time::advance(2 * LIMIT).await;
        during();
        gate.open();
        let outcome = shutting.await.expect("task").expect("report");
        (outcome, started.elapsed())
    }

    #[test]
    fn both_joins_share_one_deadline_from_when_the_coordinator_returns() {
        bounded(|| {
            let (_scratch, service) = hosted("one-deadline", HostedOptions::default());
            runtime().block_on(async {
                let (outcome, took) = with_the_coordinator_held(
                    &service,
                    serving_forever(),
                    serving_forever(),
                    || {},
                )
                .await;
                assert_eq!(outcome.http, Some(ListenerOutcome::TimedOut));
                assert_eq!(outcome.grpc, Some(ListenerOutcome::TimedOut));
                // Two limits passed in the coordinator and one is waited for both listeners.
                assert!(took >= 3 * LIMIT && took < 4 * LIMIT, "{took:?}");
                assert_eq!(
                    outcome.report.release_status(),
                    Some(ReleaseStatus::Released { overran: false })
                );
                assert_eq!(outcome.report.status(), ShutdownStatus::Stopped);
                assert!(!outcome.clean());
            });
        });
    }

    #[test]
    fn a_listener_that_ends_during_the_coordinator_is_reported_as_it_ended() {
        bounded(|| {
            let (_scratch, service) = hosted("ends-during", HostedOptions::default());
            runtime().block_on(async {
                let (end, ending) = tokio::sync::oneshot::channel::<()>();
                let http = Listener::of_task(async move {
                    let _ = ending.await;
                    Ok(())
                });
                let (outcome, _) =
                    with_the_coordinator_held(&service, http, serving_forever(), || {
                        end.send(()).expect("still serving");
                    })
                    .await;
                assert_eq!(outcome.http, Some(ListenerOutcome::Stopped));
                assert_eq!(outcome.grpc, Some(ListenerOutcome::TimedOut));
                assert!(!outcome.clean());
            });
        });
    }

    #[test]
    fn clean_needs_every_given_listener_to_have_stopped() {
        bounded(|| {
            let (_scratch, service) = hosted("clean", HostedOptions::default());
            runtime().block_on(async {
                let failed = || {
                    Listener::of_task(async {
                        Err(ListenerError::Io(std::io::Error::other("accept failed")))
                    })
                };
                let none = shutdown_hosted(&service, None, None).await.expect("report");
                assert_eq!((none.http, none.grpc), (None, None));
                assert!(none.clean());
                let one = shutdown_hosted(&service, None, Some(ended()))
                    .await
                    .expect("report");
                assert_eq!((one.http, one.grpc), (None, Some(ListenerOutcome::Stopped)));
                assert!(one.clean());
                for (http, grpc) in [(Some(failed()), Some(ended())), (None, Some(failed()))] {
                    let outcome = shutdown_hosted(&service, http, grpc).await.expect("report");
                    assert_eq!(outcome.report.status(), ShutdownStatus::Stopped);
                    assert!(!outcome.clean(), "{outcome:?}");
                }
            });
        });
    }

    #[test]
    fn a_failed_shutdown_task_hands_the_listeners_back() {
        bounded(|| {
            let (_scratch, service) = hosted("task-failed", HostedOptions::default());
            // The second fault lands while the coordinator is recovering from the first.
            let coordinator = service.shutdown_coordinator();
            coordinator.arm_fault_for_test(FaultPoint::BeforeBarrier(ShutdownStep::CancelWork));
            coordinator
                .arm_fault_for_test(FaultPoint::BarrierRecorded(ShutdownStep::FinishCommits));
            runtime().block_on(async {
                let failed = shutdown_hosted(&service, Some(ended()), Some(ended()))
                    .await
                    .expect_err("the task fails");
                assert!(std::error::Error::source(&failed).is_some());
                let shown = format!("{failed:?}");
                assert!(!shown.contains("injected"), "{shown}");
                let report = shutdown(Arc::clone(&service)).await.expect("published");
                assert_eq!(report.status(), ShutdownStatus::Failed);
                let deadline = std::time::Instant::now() + LIMIT;
                for listener in [failed.http, failed.grpc] {
                    let listener = listener.expect("handed back");
                    assert_eq!(
                        listener.join_until(deadline).await,
                        ListenerOutcome::Stopped
                    );
                }
            });
        });
    }

    #[test]
    fn an_incomplete_close_still_claims_the_path_when_the_report_arrives() {
        bounded(|| {
            let mut options = HostedOptions::default();
            options.close_limits.time_limit = Duration::ZERO;
            let (scratch, service) = hosted("incomplete", options);
            let path = scratch.0.path().expect("reserved path");
            let outcome = runtime()
                .block_on(shutdown_hosted(&service, None, None))
                .expect("report");
            assert_eq!(
                outcome.report.release_status(),
                Some(ReleaseStatus::NotCompleted)
            );
            assert!(!outcome.clean());
            assert_eq!(Arc::strong_count(&service), 1);
            assert!(path_is_claimed_for_test(&path).expect("resolve"));
            drop(service);
            assert!(!path_is_claimed_for_test(&path).expect("resolve"));
        });
    }

    #[test]
    fn a_call_dropped_after_one_poll_still_shuts_the_service_down() {
        bounded(|| {
            let (_scratch, service) = hosted("dropped", HostedOptions::default());
            runtime().block_on(async {
                let mut call = Box::pin(shutdown_hosted(&service, Some(serving_forever()), None));
                std::future::poll_fn(|context| {
                    assert!(call.as_mut().poll(context).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
                drop(call);

                let give_up = std::time::Instant::now() + LIMIT;
                while !service.shutdown_coordinator().has_begun() {
                    assert!(std::time::Instant::now() < give_up, "never begun");
                    std::thread::yield_now();
                }
                let report = shutdown(Arc::clone(&service)).await.expect("report");
                assert_eq!(report.status(), ShutdownStatus::Stopped);
            });
        });
    }

    #[test]
    fn a_runtime_without_a_timer_is_refused_before_anything_stops() {
        bounded(|| {
            let (_scratch, service) = hosted("no-timer", HostedOptions::default());
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime");
            let refused = catch_unwind(AssertUnwindSafe(|| {
                runtime.block_on(async {
                    shutdown_hosted(&service, Some(ended()), None).await.is_ok()
                })
            }));
            assert!(refused.is_err(), "no timer");
            assert!(!service.shutdown_coordinator().has_begun());
        });
    }
}
