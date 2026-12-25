//! The real loopback-default HTTP listener (Phase 5 Slice 14f) — the FIRST time `grax-server` binds a
//! socket and runs `axum::serve`.
//!
//! **Safe by default, explicit to loosen (Slice 14 scope; Principle 7 "validate before bind").** The
//! shipped [`HttpConfig::default`] binds `127.0.0.1:0` — loopback, OS-assigned port. Binding a
//! non-loopback address (including the `0.0.0.0`/`::` *unspecified* wildcards, which are deliberately
//! NOT loopback) requires the operator to set [`HttpConfig::allow_insecure_remote`] explicitly; the
//! loopback/acknowledgement decision is enforced in the pure [`resolve_bind_addr`] BEFORE any socket
//! syscall, so an un-acknowledged non-loopback bind never opens a socket at all. On a successful,
//! acknowledged non-loopback bind, [`bind_listener`] emits exactly one prominent `tracing::warn!` —
//! there is no authentication or TLS yet (deferred past Slice 14), so an exposed listener is
//! unauthenticated.
//!
//! **The scoped tokio exception lives here.** Binding a real socket / running `axum::serve` is what
//! forces `tokio`'s `net`+`time` features and axum's `"tokio"`+`"http1"` (→ `hyper`/`hyper-util`/
//! `mio`/`socket2`); `rt-multi-thread` remains forbidden (CLAUDE.md, Design Decision D1).
//!
//! **`ServerConfig` is untouched.** The listener's HTTP-only concerns (bind address, the insecure-
//! remote acknowledgement, the response-byte cap) live in the dedicated [`HttpConfig`] here, never
//! bolted onto the shared, transport-neutral [`crate::ServerConfig`] whose pinned `fingerprint` every
//! non-HTTP-aware test depends on (Design Decision D7, Principle 8).
//!
//! **Graceful signal/join split (Phase 5 Slice 20.2-S3j).** [`serve_http`] and the crate-private
//! [`spawn_http_listener`] both subscribe to the service-owned
//! [`crate::listener_control::StopListeners`] stop control BEFORE the router consumes the
//! `Arc<ExecutionService>`, then drive one shared graceful `axum::serve` composition: closing new
//! network acceptance and draining already-accepted work is Axum's `with_graceful_shutdown`, never a
//! hand-rolled accept loop or socket close. [`HttpListenerJoin`] owns only the spawned task's own
//! terminal result — it is never awaited by `signal_stop()`, a shutdown action, or the coordinator, and
//! this module contains no lifecycle state of its own.
//!
//! **Eager subscribe, ordered before spawn (locked ordering: bind → subscribe → router → produce
//! future → spawn).** The subscribe + router build is done by a plain (non-`async`) builder function
//! that *returns* the already-composed graceful future rather than `.await`ing it internally. Calling
//! that builder — not polling its returned future — is what runs the subscribe, so
//! [`spawn_http_listener`] subscribes synchronously before `tokio::spawn`, guaranteeing the receiver is
//! registered before the function returns (never deferred until the spawned task is first polled, which
//! on a current-thread runtime may be arbitrarily later than the caller's next `signal_stop()`).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;

use tokio::net::TcpListener;

use crate::grpc::{spawn_grpc_listener, GrpcConfig, GrpcListenerError};
use crate::http::{router_with_request_limit, DEFAULT_MAX_REQUEST_BYTES};
use crate::write_limit::{count_call, ConnectionHandle, WriteLimitedListener};
use crate::ExecutionService;

/// The dedicated HTTP-listener configuration (Design Decision D7) — separate from the transport-neutral
/// [`crate::ServerConfig`], so binding-address policy never changes that config's pinned fingerprint.
#[derive(Clone, Debug)]
pub struct HttpConfig {
    /// The address to bind. The shipped default is `127.0.0.1:0` (loopback, OS-assigned port). A
    /// non-loopback address (including `0.0.0.0`/`::`) is bound only when [`Self::allow_insecure_remote`]
    /// is `true`.
    pub bind_addr: SocketAddr,
    /// Explicit operator acknowledgement that a non-loopback bind is intended. Required because there is
    /// no authentication/TLS yet — a non-loopback listener is unauthenticated (Slice 14 scope).
    pub allow_insecure_remote: bool,
    /// The per-response byte cap handed to [`crate::router`]. Validated (via
    /// [`resolve_bind_addr`]) to be at
    /// least [`grax_wire::MIN_RESPONSE_BYTES`], so `router`'s own hard construction-time assert (which
    /// makes the `Committed` commit-truthfulness fallback's encode infallible, Slice 14a/D5) is never
    /// the first thing an operator hits — the production path rejects an undersized cap gracefully here.
    pub max_response_bytes: usize,
    /// Maximum bytes retained for one `POST /query` request body. Enforced before version or
    /// structural JSON decode; an overflow is `RequestTooLarge` / HTTP 413.
    pub max_request_bytes: usize,
}

impl Default for HttpConfig {
    /// The locked safe default (Design Decision D7): loopback, OS-assigned port; the insecure-remote
    /// acknowledgement OFF; a 10 MiB response cap and a 4 MiB request cap.
    fn default() -> Self {
        HttpConfig {
            bind_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            allow_insecure_remote: false,
            max_response_bytes: 10 * 1024 * 1024,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
        }
    }
}

/// The listener's typed error (Design Decision D7), exhaustively [`ListenerError::code`]-mapped like
/// every other typed error in this crate — no wildcard arm.
#[derive(Debug)]
pub enum ListenerError {
    /// The configuration was rejected before any socket syscall (Principle 7): either the bind address
    /// is non-loopback without [`HttpConfig::allow_insecure_remote`], or [`HttpConfig::max_response_bytes`]
    /// is below [`grax_wire::MIN_RESPONSE_BYTES`]. Reuses [`grax_core::ErrorCode::InvalidConfiguration`]
    /// (Design Decision D6) — the same reject-before-serving discipline `ServerConfig::validate` uses,
    /// distinguished by this error's own precise [`Display`](std::fmt::Display) message.
    InvalidConfiguration,
    /// The `TcpListener::bind`/`local_addr` syscall or the served accept loop failed.
    Io(std::io::Error),
}

impl ListenerError {
    /// The stable, transport-neutral classification of this error — exhaustive, no wildcard.
    pub fn code(&self) -> grax_core::ErrorCode {
        match self {
            ListenerError::InvalidConfiguration => grax_core::ErrorCode::InvalidConfiguration,
            ListenerError::Io(_) => grax_core::ErrorCode::IoError,
        }
    }
}

impl std::fmt::Display for ListenerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            // A precise, operator-facing message that names both invariants a rejected configuration
            // could have broken — never the generic `ErrorCode::public_message()` text alone.
            ListenerError::InvalidConfiguration => f.write_str(
                "invalid HTTP listener configuration: a non-loopback bind address requires \
                 allow_insecure_remote=true, and max_response_bytes must be at least \
                 grax_wire::MIN_RESPONSE_BYTES",
            ),
            ListenerError::Io(e) => write!(f, "HTTP listener I/O error: {e}"),
        }
    }
}

impl std::error::Error for ListenerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ListenerError::InvalidConfiguration => None,
            ListenerError::Io(e) => Some(e),
        }
    }
}

/// Where a test of the host has a serving task panic, with what.
#[cfg(test)]
pub(crate) static PANIC_IN_LISTENER: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
pub(crate) static PANIC_IN_CONNECTION: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
pub(crate) static PANIC_IN_GRPC_LISTENER: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
pub(crate) static PANIC_IN_GRPC_CONNECTION: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
pub(crate) const MARKER: &str = "SECRET_TRANSPORT_PAYLOAD";

/// A move-only handle to one spawned real HTTP serve task (Phase 5 Slice 20.2-S3j), returned by
/// [`spawn_http_listener`]. The nested result is intentional and never flattened: the outer
/// [`tokio::task::JoinHandle`] result preserves Tokio cancellation/panic information as a
/// [`tokio::task::JoinError`], and the inner `Result` preserves the transport's own [`ListenerError`].
/// Neither layer is logged-and-discarded, converted into lifecycle state, or otherwise erased here —
/// S3t owns and awaits this wrapper outside the shutdown coordinator's synchronous call stack. This
/// type is not stored in [`crate::listener_control::StopListeners`], `ExecutionService`, the shutdown
/// coordinator, an adapter, or router state; signaling stop and observing this join stay structurally
/// separate (S3i's `StopListeners` publishes the request, this wrapper only observes the spawned HTTP
/// task's own terminal result). Its real, live caller (Phase 5 Slice 20.2-S3t) is
/// `crate::runtime_bridge::shutdown_and_join`.
pub(crate) struct HttpListenerJoin {
    handle: tokio::task::JoinHandle<Result<(), ListenerError>>,
    addr: SocketAddr,
}

impl HttpListenerJoin {
    /// Await the spawned HTTP serve task's completion. Does only `self.handle.await` — no stop signaling,
    /// coordinator call, lifecycle mutation, retry, abort, detach, or runtime creation.
    pub(crate) async fn join(self) -> Result<Result<(), ListenerError>, tokio::task::JoinError> {
        self.handle.await
    }

    fn into_parts(
        self,
    ) -> (
        tokio::task::JoinHandle<Result<(), ListenerError>>,
        SocketAddr,
    ) {
        (self.handle, self.addr)
    }
}

/// How a [`Listener`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ListenerOutcome {
    /// The service's shutdown stopped it and its accepted work finished.
    Stopped,
    /// The transport failed while serving. The error is logged when it happens.
    TransportError,
    /// The serving task panicked.
    Panicked,
    /// The serving task was cancelled before it finished, as when its runtime goes away.
    Cancelled,
    /// It had not finished by the deadline. It is no longer watched, but was not stopped.
    TimedOut,
}

/// One HTTP or gRPC server running on the caller's Tokio runtime.
///
/// It stops when its service's shutdown asks it to, never because it is waited on. Dropping it
/// leaves it running.
#[derive(Debug)]
pub struct Listener {
    task: ListenerTask,
    addr: SocketAddr,
    outcome: Option<ListenerOutcome>,
}

#[derive(Debug)]
enum ListenerTask {
    Http(tokio::task::JoinHandle<Result<(), ListenerError>>),
    Grpc(tokio::task::JoinHandle<Result<(), GrpcListenerError>>),
}

impl Listener {
    fn new(task: ListenerTask, addr: SocketAddr) -> Self {
        Listener {
            task,
            addr,
            outcome: None,
        }
    }

    /// A listener whose serving task is `task`, bound nowhere.
    #[cfg(test)]
    pub(crate) fn of_task(
        task: impl std::future::Future<Output = Result<(), ListenerError>> + Send + 'static,
    ) -> Listener {
        let nowhere = SocketAddr::from(([127, 0, 0, 1], 0));
        let serving = tokio::spawn(logging_failure(task));
        Listener::new(ListenerTask::Http(serving), nowhere)
    }

    /// Bind an HTTP listener and start serving `service` on it, as [`crate::serve_http`] does.
    ///
    /// # Panics
    ///
    /// Outside a Tokio runtime, or on one without I/O enabled.
    pub async fn bind_http(
        service: Arc<ExecutionService>,
        cfg: HttpConfig,
    ) -> Result<Listener, ListenerError> {
        let (handle, addr) = spawn_http_listener(service, cfg).await?.into_parts();
        Ok(Listener::new(ListenerTask::Http(handle), addr))
    }

    /// Bind a gRPC listener and start serving `service` on it, as [`crate::serve_grpc`] does.
    ///
    /// # Panics
    ///
    /// Outside a Tokio runtime, or on one without I/O enabled.
    pub async fn bind_grpc(
        service: Arc<ExecutionService>,
        cfg: GrpcConfig,
    ) -> Result<Listener, GrpcListenerError> {
        let (handle, addr) = spawn_grpc_listener(service, cfg).await?.into_parts();
        Ok(Listener::new(ListenerTask::Grpc(handle), addr))
    }

    /// The bound address, with the real port where port 0 was asked for.
    pub fn bound_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Wait for the server to end. Dropping the wait loses nothing, and later calls give the same
    /// answer.
    pub async fn completed(&mut self) -> ListenerOutcome {
        if let Some(outcome) = self.outcome {
            return outcome;
        }
        let outcome = match &mut self.task {
            ListenerTask::Http(handle) => outcome_of(handle.await),
            ListenerTask::Grpc(handle) => outcome_of(handle.await),
        };
        self.outcome = Some(outcome);
        outcome
    }

    /// Wait for the server to end, but not past `deadline`. A server that has already ended reports
    /// how, however late the call. Past the deadline it is left to finish on its own, as it is if
    /// the wait is dropped.
    ///
    /// # Panics
    ///
    /// On a runtime without its timer enabled.
    pub async fn join_until(mut self, deadline: Instant) -> ListenerOutcome {
        // The timeout polls the server before it looks at the clock.
        tokio::time::timeout_at(deadline.into(), self.completed())
            .await
            .unwrap_or(ListenerOutcome::TimedOut)
    }
}

/// Log a transport failure when it happens: the handle may be looked at only once the host has
/// closed its log, or never.
pub(crate) async fn logging_failure<E: std::fmt::Display>(
    serving: impl std::future::Future<Output = Result<(), E>>,
) -> Result<(), E> {
    let served = serving.await;
    if let Err(error) = &served {
        tracing::error!(%error, "a listener stopped serving");
    }
    served
}

fn outcome_of<E>(joined: Result<Result<(), E>, tokio::task::JoinError>) -> ListenerOutcome {
    match joined {
        Ok(Ok(())) => ListenerOutcome::Stopped,
        Ok(Err(_)) => ListenerOutcome::TransportError,
        Err(join) if join.is_panic() => ListenerOutcome::Panicked,
        Err(_) => ListenerOutcome::Cancelled,
    }
}

/// Pure, validate-before-bind resolution of `cfg`'s bind address (Principle 7). No socket syscall — the
/// loopback/acknowledgement/response-cap decision is decided entirely from `cfg`:
///
/// 1. an undersized `max_response_bytes` (below [`grax_wire::MIN_RESPONSE_BYTES`], the D5 floor) is
///    rejected here so the production `serve_http` path never reaches `router`'s hard assert;
/// 2. a loopback address is always accepted;
/// 3. a non-loopback address is accepted only with [`HttpConfig::allow_insecure_remote`] — the
///    `0.0.0.0`/`::` unspecified wildcards are NOT loopback, so they correctly require the acknowledgement.
///
/// The warning for an acknowledged non-loopback bind is emitted by [`bind_listener`] AFTER a successful
/// bind, never here (this function performs no I/O and may be called speculatively).
pub(crate) fn resolve_bind_addr(cfg: &HttpConfig) -> Result<SocketAddr, ListenerError> {
    if cfg.max_response_bytes < grax_wire::MIN_RESPONSE_BYTES {
        return Err(ListenerError::InvalidConfiguration);
    }
    if cfg.bind_addr.ip().is_loopback() {
        return Ok(cfg.bind_addr);
    }
    if cfg.allow_insecure_remote {
        return Ok(cfg.bind_addr);
    }
    Err(ListenerError::InvalidConfiguration)
}

/// Validate `cfg` and bind a real [`tokio::net::TcpListener`], returning it plus the OS-assigned
/// [`SocketAddr`] (via `local_addr`, so a `:0` port resolves to the real port — callers, tests
/// included, never have to guess). Validation ([`resolve_bind_addr`]) runs BEFORE the `bind` syscall
/// (Principle 7): an un-acknowledged non-loopback address (or an undersized response cap) returns
/// [`ListenerError::InvalidConfiguration`] with no socket ever opened; a bind I/O failure surfaces as
/// [`ListenerError::Io`].
///
/// Emits EXACTLY ONE prominent `tracing::warn!` — only after a successful bind, and only when the bound
/// address is non-loopback (i.e. the operator acknowledged an unauthenticated remote listener).
pub async fn bind_listener(cfg: &HttpConfig) -> Result<(TcpListener, SocketAddr), ListenerError> {
    let addr = resolve_bind_addr(cfg)?;
    let listener = TcpListener::bind(addr).await.map_err(ListenerError::Io)?;
    let real_addr = listener.local_addr().map_err(ListenerError::Io)?;
    // Only reachable for a non-loopback address once validation has already confirmed the operator
    // acknowledged it (a loopback default never warns). Exactly one WARN event, at bind time.
    if !cfg.bind_addr.ip().is_loopback() {
        tracing::warn!(
            bind_addr = %real_addr,
            "grax-server is serving UNAUTHENTICATED HTTP on the non-loopback address {real_addr}; \
             allow_insecure_remote is enabled and there is no authentication or TLS yet, so anyone \
             able to reach this address can execute queries against the database"
        );
    }
    Ok((listener, real_addr))
}

/// The router of a listener opened with `cfg`. It answers the operator's requests only where no
/// address but a loopback one can be bound.
fn router_of(service: Arc<ExecutionService>, cfg: &HttpConfig) -> axum::Router {
    router_with_request_limit(
        service,
        cfg.max_response_bytes,
        cfg.max_request_bytes,
        !cfg.allow_insecure_remote,
    )
}

/// The one graceful `axum::serve` composition shared by [`serve_http`] and [`spawn_http_listener`]
/// (Phase 5 Slice 20.2-S3j, eager-subscribe fix). This is deliberately a PLAIN (non-`async`) function
/// that RETURNS the composed future rather than awaiting it: the subscribe to `service`'s S3i
/// [`crate::listener_control::StopListeners`] stop control, and the `router_with_request_limit` build
/// that consumes the `Arc<ExecutionService>`, both run synchronously in this function's body — i.e. the
/// instant a caller *calls* this function, not whenever the returned future first happens to be polled.
/// This is what lets [`spawn_http_listener`] guarantee "subscribed before spawned": an `async fn` body
/// (the previous shape) would defer the subscribe until first poll, which on a current-thread runtime
/// may not happen until after `spawn_http_listener` has already returned — too late for an immediate
/// `signal_stop()` call to find a receiver. Subscribing before the `Arc` moves into router state is
/// still required too (a receiver created after would miss an in-flight stop request). Axum's own
/// graceful shutdown then owns the accept-close-then-drain sequence: new network acceptance stops,
/// already-accepted connection work is allowed to finish, and only then does the returned future
/// resolve. This function contains no lifecycle state — it never imports, reads, or mutates
/// `Lifecycle`/`LifecycleState`/`ServiceState`; network acceptance closure supports lifecycle shutdown
/// without being lifecycle authority itself.
#[cfg(not(test))]
fn build_http_graceful(
    listener: TcpListener,
    service: Arc<ExecutionService>,
    cfg: &HttpConfig,
) -> impl std::future::Future<Output = Result<(), ListenerError>> + Send + 'static {
    let mut receiver = service.listener_control().subscribe(); // EAGER: runs when this fn is called, before router build, before the caller can spawn/return
    let listener = WriteLimitedListener {
        listener,
        limit: service.slow_client_timeout(),
        listeners: service.listener_control().clone(),
        stopping_limit: service.stopping_limit(),
    };
    let router = router_of(service, cfg).layer(axum::middleware::from_fn(count_call));
    let served = axum::serve(
        listener,
        router.into_make_service_with_connect_info::<ConnectionHandle>(),
    )
    .with_graceful_shutdown(async move { receiver.wait_for_stop().await }); // async move OWNS receiver (Send+'static)
    async move { served.await.map_err(ListenerError::Io) }
}

/// Test-build form of [`build_http_graceful`]: forwards to [`build_http_graceful_observed`] with no
/// observer, so the single `axum::serve(...).with_graceful_shutdown(...)` composition is written
/// exactly once even in a test build, and [`serve_http`]/[`spawn_http_listener`] call this same
/// function name unconditionally in every build. Still a plain (non-`async`) function returning the
/// composed future — the eager-subscribe property is preserved in test builds too.
#[cfg(test)]
fn build_http_graceful(
    listener: TcpListener,
    service: Arc<ExecutionService>,
    cfg: &HttpConfig,
) -> impl std::future::Future<Output = Result<(), ListenerError>> + Send + 'static {
    build_http_graceful_observed(listener, service, cfg, None)
}

/// Test-only widening of the shared graceful-run composition (Slice 20.2-S3j): after the
/// S3i `wait_for_stop()` future resolves, optionally notifies `stop_observed` before letting the
/// shutdown future return to `with_graceful_shutdown`. This causally proves the focused test's
/// stop-observed ordering without a sleep/timing oracle; it does NOT prove the listening socket has
/// already been dropped (Axum's accept loop runs the signal future in a separate task and only drops
/// the listener when it next re-polls and takes its closed-signal branch, a transition this observer
/// cannot see). The observer carries no production field/state and does not replace or delay the S3i
/// future. Never called by production code — [`build_http_graceful`] always passes `None` here. Like
/// [`build_http_graceful`], this is a plain (non-`async`) function: the subscribe + router build run
/// synchronously when it is CALLED, and it returns the composed future for the caller to `.await` or
/// hand to `tokio::spawn` — never awaited in here, so an eager caller (`spawn_http_listener_with_stop_observer`)
/// can subscribe before spawning.
#[cfg(test)]
fn build_http_graceful_observed(
    listener: TcpListener,
    service: Arc<ExecutionService>,
    cfg: &HttpConfig,
    stop_observed: Option<tokio::sync::oneshot::Sender<()>>,
) -> impl std::future::Future<Output = Result<(), ListenerError>> + Send + 'static {
    let mut receiver = service.listener_control().subscribe(); // EAGER: runs when this fn is called, before router build, before the caller can spawn/return
    let listener = WriteLimitedListener {
        listener,
        limit: service.slow_client_timeout(),
        listeners: service.listener_control().clone(),
        stopping_limit: service.stopping_limit(),
    };
    let router = router_of(service, cfg).layer(axum::middleware::from_fn(count_call));
    let served = axum::serve(
        listener,
        router.into_make_service_with_connect_info::<ConnectionHandle>(),
    )
    .with_graceful_shutdown(async move {
        // async move OWNS receiver (Send+'static)
        receiver.wait_for_stop().await;
        if let Some(tx) = stop_observed {
            let _ = tx.send(());
        }
    });
    async move { served.await.map_err(ListenerError::Io) }
}

/// Bind (via [`bind_listener`]) and serve the `POST /query` + `GET /health` [`crate::router`] over
/// `service` with `axum::serve`, GRACEFULLY (Phase 5 Slice 20.2-S3j): this returns on a listener I/O
/// error, OR after the service's [`crate::listener_control::StopListeners`] stop request has closed
/// new network acceptance and all already-accepted connection work has gracefully finished. A service
/// that is never signaled keeps this backward-compatible with the prior behavior — it serves until I/O
/// failure or task cancellation/process teardown.
///
/// This directly `.await`s the shared graceful-run composition on the CALLER's runtime; it does not
/// spawn a task and does not coerce a `tokio::task::JoinError` into `ListenerError` (a task panic must
/// never be mislabeled as HTTP I/O). A caller that needs split start/join completion ownership uses the
/// [`Listener`] instead.
///
/// This is the one real public serving entry point — the concretely-typed realization of the
/// `serve_http(Arc<ExecutionService>, http_config)` signature. It returns [`ListenerError`] (never a
/// bare `std::io::Result`, which could not carry [`ListenerError::InvalidConfiguration`] through `?`
/// without a lossy conversion). `bind_listener`'s validation already guarantees `cfg.max_response_bytes`
/// is at or above the floor, so [`crate::router`]'s own hard assert is a never-reached backstop on
/// this path.
pub async fn serve_http(
    service: Arc<ExecutionService>,
    cfg: HttpConfig,
) -> Result<(), ListenerError> {
    let (listener, _addr) = bind_listener(&cfg).await?;
    build_http_graceful(listener, service, &cfg).await
}

#[cfg(feature = "host-selectors")]
use crate::host::seam_texts;

/// A failure a test of the built server asks of the HTTP listener.
#[cfg(feature = "host-selectors")]
#[derive(Clone, Copy)]
pub(crate) enum ListenerFault {
    /// Its task panics while the server serves.
    Panic,
    /// It serves, and when it has been stopped its task ends in an error.
    FailAtJoin,
}

#[cfg(feature = "host-selectors")]
thread_local! {
    static FAULT: std::cell::Cell<Option<ListenerFault>> = const { std::cell::Cell::new(None) };
}

/// Have the next HTTP listener this thread binds fail so.
#[cfg(feature = "host-selectors")]
pub(crate) fn arm_fault(fault: ListenerFault) {
    FAULT.set(Some(fault));
}

#[cfg(feature = "host-selectors")]
async fn with_fault(
    fault: Option<ListenerFault>,
    serving: impl std::future::Future<Output = Result<(), ListenerError>>,
) -> Result<(), ListenerError> {
    if matches!(fault, Some(ListenerFault::Panic)) {
        panic!("{}", seam_texts::LISTENER_PANIC);
    }
    serving.await?;
    match fault {
        Some(_) => Err(ListenerError::Io(std::io::Error::other(
            seam_texts::LISTENER_JOIN_FAILURE,
        ))),
        None => Ok(()),
    }
}

/// Bind (via [`bind_listener`], synchronously with respect to this async caller — this does not
/// return until the bind has succeeded) and spawn the same graceful serve composition [`serve_http`]
/// uses, returning immediately with a separate [`HttpListenerJoin`] (Phase 5 Slice 20.2-S3j). Uses
/// `tokio::spawn` on the CALLER's currently entered runtime — it creates no runtime, executor, thread,
/// or blocking pool of its own.
///
/// The caller already owns the same `Arc<ExecutionService>` passed in here, and therefore reaches the
/// distinct stop-signal capability through `service.listener_control()`; this function deliberately
/// does not return a cloned `StopListeners`, a tuple containing one, or a new independent control — so
/// exactly one service-owned signal authority exists.
///
/// **Eager-subscribe ordering (locked: bind → subscribe → router → future → spawn).**
/// [`build_http_graceful`] is called — NOT awaited — before `tokio::spawn`, so its internal subscribe
/// (and router build) run synchronously on the CALLER's stack right here, before this function returns.
/// The `tokio::spawn` call only ever receives an already-fully-composed future to drive; it never
/// triggers the subscribe itself. This guarantees the S3i receiver is registered before
/// `spawn_http_listener` returns, so an immediate `signal_stop()` call from the caller (with no
/// intervening runtime poll) always finds a live receiver instead of racing it.
pub(crate) async fn spawn_http_listener(
    service: Arc<ExecutionService>,
    cfg: HttpConfig,
) -> Result<HttpListenerJoin, ListenerError> {
    let (listener, addr) = bind_listener(&cfg).await?;
    let graceful = build_http_graceful(listener, service, &cfg); // subscribe + router build run HERE, synchronously
    #[cfg(feature = "host-selectors")]
    let graceful = with_fault(FAULT.take(), graceful);
    #[cfg(test)]
    let graceful = async move {
        assert!(
            !PANIC_IN_LISTENER.load(std::sync::atomic::Ordering::SeqCst),
            "{MARKER}"
        );
        graceful.await
    };
    let handle = tokio::spawn(logging_failure(graceful));
    Ok(HttpListenerJoin { handle, addr })
}

/// The test-visible form of [`spawn_http_listener`] (Slice 20.2-S3j): identical bind-then-
/// spawn behavior, but plumbs an optional test-only stop-observed notification into
/// [`build_http_graceful_observed`] instead of calling the production [`build_http_graceful`] entry.
/// Never used by [`serve_http`] or [`spawn_http_listener`] themselves. Same eager-subscribe ordering as
/// [`spawn_http_listener`]: `build_http_graceful_observed` is called (running its subscribe
/// synchronously) BEFORE `tokio::spawn`, not inside the spawned block.
#[cfg(test)]
async fn spawn_http_listener_with_stop_observer(
    service: Arc<ExecutionService>,
    cfg: HttpConfig,
    stop_observed: Option<tokio::sync::oneshot::Sender<()>>,
) -> Result<HttpListenerJoin, ListenerError> {
    let (listener, addr) = bind_listener(&cfg).await?;
    let graceful = build_http_graceful_observed(listener, service, &cfg, stop_observed); // subscribe runs HERE, synchronously
    let handle = tokio::spawn(graceful);
    Ok(HttpListenerJoin { handle, addr })
}

#[cfg(test)]
mod phase5_tests {
    use super::*;

    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::time::Duration;

    use crate::listener_control::SignalStopOutcome;
    use crate::read_executor::{CapLatch, TestHook};
    use crate::writer::WriterHook;
    use crate::ServerConfig;
    use grax::Database;
    use grax_testkit::{
        OwnedTemporaryDatabase, TemporaryCleanupAuthority, TemporaryDatabaseTarget,
    };
    use grax_wire::{to_json, WireExecutionMode, WireFramingPreference, WireRequest, WIRE_VERSION};

    struct TemporaryDatabase(Option<OwnedTemporaryDatabase<Database>>);

    impl TemporaryDatabase {
        fn create(tag: &str) -> Self {
            let cleanup = TemporaryCleanupAuthority::new(
                TemporaryDatabaseTarget::reserve(&format!("listener-{tag}")).unwrap(),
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

    /// A minimal RAII guard that opens `hold` on drop (including on an unwinding panic), so a failed
    /// assertion between arming the held request and releasing it cannot strand the blocking-pool
    /// client thread or the spawned listener task. `CapLatch::open` is
    /// idempotent, so this is harmless even on the clean release path.
    struct OpenOnDrop<'a>(&'a CapLatch);
    impl Drop for OpenOnDrop<'_> {
        fn drop(&mut self) {
            self.0.open();
        }
    }

    /// Run one scenario on a current-thread runtime, under its own time limit.
    fn run<F: std::future::Future<Output = ()>>(scenario: impl FnOnce() -> F + Send + 'static) {
        crate::hosted::bounded(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(scenario());
        });
    }

    fn long_from_now() -> Instant {
        Instant::now() + Duration::from_secs(30)
    }

    #[test]
    fn each_way_a_listener_ends_has_its_own_outcome() {
        run(|| async {
            let aborted = Listener::of_task(std::future::pending());
            let ListenerTask::Http(handle) = &aborted.task else {
                unreachable!("built as HTTP")
            };
            // Before the task has had its first poll: nothing has yielded since the spawn.
            handle.abort();

            for (mut listener, expected) in [
                (
                    Listener::of_task(async { Ok(()) }),
                    ListenerOutcome::Stopped,
                ),
                (
                    Listener::of_task(async {
                        Err(ListenerError::Io(std::io::Error::other("accept failed")))
                    }),
                    ListenerOutcome::TransportError,
                ),
                (
                    Listener::of_task(async { panic!("a listener panics") }),
                    ListenerOutcome::Panicked,
                ),
                (aborted, ListenerOutcome::Cancelled),
            ] {
                assert_eq!(listener.completed().await, expected);
                assert_eq!(listener.completed().await, expected, "asked again");
                assert_eq!(listener.join_until(long_from_now()).await, expected);
            }
        });
    }

    #[test]
    fn a_failure_is_logged_although_nobody_waits_for_it() {
        run(|| async {
            use crate::querylog_capture::{begin_session, TARGET_KEY, TARGET_LISTENER};

            let session = begin_session();
            let listener = Listener::of_task(async {
                Err(ListenerError::Io(std::io::Error::other("accept failed")))
            });
            let ListenerTask::Http(handle) = &listener.task else {
                unreachable!("built as HTTP")
            };
            while !handle.is_finished() {
                tokio::task::yield_now().await;
            }
            let logged = session
                .events()
                .into_iter()
                .filter(|event| event.get(TARGET_KEY).map(String::as_str) == Some(TARGET_LISTENER));
            assert_eq!(logged.count(), 1);
        });
    }

    #[test]
    fn a_dropped_wait_can_be_resumed() {
        run(|| async {
            let (end, ended) = tokio::sync::oneshot::channel::<()>();
            let mut listener = Listener::of_task(async move {
                let _ = ended.await;
                Ok(())
            });
            tokio::select! {
                biased;
                outcome = listener.completed() => panic!("ended early: {outcome:?}"),
                () = std::future::ready(()) => {}
            }
            end.send(()).expect("still serving");
            assert_eq!(listener.completed().await, ListenerOutcome::Stopped);
        });
    }

    #[test]
    fn a_finished_listener_is_not_reported_as_late() {
        run(|| async {
            let past = Instant::now();
            let finished = Listener::of_task(async { Ok(()) });
            let ListenerTask::Http(handle) = &finished.task else {
                unreachable!("built as HTTP")
            };
            while !handle.is_finished() {
                tokio::task::yield_now().await;
            }
            assert_eq!(finished.join_until(past).await, ListenerOutcome::Stopped);

            let pending = Listener::of_task(std::future::pending());
            assert_eq!(pending.join_until(past).await, ListenerOutcome::TimedOut);
        });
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

    /// The outcome of one refusal-probe attempt in
    /// `http_listener_graceful_stop_drains_then_joins`'s bounded retry loop,
    /// named explicitly so a timeout can never be silently folded into a refusal.
    enum ProbeAttempt {
        /// A definitive signal that acceptance is closed: a connect-time refusal/reset, or the
        /// connected socket was closed/reset before a complete, valid HTTP response arrived
        /// (including a clean EOF with no valid status line at all).
        Refused,
        /// A complete, valid HTTP response landed — the listener had not dropped the connection yet
        /// (an inherent pre-drop OS backlog/scheduler race); the caller should retry.
        ValidResponse,
        /// Neither of the above: a connect/read timeout (`TimedOut`/`WouldBlock`) or any other
        /// unrecognized error kind. This is silence, not evidence — the listener could just as well
        /// still be live and merely slow — so it must never be treated as a refusal.
        Inconclusive(String),
    }

    /// Error kinds that unambiguously mean "the peer closed/refused the connection", as opposed to
    /// "no answer arrived within the probe's read deadline" (`TimedOut`/`WouldBlock`), which is not
    /// evidence of anything and is classified as [`ProbeAttempt::Inconclusive`] instead.
    fn is_definitive_refusal(kind: std::io::ErrorKind) -> bool {
        matches!(
            kind,
            std::io::ErrorKind::ConnectionRefused
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::BrokenPipe
        )
    }

    /// Runs one refusal-probe attempt against `addr` and classifies it. See [`ProbeAttempt`] for the
    /// three possible outcomes; critically, the 2-second probe read timeout set below is a deadlock
    /// failsafe only — its expiry is classified `Inconclusive`, never `Refused`.
    fn classify_probe_attempt(addr: SocketAddr) -> ProbeAttempt {
        let mut probe = match TcpStream::connect(addr) {
            Ok(probe) => probe,
            Err(e) if is_definitive_refusal(e.kind()) => return ProbeAttempt::Refused,
            Err(e) => return ProbeAttempt::Inconclusive(format!("connect: {e}")),
        };
        probe
            .set_read_timeout(Some(Duration::from_secs(2)))
            .expect("set probe read timeout");
        if let Err(e) =
            probe.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        {
            return if is_definitive_refusal(e.kind()) {
                ProbeAttempt::Refused
            } else {
                ProbeAttempt::Inconclusive(format!("write: {e}"))
            };
        }
        let _ = probe.flush();
        let mut buf = Vec::new();
        if let Err(e) = probe.read_to_end(&mut buf) {
            return if is_definitive_refusal(e.kind()) {
                ProbeAttempt::Refused
            } else {
                ProbeAttempt::Inconclusive(format!("read: {e}"))
            };
        }
        let text = String::from_utf8_lossy(&buf);
        let status_line = text.lines().next().unwrap_or_default();
        if status_line.starts_with("HTTP/1.1 200") || status_line.starts_with("HTTP/1.0 200") {
            ProbeAttempt::ValidResponse
        } else {
            // A clean read (no error) but no valid 200 status line — including a fully empty
            // response — means the connection was closed without ever answering: refused.
            ProbeAttempt::Refused
        }
    }

    /// Probe-bind a free loopback port for the named acceptance test. **Fails closed**: a denied or
    /// otherwise failed probe bind fails `test` and is never downgraded to a skip.
    fn probe_addr_required(test: &str) -> SocketAddr {
        require_probe_bind(std::net::TcpListener::bind(("127.0.0.1", 0)), test)
    }

    /// The decision point for [`probe_addr_required`], separate so a synthetic error can drive it. Every
    /// `Err` panics with the fatal marker and the test's own name; there is no branch that yields a skip.
    fn require_probe_bind(
        result: std::io::Result<std::net::TcpListener>,
        test: &str,
    ) -> SocketAddr {
        match result {
            Ok(listener) => listener.local_addr().expect("probe local_addr"),
            Err(e) => panic!(
                "{test}: HARD ACCEPTANCE FAILURE -- the probe bind failed ({e}); a denied bind fails \
                 the row and is never a skip"
            ),
        }
    }

    /// The two listener rows fail closed: a denied or failed probe bind, driven through the real decision
    /// helper with each row's own name, fails that row with the fatal marker and its name; and each row's
    /// own body still probes through [`probe_addr_required`] under its own name with no skip pattern.
    #[test]
    fn probe_bind_denial_fails_each_row_through_the_real_decision_helper() {
        let source = include_str!("listener.rs");
        for test in [
            "http_listener_graceful_stop_drains_then_joins",
            "http_listener_spawn_subscribes_before_first_poll",
        ] {
            for kind in [
                std::io::ErrorKind::PermissionDenied,
                std::io::ErrorKind::AddrInUse,
            ] {
                let payload = std::panic::catch_unwind(|| {
                    let _ = require_probe_bind(Err(std::io::Error::from(kind)), test);
                })
                .expect_err("a failed probe bind must fail the row, not skip");
                let text = payload
                    .downcast_ref::<String>()
                    .cloned()
                    .unwrap_or_else(|| "<non-string panic payload>".to_owned());
                assert!(
                    text.contains("HARD ACCEPTANCE FAILURE") && text.contains(test),
                    "{test}: {kind:?} must fail with the marker and the row's name, got: {text}"
                );
            }
            let header = format!("async fn {test}() {{\n");
            let start = source.find(&header).expect("the acceptance test exists") + header.len();
            let body = &source[start..];
            let end = body.find("\n    }\n").expect("the test body ends");
            let code: String = body[..end]
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n");
            assert!(
                code.contains(&format!("probe_addr_required(\"{test}\")")),
                "{test}: the probe no longer goes through probe_addr_required"
            );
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
    }

    /// Starting the real HTTP listener via `spawn_http_listener`'s test-visible observed form
    /// registers the S3i stop receiver and returns a separate [`HttpListenerJoin`]. With one real
    /// request admitted and deterministically parked before columns, `signal_stop()` closes new
    /// acceptance while the held request keeps the join incomplete; releasing the request lets it
    /// complete, and only then does the join resolve with both layers `Ok`.
    /// The bounded retry-until-refused loop is the one permitted non-causal
    /// exception.
    #[tokio::test(flavor = "current_thread")]
    async fn http_listener_graceful_stop_drains_then_joins() {
        let db = TemporaryDatabase::create("graceful-stop");

        let (pre_columns_tx, pre_columns_rx) = std::sync::mpsc::channel::<()>();
        let pre_columns_hold = Arc::new(CapLatch::new(pre_columns_tx));
        // Left CLOSED: the held request parks here until the RAII guard or the explicit `open()` below
        // releases it. Constructed before any fallible step so a panic anywhere below still releases it.
        let _release_guard = OpenOnDrop(&pre_columns_hold);

        let mut read_hook = TestHook::default();
        read_hook.pre_columns_hold = Some(Arc::clone(&pre_columns_hold));

        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            read_hook,
            WriterHook::default(),
        )
        .expect("service starts");

        // A throwaway probe bind discovers a free loopback port; a denied or failed probe fails the
        // row (see `probe_addr_required`), like `tests/phase5_gate.rs`'s `serve_http_serves_a_real_connection`.
        let addr = probe_addr_required("http_listener_graceful_stop_drains_then_joins");

        let cfg = HttpConfig {
            bind_addr: addr,
            allow_insecure_remote: false,
            max_response_bytes: 1_000_000,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
        };

        let (stop_observed_tx, stop_observed_rx) = tokio::sync::oneshot::channel::<()>();
        // Because `spawn_http_listener`'s bind is synchronous w.r.t. this `.await`, a successful return
        // IS the listener-ready boundary — no connection retry or readiness sleep is needed.
        let join = spawn_http_listener_with_stop_observer(
            Arc::clone(&service),
            cfg,
            Some(stop_observed_tx),
        )
        .await
        .expect("the listener binds and starts");

        // --- Admit and hold one real HTTP request. ---
        let request_bytes = post_query_request_bytes();
        let client = tokio::task::spawn_blocking(move || {
            let mut stream =
                std::net::TcpStream::connect(addr).expect("connect to the spawned listener");
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .expect("set read timeout");
            stream.write_all(&request_bytes).expect("write the request");
            stream.flush().expect("flush the request");
            let mut buf = Vec::new();
            // `Connection: close` makes hyper close the socket after the full response, so
            // `read_to_end` returns cleanly at EOF once (and only once) the held drive is released.
            stream.read_to_end(&mut buf).expect("read the response");
            buf
        });

        // Wait for the held drive's arrival from the blocking pool, so the current-thread runtime
        // stays free to drive Axum. The arrival — not elapsed time — proves the connection/request is
        // admitted and parked in-flight.
        tokio::task::spawn_blocking(move || {
            pre_columns_rx
                .recv()
                .expect("the held request arrives at the pre-columns latch")
        })
        .await
        .expect("the blocking-pool arrival wait joins");

        // --- Establish stop observation and closed acceptance. ---
        assert_eq!(
            service.listener_control().signal_stop(),
            Ok(SignalStopOutcome::Signalled),
            "the first stop signal must publish successfully"
        );

        stop_observed_rx
            .await
            .expect("the graceful-shutdown future notifies right after observing stop");

        // Causal, retry-free: direct state inspection under a known held request, not a timeout-based
        // guess. `handle` is visible here because `tests` is a descendant of the defining module.
        assert!(
            !join.handle.is_finished(),
            "the join must remain incomplete while the admitted request is held"
        );

        // A small, explicitly bounded retry-until-refused loop of fresh TCP connections.
        // Axum runs the S3i stop future in a task separate from its accept loop; the loop
        // drops the listener only when it next re-polls and takes its closed-signal branch, a
        // transition this test cannot directly observe. A probe landing in that unobservable window may
        // still see a valid `200` (OS backlog/scheduler race) even though it is causally after stop
        // observation, so ONLY that case is retried — the loop stops immediately at the first actual
        // refusal/reset/no-valid-response and uses no sleep, elapsed-time threshold, or scheduler yield.
        //
        // Code-review fix: a `read`/`connect` timeout must NEVER stand in for a refusal. A timeout is
        // silence, not evidence — the listener could just as well still be live and merely slow, so
        // treating "no answer within the deadline" as "acceptance closed" would let a hung probe pass
        // for the wrong reason. `classify_probe_attempt` below therefore names exactly three outcomes
        // (`Refused` / `ValidResponse` / `Inconclusive`) and the loop below panics on `Inconclusive`
        // (which includes `TimedOut`/`WouldBlock` and any other unrecognized error kind) rather than
        // ever counting it toward the bounded cap as if it were a refusal.
        const MAX_REFUSAL_ATTEMPTS: usize = 500;
        tokio::task::spawn_blocking(move || {
            for attempt in 0..MAX_REFUSAL_ATTEMPTS {
                match classify_probe_attempt(addr) {
                    // Definitive: acceptance is closed. Stop immediately.
                    ProbeAttempt::Refused => return,
                    // The listener hadn't dropped yet (OS backlog/scheduler race); retry.
                    ProbeAttempt::ValidResponse => {}
                    // No evidence either way (a connect/read timeout, or any other unclassified
                    // error) — never a stand-in for refusal. Fail loudly instead of retrying forever
                    // or silently passing.
                    ProbeAttempt::Inconclusive(reason) => panic!(
                        "probe attempt {attempt} produced no definitive evidence of refusal (a \
                         timeout or unclassified error is not evidence that acceptance closed): \
                         {reason}"
                    ),
                }
            }
            panic!(
                "the bounded retry-until-refused probe exhausted {MAX_REFUSAL_ATTEMPTS} attempts \
                 without observing a definitive refusal, reset, or closed-without-a-valid-200 \
                 response"
            );
        })
        .await
        .expect("the bounded retry-until-refused probe joins");

        // --- Release, complete, and join. ---
        pre_columns_hold.open();

        let response = client.await.expect("the blocking client task joins");
        let status_line = String::from_utf8_lossy(&response)
            .lines()
            .next()
            .unwrap_or_default()
            .to_owned();
        assert!(
            status_line.contains("200"),
            "the pre-signal admitted request must complete successfully after release, got \
             {status_line:?}"
        );

        match join.join().await {
            Ok(Ok(())) => {}
            other => panic!(
                "expected both the outer Tokio join and the inner transport result to succeed, got \
                 {other:?}"
            ),
        }

        drop(service);
    }

    /// Code-review lock (Slice 20.2-S3j fix): the locked ordering is bind → subscribe → router →
    /// produce the graceful future → THEN `tokio::spawn`. This proves the "subscribe" half is not
    /// deferred into the spawned task: on a `current_thread` runtime, `signal_stop()` is called
    /// IMMEDIATELY after `spawn_http_listener_with_stop_observer` returns, with NO intervening `.await`
    /// capable of polling the freshly spawned task (the spawn happens, then this function's very next
    /// statement signals stop — the executor has had no opportunity to run the spawned future at all).
    ///
    /// Before the fix, the subscribe lived inside the `async move { .. }` block handed to
    /// `tokio::spawn`, so it only ran once that task was first polled — which had not yet happened
    /// here. `signal_stop()` would then find zero live receivers and return `DeliveryFailed`. After the
    /// fix, `build_http_graceful_observed` is a plain (non-`async`) function whose body — including the
    /// subscribe — runs synchronously the moment `spawn_http_listener_with_stop_observer` calls it,
    /// strictly before `tokio::spawn`; the receiver is therefore already registered by the time this
    /// test's `signal_stop()` runs, so it must observe `Ok(Signalled)`, never `DeliveryFailed`.
    ///
    /// This is a narrow ordering check, not a connection-admission/drain proof (see
    /// `http_listener_graceful_stop_drains_then_joins` for that): no request is ever admitted, so the
    /// graceful shutdown has nothing to drain and the join below completes immediately.
    #[tokio::test(flavor = "current_thread")]
    async fn http_listener_spawn_subscribes_before_first_poll() {
        let db = TemporaryDatabase::create("spawn-subscribes-before-first-poll");

        // `start_with_test_hooks` with default (no-op) hooks — never `ExecutionService::start`, which a
        // source-scan gate (`listeners_never_call_execution_service_start`) forbids anywhere in this
        // file: a listener always takes an already-started `Arc<ExecutionService>` from its caller.
        let service = ExecutionService::start_with_test_hooks(
            db.clone(),
            ServerConfig::default(),
            TestHook::default(),
            WriterHook::default(),
        )
        .expect("service starts");

        // Same fail-closed probe as the sibling drain test.
        let addr = probe_addr_required("http_listener_spawn_subscribes_before_first_poll");

        let cfg = HttpConfig {
            bind_addr: addr,
            allow_insecure_remote: false,
            max_response_bytes: 1_000_000,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
        };

        // `spawn_http_listener_with_stop_observer`'s own bind is the only `.await` before the spawn;
        // by the time it returns, the eager subscribe (if the fix holds) has already run synchronously
        // on this task, strictly before the `tokio::spawn` call inside it.
        let join = spawn_http_listener_with_stop_observer(Arc::clone(&service), cfg, None)
            .await
            .expect("the listener binds and starts");

        // THE LOCK: no `.await` sits between the line above and this call, so the current-thread
        // runtime has had no chance to poll the spawned task even once.
        assert_eq!(
            service.listener_control().signal_stop(),
            Ok(SignalStopOutcome::Signalled),
            "signal_stop() called immediately after spawn_http_listener (with no intervening poll of \
             the spawned task) must find an already-registered receiver (eager subscribe before \
             spawn), not DeliveryFailed"
        );

        match join.join().await {
            Ok(Ok(())) => {}
            other => panic!(
                "expected both the outer Tokio join and the inner transport result to succeed, got \
                 {other:?}"
            ),
        }

        drop(service);
    }
}
